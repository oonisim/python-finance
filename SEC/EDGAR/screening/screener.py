"""Screen SEC Company Facts in DuckDB. External evidence is explicitly separate."""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import math
import re
import zipfile
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

from services.interfaces.database import ScreenStore

REVENUE = (
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "RevenueFromContractWithCustomerIncludingAssessedTax",
    "Revenues",
    "SalesRevenueNet",
)
OPERATING = "OperatingIncomeLoss"
CFO = "NetCashProvidedByUsedInOperatingActivities"
LEDGER_TAGS = (*REVENUE, OPERATING, CFO, "Assets", "NetIncomeLoss",
               "GrossProfit", "StockholdersEquity")
FORMS = {"10-Q", "10-K"}
EXCHANGES = {"Nasdaq", "NYSE", "NYSE American"}
QUARTER_FILE = re.compile(r"\d{4}q[1-4]\.zip")
CIK_FILE = re.compile(r"(?:^|/)CIK(\d{10})\.json$")


@dataclass(frozen=True)
class Fact:
    accession: str
    form: str
    filed: dt.date
    end: dt.date
    start: dt.date | None
    value: float


@dataclass(frozen=True)
class Filing:
    accession: str
    form: str
    filed: dt.date
    end: dt.date


def date(value: str) -> dt.date:
    return dt.date.fromisoformat(value)


def sec_date(value: str) -> dt.date:
    return dt.datetime.strptime(value, "%Y%m%d").date()


def duration(fact: Fact) -> int:
    return (fact.end - fact.start).days if fact.start else -1


def days(later: dt.date, earlier: dt.date) -> int:
    return (later - earlier).days


def financial_facts(us_gaap: dict, tag: str, as_of: dt.date) -> list[Fact]:
    result = []
    # The revenue screen is explicitly USD; no arbitrary currency conversion.
    for x in us_gaap.get(tag, {}).get("units", {}).get("USD", []):
        try:
            if x.get("form") not in FORMS or not x.get("accn"):
                continue
            filed = date(x["filed"])
            end = date(x["end"])
            if filed > as_of or end > filed:
                continue
            start = date(x["start"]) if x.get("start") else None
            value = float(x["val"])
            if not math.isfinite(value) or (start and start > end):
                continue
            result.append(Fact(x["accn"], x["form"], filed, end, start, value))
        except (KeyError, ValueError, TypeError, OverflowError):
            continue
    return result


def unique(rows: list[Fact]) -> Fact | None:
    """A conflicting value or period is unknown, not an arbitrary minimum."""
    if not rows:
        return None
    if len({(r.start, r.end, r.value) for r in rows}) != 1:
        return None
    return rows[0]


def expected_prior(rows: list[Fact], current: Fact,
                   minimum: int, maximum: int) -> Fact | None:
    candidates = [
        r for r in rows
        if minimum <= duration(r) <= maximum
        and 350 <= days(current.end, r.end) <= 380
        and abs(duration(r) - duration(current)) <= 10
    ]
    if not candidates:
        return None
    distance = min(abs(days(current.end, r.end) - 365) for r in candidates)
    return unique([r for r in candidates if abs(days(current.end, r.end) - 365) == distance])


def quarter_pair(facts: list[Fact], filing: Filing) -> tuple:
    """Get current and comparable prior-year quarters from the same accession.

    A fiscal fourth quarter may be annual minus preceding nine-month YTD.
    The YTD comparison must be in the same historical 10-Q accession and
    match the start of each corresponding fiscal year exactly.
    """
    in_filing = [f for f in facts if f.accession == filing.accession]
    current = unique([f for f in in_filing if f.end == filing.end and 70 <= duration(f) <= 110])
    if current:
        prior = expected_prior(in_filing, current, 70, 110)
        if prior:
            return current.value, prior.value, "direct", filing.accession
    if filing.form != "10-K":
        return None, None, "unresolved", None
    annual = unique([f for f in in_filing if f.end == filing.end and 330 <= duration(f) <= 390])
    if not annual:
        return None, None, "unresolved", None
    prior_annual = expected_prior(in_filing, annual, 330, 390)
    if not prior_annual:
        return None, None, "unresolved", None
    ytd = [f for f in facts if f.form == "10-Q" and f.start == annual.start
           and 75 <= days(annual.end, f.end) <= 105 and 240 <= duration(f) <= 300
           and f.filed < filing.filed]
    # Latest YTD available before annual filing. Reject conflicting values;
    # do not backfill from a later filing to improve a historical result.
    ytd.sort(key=lambda f: (f.filed, f.accession), reverse=True)
    if ytd:
        selected = ytd[0]
        current_ytd = unique([f for f in ytd if f.accession == selected.accession])
        comparable = unique([f for f in facts if f.accession == selected.accession
                             and f.start == prior_annual.start
                             and 75 <= days(prior_annual.end, f.end) <= 105
                             and 240 <= duration(f) <= 300])
        if current_ytd and comparable:
            return (annual.value - current_ytd.value,
                    prior_annual.value - comparable.value,
                    "annual_less_q3_ytd", selected.accession)
    return None, None, "unresolved", None


def ytd_pair(facts: list[Fact], filing: Filing) -> tuple:
    """Compare filing-period YTD CFO, not a quarter vs a cumulative period."""
    rows = [f for f in facts if f.accession == filing.accession]
    current = [f for f in rows if f.end == filing.end and 65 <= duration(f) <= 390]
    if not current:
        return None, None
    largest = max(duration(f) for f in current)
    cur = unique([f for f in current if duration(f) == largest])
    if not cur:
        return None, None
    old = expected_prior(rows, cur, largest - 10, largest + 10)
    return cur.value, old.value if old else None


def revenue_pair(by_tag: dict, filing: Filing) -> tuple:
    for tag in REVENUE:
        current, prior, method, source = quarter_pair(by_tag.get(tag, []), filing)
        if current is not None and prior is not None and current >= 0 and prior > 0:
            return current, prior, tag, method, source
    return None, None, None, "unresolved", None


def load_tickers(path: Path) -> dict[int, list[tuple[str, str, str]]]:
    obj = json.loads(path.read_text(encoding="utf-8"))
    index = {field: i for i, field in enumerate(obj["fields"])}
    result = defaultdict(list)
    for row in obj["data"]:
        if row[index["exchange"]] in EXCHANGES:
            result[int(row[index["cik"]])].append(
                (str(row[index["ticker"]]), str(row[index["exchange"]]), str(row[index["name"]])))
    return {key: sorted(set(rows)) for key, rows in result.items()}


def quarterly_ledger(paths: list[Path], as_of: dt.date, universe: set[int]) -> tuple:
    """Known original filings from SEC sub.txt, plus dated SIC descriptions."""
    reports = defaultdict(dict)
    sic = {}
    for archive in sorted(paths):
        if not QUARTER_FILE.fullmatch(archive.name):
            raise ValueError(f"not a quarterly Financial Statement Data Set ZIP: {archive}")
        with zipfile.ZipFile(archive) as z, z.open("sub.txt") as f:
            reader = csv.DictReader((line.decode("utf-8") for line in f),
                                    delimiter="\t", quoting=csv.QUOTE_NONE)
            for row in reader:
                try:
                    cik = int(row["cik"])
                    filed = sec_date(row["filed"])
                    if cik not in universe or filed > as_of:
                        continue
                    if row.get("sic") and (cik not in sic or filed >= sic[cik][1]):
                        sic[cik] = (int(row["sic"]), filed)
                    if row["form"] in FORMS:
                        end = sec_date(row["period"])
                        if end <= filed:
                            reports[cik][row["adsh"]] = Filing(row["adsh"], row["form"], filed, end)
                except (KeyError, ValueError, TypeError):
                    continue
    return reports, sic


def issuer_filings(by_tag: dict, known: dict[str, Filing],
                   start: dt.date, cutoff: dt.date, as_of: dt.date, late: dict) -> list[Filing]:
    """Inventory reporting accessions across several statement tags, not revenue only.

    For an accession also present in sub.txt, prefer exact fact period end
    only when reasonably close to sub.txt's potentially month-rounded date.
    Preserve unresolved inventory rows. Original filings only (no amendments).
    """
    def eligible(f):
        # SEC filing date is the provisional release-year proxy. A later filed
        # report can be included only with explicit earlier announcement evidence.
        announced = late.get(f.end)
        if announced is not None:
            return f.end <= announced <= f.filed <= as_of and start <= announced <= cutoff
        # Keep a known in-window filing if announcement evidence conflicts.
        # Its duplicate/invalid evidence must fail verification, not drop a report.
        return start <= f.filed <= cutoff

    discovered: dict[str, Filing] = {}
    for tag in LEDGER_TAGS:
        for fact in by_tag.get(tag, []):
            if not start <= fact.filed <= as_of:
                continue
            existing = discovered.get(fact.accession)
            if existing is None or fact.end > existing.end:
                discovered[fact.accession] = Filing(fact.accession, fact.form, fact.filed, fact.end)
    for accession, filing in known.items():
        if not start <= filing.filed <= as_of:
            continue
        found = discovered.get(accession)
        if found is None or abs(days(found.end, filing.end)) > 17:
            discovered[accession] = filing
    # If a 10-Q and 10-K conflict on the same period, do not choose a later
    # revision. Prefer earliest filed accession; flag repeated period in SQL
    # (all rows remain present for that purpose).
    return sorted((f for f in discovered.values() if eligible(f)),
                  key=lambda f: (f.end, f.filed, f.accession))


def classify_issuer(cik: int, tickers, sic: int | None, policy: dict) -> tuple:
    all_tickers = {row[0].upper() for row in tickers}
    if cik in set(policy.get("excluded_ciks", [])):
        return "excluded", "CIK exclusion"
    if all_tickers & set(policy.get("excluded_symbols", [])):
        return "excluded", "issuer has excluded security symbol"
    if sic in set(policy.get("excluded_sic", [])):
        return "excluded", f"SIC {sic}"
    for lo, hi in policy.get("excluded_sic_ranges", []):
        if sic is not None and lo <= sic <= hi:
            return "excluded", f"SIC {sic} in {lo}-{hi}"
    if sic is None or sic in set(policy.get("review_sic", [])):
        return "review", "missing SIC or requires industry review"
    return "preliminary", "not on mechanical exclusion list; review required"



def issuer_rows(cik: int, name: str, company: dict, known: dict,
                start: dt.date, cutoff: dt.date, as_of: dt.date, late: dict):
    us_gaap = company.get("facts", {}).get("us-gaap", {})
    by_tag = {tag: financial_facts(us_gaap, tag, as_of) for tag in LEDGER_TAGS}
    for f in issuer_filings(by_tag, known, start, cutoff, as_of, late):
        rev, prev_rev, tag, method, source = revenue_pair(by_tag, f)
        op, prev_op, op_method, op_source = quarter_pair(by_tag[OPERATING], f)
        cfo, prior_cfo = ytd_pair(by_tag[CFO], f)
        yield (cik, name, f.accession, f.form, f.filed, f.end, rev, prev_rev,
               tag, method, source, op, prev_op, op_method, op_source, cfo, prior_cfo)


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while block := f.read(4 * 1024 * 1024):
            h.update(block)
    return h.hexdigest()



def evidence_rows(path: Path | None, columns: list[str]):
    if path is None:
        return
    with path.open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames is None or not set(columns) <= set(reader.fieldnames):
            raise ValueError(f"required evidence columns missing in {path}: {columns}")
        for row in reader:
            yield tuple(row[col] if row[col] != "" else None for col in columns)


def load_evidence(store: ScreenStore, args):
    schemas = [
        ("consensus_input", args.consensus,
         "cik,ticker,period_end,announcement_at,estimate_at,eps_actual,eps_estimate,"
         "actual_basis,estimate_basis,revenue_actual,revenue_estimate,currency,source_url,actual_source_url"),
        ("valuation_input", args.valuations,
         "cik,ticker,price_date,price_usd,ttm_gaap_eps,source_url"),
        ("review_input", args.reviews,
         "cik,review_date,industry_status,industry_source_url,social_status,"
         "social_source_url,core_earnings_status,core_earnings_source_url"),
    ]
    for table, path, columns in schemas:
        cols = columns.split(",")
        store.replace_rows(table, ",".join(f"{name} VARCHAR" for name in cols), evidence_rows(path, cols))


def announcement_dates(path: Path | None):
    """Only explicit, time-zoned announcement evidence can extend the filing proxy."""
    result = defaultdict(dict)
    if path is None:
        return result
    with path.open(encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            try:
                when = dt.datetime.fromisoformat(row["announcement_at"].replace("Z", "+00:00"))
                if when.tzinfo is None:
                    continue
                announced = when.astimezone(dt.timezone.utc).date()
                period = date(row["period_end"])
                if period <= announced:
                    issuer = result[int(row["cik"])]
                    if period in issuer and issuer[period] != announced:
                        issuer[period] = None  # conflicting dates; fail closed
                    else:
                        issuer[period] = announced
            except (KeyError, ValueError, TypeError):
                continue
    return result


def run(args, store: ScreenStore):
    as_of = date(args.as_of)
    if args.year > as_of.year:
        raise ValueError("screen year must not be in the future")
    start = dt.date(args.year, 1, 1)
    cutoff = min(as_of, dt.date(args.year, 12, 31))
    policy = json.loads(args.policy.read_text(encoding="utf-8"))
    tickers = load_tickers(args.tickers)
    if args.ciks:
        selected = {int(x) for x in args.ciks.split(",")}
        tickers = {k: v for k, v in tickers.items() if k in selected}
    reports, sic = quarterly_ledger(args.quarterly, as_of, set(tickers))
    late = announcement_dates(args.consensus)
    args.output.mkdir(parents=True, exist_ok=True)
    with store.transaction():
        store.replace_rows("issuer_symbols", "cik BIGINT,ticker VARCHAR,exchange VARCHAR,name VARCHAR",
                  ((cik, *row) for cik in sorted(tickers) for row in tickers[cik]))
        store.replace_rows("issuers", "cik BIGINT,name VARCHAR,sic INTEGER,mechanical_status VARCHAR,"
                  "mechanical_reason VARCHAR",
                  ((cik, tickers[cik][0][2], sic.get(cik, (None,))[0],
                    *classify_issuer(cik, tickers[cik], sic.get(cik, (None,))[0], policy))
                   for cik in sorted(tickers)))
        with zipfile.ZipFile(args.companyfacts) as z:
            names = {int(match.group(1)): member for member in z.namelist()
                     if (match := CIK_FILE.search(member))}
            def all_reports():
                for cik in sorted(tickers):
                    member = names.get(cik)
                    obj = json.loads(z.read(member)) if member else {}
                    if member and obj.get("cik") is not None and int(obj["cik"]) != cik:
                        raise ValueError(f"CIK mismatch in {member}")
                    yield from issuer_rows(cik, obj.get("entityName", tickers[cik][0][2]),
                                           obj, reports.get(cik, {}), start, cutoff, as_of, late.get(cik, {}))
            schema = ("cik BIGINT,name VARCHAR,accession VARCHAR,form VARCHAR,filed DATE,period_end DATE,"
                      "revenue DOUBLE,prior_revenue DOUBLE,revenue_tag VARCHAR,revenue_method VARCHAR,"
                      "revenue_source_accession VARCHAR,operating_income DOUBLE,prior_operating_income DOUBLE,"
                      "operating_method VARCHAR,operating_source_accession VARCHAR,cfo_ytd DOUBLE,prior_cfo_ytd DOUBLE")
            store.replace_rows("reports", schema, all_reports())
        load_evidence(store, args)
        store.replace_rows("settings", "year INTEGER, as_of DATE, cutoff DATE, "
                           "growth_floor DOUBLE, pe_ceiling DOUBLE, price_ceiling DOUBLE, "
                           "price_max_age_days INTEGER, review_max_age_days INTEGER",
                           [(args.year, as_of, cutoff, float(policy["growth_floor"]),
                             float(policy["pe_ceiling"]), float(policy["price_ceiling"]),
                             int(policy.get("price_max_age_days", 7)),
                             int(policy.get("review_max_age_days", 120)))])
        store.build_screen_views()

    for table in ("reports", "issuer_screen", "verified_screen", "consensus_matches",
                  "growth_candidates", "operating_candidates", "history_quarters"):
        store.export_table(table, args.output / f"{table}.csv")
    counts = {table: int(store.query(f"SELECT count(*) FROM {table}").rows[0][0])
              for table in ("issuers", "reports", "growth_candidates", "operating_candidates", "verified_screen")}
    metadata = {"year": args.year, "as_of": args.as_of,
                "announcement_cutoff": str(cutoff), "scope": "selected CIKs" if args.ciks else "ticker snapshot",
                "snapshot_files": {str(p): {"bytes": p.stat().st_size, "sha256": sha256(p)}
                                   for p in [args.companyfacts, args.tickers, args.policy, *args.quarterly,
                                             *[p for p in (args.consensus, args.valuations, args.reviews) if p]]},
                "counts": counts}
    (args.output / "run_manifest.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(counts, indent=2))
    return counts


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--companyfacts", type=Path, required=True)
    p.add_argument("--tickers", type=Path, required=True)
    p.add_argument("--quarterly", type=Path, nargs="*", default=[])
    p.add_argument("--policy", type=Path, default=Path(__file__).parent / "policy.json")
    p.add_argument("--consensus", type=Path)
    p.add_argument("--valuations", type=Path)
    p.add_argument("--reviews", type=Path)
    p.add_argument("--year", type=int, required=True)
    p.add_argument("--as-of", required=True, help="ISO date; evidence and filings after this date are ignored")
    p.add_argument("--db", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--ciks", help="optional comma-separated subset for development only")
    return p.parse_args(argv)

