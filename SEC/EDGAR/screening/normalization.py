"""Normalize SEC GAAP facts without storage, network, or screening policy.

Dependencies: standard library and the application Report model only.

flowchart LR
    RawFacts --> parse --> Fact
    Fact --> inventory --> Filing
    Filing & Fact --> quarterComparison --> Report
"""

from __future__ import annotations

import datetime as dt
import math
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

from screening.model import Report, Window

REVENUE: tuple[str, ...] = (
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "RevenueFromContractWithCustomerIncludingAssessedTax",
    "Revenues",
    "SalesRevenueNet",
)
OPERATING: str = "OperatingIncomeLoss"
CFO: str = "NetCashProvidedByUsedInOperatingActivities"
LEDGER_TAGS: tuple[str, ...] = (
    *REVENUE,
    OPERATING,
    CFO,
    "Assets",
    "NetIncomeLoss",
    "GrossProfit",
    "StockholdersEquity",
)
FORMS: frozenset[str] = frozenset(("10-Q", "10-K"))
Pair = tuple[float | None, float | None, str, str | None]
RevenuePair = tuple[float | None, float | None, str | None, str, str | None]
FactIndex = dict[str, list["Fact"]]
Announcements = dict[dt.date, dt.date | None]
UNRESOLVED: Pair = (None, None, "unresolved", None)


@dataclass(frozen=True)
class Fact:
    """One period/value observation from a SEC accession."""

    accession: str
    form: str
    filed: dt.date
    end: dt.date
    start: dt.date | None
    value: float


@dataclass(frozen=True)
class Filing:
    """Original quarterly or annual filing with an observed period end."""

    accession: str
    form: str
    filed: dt.date
    end: dt.date


def date(value: str) -> dt.date:
    """Convert an ISO calendar date to its structured form."""
    return dt.date.fromisoformat(value)


def sec_date(value: str) -> dt.date:
    """Convert the YYYYMMDD convention in the SEC submission ledger."""
    return dt.datetime.strptime(value, "%Y%m%d").date()


def duration(fact: Fact) -> int:
    """Return elapsed days in a duration fact; -1 for an instant."""
    return (fact.end - fact.start).days if fact.start else -1


def days(later: dt.date, earlier: dt.date) -> int:
    """Return elapsed calendar days."""
    return (later - earlier).days


def parse_fact(raw: dict[str, Any], as_of: dt.date) -> Fact | None:
    """Validate original filings and exclude observations outside the date cutoff.

    Invalid relevant rows raise rather than disappear from the filing inventory.
    Non-original filings and future period observations are outside this contract.
    """
    if not isinstance(raw, dict) or not isinstance(raw.get("form"), str) or not raw["form"]:
        raise ValueError("Malformed SEC fact form")
    if raw["form"] not in FORMS:
        return None
    try:
        filed = date(raw["filed"])
        end = date(raw["end"])
        if filed > as_of or end > filed:
            return None
        start = date(raw["start"]) if raw.get("start") else None
        value = float(raw["val"])
        accession = raw["accn"]
        if not isinstance(accession, str) or not accession:
            raise ValueError("Missing accession")
        if not math.isfinite(value) or (start and start > end):
            raise ValueError("Invalid fact value or period")
        return Fact(accession, raw["form"], filed, end, start, value)
    except (KeyError, ValueError, TypeError, OverflowError):
        raise ValueError("Malformed SEC original filing fact") from None


def financial_facts(us_gaap: dict[str, Any], tag: str, as_of: dt.date) -> list[Fact]:
    """Read original USD facts, excluding other currencies and post-cutoff data."""
    records = us_gaap.get(tag, {}).get("units", {}).get("USD", [])
    return [fact for row in records if (fact := parse_fact(row, as_of)) is not None]


def unique(rows: list[Fact]) -> Fact | None:
    """A conflicting value or period is unknown, not an arbitrary minimum."""
    if not rows or len({(item.start, item.end, item.value) for item in rows}) != 1:
        return None
    return rows[0]


def expected_prior(rows: list[Fact], current: Fact, minimum: int, maximum: int) -> Fact | None:
    """Match a comparable duration near the prior year's exact period end."""
    candidates = [
        item
        for item in rows
        if minimum <= duration(item) <= maximum
        and 350 <= days(current.end, item.end) <= 380
        and abs(duration(item) - duration(current)) <= 10
    ]
    if not candidates:
        return None
    distance = min(abs(days(current.end, item.end) - 365) for item in candidates)
    return unique(
        [item for item in candidates if abs(days(current.end, item.end) - 365) == distance]
    )


def current_period(rows: list[Fact], end: dt.date, lower: int, upper: int) -> Fact | None:
    """Select a unique observation of the stated duration ending at the filing period."""
    return unique([item for item in rows if item.end == end and lower <= duration(item) <= upper])


def q3_candidates(facts: list[Fact], filing: Filing, annual: Fact) -> list[Fact]:
    """Find cumulative source facts matching the same fiscal start and prior filing."""
    return [
        item
        for item in facts
        if item.form == "10-Q"
        and item.start == annual.start
        and 75 <= days(annual.end, item.end) <= 105
        and 240 <= duration(item) <= 300
        and item.filed < filing.filed
    ]


def q3_ytd(facts: list[Fact], filing: Filing, annual: Fact, prior_annual: Fact) -> Pair:
    """Subtract comparable Q3 cumulative amounts from full fiscal-year amounts.

    Both cumulative observations must have the exact fiscal starts and be from the
    same latest 10-Q accession filed before the annual report.
    """
    candidates = q3_candidates(facts, filing, annual)
    if not candidates:
        return UNRESOLVED
    latest = max(item.filed for item in candidates)
    accessions = {item.accession for item in candidates if item.filed == latest}
    if len(accessions) != 1:
        return UNRESOLVED
    accession = next(iter(accessions))
    current = unique([item for item in candidates if item.accession == accession])
    comparable = unique(
        [
            item
            for item in facts
            if item.accession == accession
            and item.start == prior_annual.start
            and 75 <= days(prior_annual.end, item.end) <= 105
            and 240 <= duration(item) <= 300
        ]
    )
    if not current or not comparable:
        return UNRESOLVED
    return (
        annual.value - current.value,
        prior_annual.value - comparable.value,
        "annual_less_q3_ytd",
        accession,
    )


def quarter_pair(facts: list[Fact], filing: Filing) -> Pair:
    """Get current and comparable prior-year quarters from the same accession.

    For fiscal Q4, fall back to annual less Q3 cumulative with exact fiscal starts.
    """
    in_filing = [item for item in facts if item.accession == filing.accession]
    current = current_period(in_filing, filing.end, 70, 110)
    if current:
        prior = expected_prior(in_filing, current, 70, 110)
        if prior:
            return current.value, prior.value, "direct", filing.accession
    if filing.form != "10-K":
        return UNRESOLVED
    annual = current_period(in_filing, filing.end, 330, 390)
    if not annual:
        return UNRESOLVED
    prior_annual = expected_prior(in_filing, annual, 330, 390)
    if not prior_annual:
        return UNRESOLVED
    return q3_ytd(facts, filing, annual, prior_annual)


def ytd_pair(facts: list[Fact], filing: Filing) -> tuple[float | None, float | None]:
    """Compare filing-period YTD CFO, not a quarter versus a cumulative period."""
    rows = [item for item in facts if item.accession == filing.accession]
    current = [item for item in rows if item.end == filing.end and 65 <= duration(item) <= 390]
    if not current:
        return None, None
    largest = max(duration(item) for item in current)
    selected = unique([item for item in current if duration(item) == largest])
    if not selected:
        return None, None
    prior = expected_prior(rows, selected, largest - 10, largest + 10)
    return selected.value, prior.value if prior else None


def revenue_pair(by_tag: FactIndex, filing: Filing) -> RevenuePair:
    """Select the first standard revenue tag containing a valid comparison."""
    for tag in REVENUE:
        current, prior, method, source = quarter_pair(by_tag.get(tag, []), filing)
        if current is not None and prior is not None and current >= 0 and prior > 0:
            return current, prior, tag, method, source
    return None, None, None, "unresolved", None


def filing_eligible(
    filing: Filing, start: dt.date, cutoff: dt.date, as_of: dt.date, late: Announcements
) -> bool:
    """Apply announcement evidence, falling back to provisional SEC filing date."""
    announced = late.get(filing.end)
    if announced is not None and filing.end <= announced <= filing.filed <= as_of:
        return start <= announced <= cutoff
    return start <= filing.filed <= cutoff


def discover_filings(by_tag: FactIndex, start: dt.date, as_of: dt.date) -> dict[str, Filing]:
    """Inventory the latest fact period in each original filing across ledger tags."""
    result: dict[str, Filing] = {}
    candidates = (fact for tag in LEDGER_TAGS for fact in by_tag.get(tag, []))
    for fact in candidates:
        if not start <= fact.filed <= as_of:
            continue
        previous = result.get(fact.accession)
        if previous and (previous.filed != fact.filed or previous.form != fact.form):
            raise ValueError("Conflicting accession metadata in SEC facts")
        if previous is None or fact.end > previous.end:
            result[fact.accession] = Filing(fact.accession, fact.form, fact.filed, fact.end)
    return result


def issuer_filings(
    by_tag: FactIndex, known: dict[str, Filing], window: Window, late: Announcements
) -> list[Filing]:
    """Combine known original ledger filings with dated standardized facts.

    Keep ledger-only reports unresolved and repeated periods visible. Prefer exact
    fact period ends only when within 17 days of the ledger's month-rounded period.
    """
    discovered = discover_filings(by_tag, window.start, window.as_of)
    for accession, filing in known.items():
        if not window.start <= filing.filed <= window.as_of:
            continue
        found = discovered.get(accession)
        if found and (found.filed != filing.filed or found.form != filing.form):
            raise ValueError("Conflicting accession metadata in SEC ledger")
        if found is None or abs(days(found.end, filing.end)) > 17:
            discovered[accession] = filing
    eligible = (
        item
        for item in discovered.values()
        if filing_eligible(item, window.start, window.cutoff, window.as_of, late)
    )
    return sorted(eligible, key=lambda item: (item.end, item.filed, item.accession))


def normalize_report(cik: int, name: str, filing: Filing, by_tag: FactIndex) -> Report:
    """Produce a typed quarterly report; unavailable comparisons remain null."""
    revenue, prior_revenue, tag, method, source = revenue_pair(by_tag, filing)
    operating, prior_op, op_method, op_source = quarter_pair(by_tag[OPERATING], filing)
    cash, prior_cash = ytd_pair(by_tag[CFO], filing)
    return Report(
        cik,
        name,
        filing.accession,
        filing.form,
        filing.filed,
        filing.end,
        revenue,
        prior_revenue,
        tag,
        method,
        source,
        operating,
        prior_op,
        op_method,
        op_source,
        cash,
        prior_cash,
    )


def issuer_rows(
    identity: tuple[int, str],
    company: dict[str, Any],
    known: dict[str, Filing],
    window: Window,
    late: Announcements,
) -> Iterator[Report]:
    """Normalize source data to reports including ledger-only unresolved periods."""
    us_gaap = company.get("facts", {}).get("us-gaap", {})
    by_tag = {tag: financial_facts(us_gaap, tag, window.as_of) for tag in LEDGER_TAGS}
    filings = issuer_filings(by_tag, known, window, late)
    for filing in filings:
        yield normalize_report(*identity, filing, by_tag)
