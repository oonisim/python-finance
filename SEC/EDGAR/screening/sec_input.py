"""Read SEC archive files and ticker snapshot; no business policy or database SDK.

Dependencies: standard library and SEC normalization Filing model.

flowchart LR
    ZIP --> submissionRows --> knownFilings
    JSON --> tickerRows --> issuerMetadata
    files --> SHA256
"""

from __future__ import annotations

import csv
import datetime as dt
import hashlib
import json
import re
import zipfile
from collections import defaultdict
from collections.abc import Iterator
from pathlib import Path

from screening.normalization import FORMS, Filing, sec_date

EXCHANGES: frozenset[str] = frozenset(("Nasdaq", "NYSE", "NYSE American"))
QUARTER_FILE: re.Pattern[str] = re.compile(r"\d{4}q[1-4]\.zip")
CIK_FILE: re.Pattern[str] = re.compile(r"(?:^|/)CIK(\d{10})\.json$")
TickerIndex = dict[int, list[tuple[str, str, str]]]
FilingLedger = dict[int, dict[str, Filing]]
SICIndex = dict[int, tuple[int, dt.date]]


def load_tickers(path: Path) -> TickerIndex:
    """Index currently listed NYSE/Nasdaq securities, preserving issuer aliases."""
    obj = json.loads(path.read_text(encoding="utf-8"))
    index = {field: position for position, field in enumerate(obj["fields"])}
    result: TickerIndex = defaultdict(list)
    for row in obj["data"]:
        if row[index["exchange"]] in EXCHANGES:
            cik = int(row[index["cik"]])
            ticker = str(row[index["ticker"]])
            exchange = str(row[index["exchange"]])
            name = str(row[index["name"]])
            if cik <= 0 or not ticker or not name:
                raise ValueError("Malformed SEC ticker snapshot row")
            result[cik].append((ticker, exchange, name))
    return {key: sorted(set(rows)) for key, rows in result.items()}


def submission_rows(path: Path) -> Iterator[dict[str, str]]:
    """Read the named ledger from an SEC quarterly archive without extraction."""
    if not QUARTER_FILE.fullmatch(path.name):
        raise ValueError("Not a quarterly Financial Statement Data Set ZIP")
    with zipfile.ZipFile(path) as archive, archive.open("sub.txt") as stream:
        reader = csv.DictReader(
            (line.decode("utf-8") for line in stream),
            delimiter="\t",
            quoting=csv.QUOTE_NONE,
        )
        yield from reader


def parse_submission(
    row: dict[str, str], as_of: dt.date, universe: set[int]
) -> tuple[int, dt.date, int | None, Filing | None] | None:
    """Parse relevant ledger records; malformed selected filings fail closed."""
    try:
        cik = int(row["cik"])
        if cik not in universe:
            return None
        filed = sec_date(row["filed"])
        if filed > as_of:
            return None
        sic = int(row["sic"]) if row.get("sic") else None
        if not row["form"]:
            raise ValueError("Missing submission form")
        if row["form"] not in FORMS:
            return cik, filed, sic, None
        end = sec_date(row["period"])
        accession = row["adsh"]
        if not accession or end > filed:
            raise ValueError("Invalid original filing period or accession")
        return cik, filed, sic, Filing(accession, row["form"], filed, end)
    except (KeyError, ValueError, TypeError, OverflowError):
        raise ValueError("Malformed SEC submission ledger row") from None


def quarterly_ledger(
    paths: list[Path], as_of: dt.date, universe: set[int]
) -> tuple[FilingLedger, SICIndex]:
    """Collect known original filings and the latest dated SIC descriptions."""
    reports: FilingLedger = defaultdict(dict)
    sic: SICIndex = {}
    rows = (row for path in sorted(paths) for row in submission_rows(path))
    for row in rows:
        submission = parse_submission(row, as_of, universe)
        if submission is None:
            continue
        cik, filed, code, filing = submission
        if code is not None and (cik not in sic or filed >= sic[cik][1]):
            sic[cik] = (code, filed)
        if filing is not None:
            existing = reports[cik].get(filing.accession)
            if existing and existing != filing:
                raise ValueError("Conflicting SEC ledger accession metadata")
            reports[cik][filing.accession] = filing
    return reports, sic


def sha256(path: Path) -> str:
    """Hash an input file in bounded chunks for reproducibility."""
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while block := stream.read(4 * 1024 * 1024):
            digest.update(block)
    return digest.hexdigest()
