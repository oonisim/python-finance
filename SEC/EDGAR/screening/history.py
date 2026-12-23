"""Classify a currently screened security backwards across public earnings years.

Dependencies: standard library only.

flowchart LR
    CSV --> records --> classify --> decisions --> CSV
    IPOEvidence --> classify
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import itertools
from collections import defaultdict
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

Decision = tuple[str, int | None, str]
Security = tuple[int, str]


@dataclass(frozen=True)
class Quarter:
    """One year-specific quarter and its observed policy status."""

    year: int
    period_end: dt.date
    announcement_date: dt.date | None
    status: str


@dataclass(frozen=True)
class IPO:
    """Dated source evidence for first public earnings reporting."""

    ipo_date: dt.date
    first_announcement: dt.date
    ipo_source_url: str
    first_announcement_source_url: str

    def valid(self) -> bool:
        """Check dates and source references, not the content of the sources."""
        urls = (urlsplit(self.ipo_source_url), urlsplit(self.first_announcement_source_url))
        return self.ipo_date <= self.first_announcement and all(
            url.scheme in ("https", "http") and url.netloc for url in urls
        )


def dated_quarter(quarter: Quarter, year: int) -> bool:
    """Check the announcement belongs to the year and follows the period end."""
    announced = quarter.announcement_date
    return announced is not None and announced.year == year and quarter.period_end <= announced


def consecutive(left: Quarter, right: Quarter) -> bool:
    """Require both a fiscal-period interval and chronologically ordered releases."""
    if left.announcement_date is None or right.announcement_date is None:
        return False
    return (
        70 <= (right.period_end - left.period_end).days <= 110
        and right.announcement_date > left.announcement_date
    )


def year_evidence(rows: list[Quarter], year: int) -> Decision | None:
    """Reject duplicate, incomplete, missed, or invalid quarter evidence."""
    if len({quarter.period_end for quarter in rows}) != len(rows):
        return "unverified", year, "duplicate reporting period"
    dated = [quarter for quarter in rows if dated_quarter(quarter, year)]
    if any(quarter.status == "miss" for quarter in dated):
        return "eliminated", year, "revenue or consensus miss"
    if len(dated) != len(rows) or any(quarter.status != "pass" for quarter in rows):
        return "unverified", year, "missing or invalid quarter evidence"
    if not rows:
        return "unverified", year, "missing reporting period"
    return None


def first_public_year(
    rows: list[Quarter], ipo: IPO, year: int, latest: int, newer_start: dt.date | None
) -> Decision | None:
    """Accept a partial first public year only when its first release is evidenced."""
    if not 1 <= len(rows) <= 4 or rows[0].announcement_date != ipo.first_announcement:
        return "unverified", year, "first public quarter not established"
    if any(row.announcement_date is None or row.announcement_date < ipo.ipo_date for row in rows):
        return "unverified", year, "announcement before sourced IPO"
    if len(rows) < 4 and newer_start is None and year == latest:
        return "unverified", year, "partial current-year sequence"
    return None


def classify_year(
    rows: list[Quarter], year: int, latest: int, newer_start: dt.date | None, ipo: IPO | None
) -> Decision | None:
    """Evaluate a reporting year and its continuity with the next year."""
    if issue := year_evidence(rows, year):
        return issue
    if ipo and year == ipo.first_announcement.year:
        if issue := first_public_year(rows, ipo, year, latest, newer_start):
            return issue
    elif len(rows) != 4:
        return "unverified", year, "expected four reports"
    if any(not consecutive(left, right) for left, right in itertools.pairwise(rows)):
        return "unverified", year, "nonconsecutive periods or announcements"
    if newer_start is not None and not 70 <= (newer_start - rows[-1].period_end).days <= 110:
        return "unverified", year, "gap between reporting years"
    return None


def classify(
    quarters: list[Quarter], latest: int, earliest: int, ipo: IPO | None = None
) -> Decision:
    """Return status, first backward failing or unknown year, and reason.

    Missing evidence is unverified. Only dated IPO and first public earnings
    evidence can exempt pre-public years. A later gap is never exempt.
    """
    if earliest > latest:
        raise ValueError("earliest year must not exceed latest")
    evidence = ipo if ipo and ipo.valid() else None
    if evidence and evidence.first_announcement.year > latest:
        return "unverified", latest, "first public report not in screening window"
    newer_start = None
    for year in range(latest, earliest - 1, -1):
        rows = sorted(
            (quarter for quarter in quarters if quarter.year == year),
            key=lambda quarter: quarter.period_end,
        )
        if evidence and year < evidence.first_announcement.year:
            if rows:
                return "unverified", year, "evidence conflicts with pre-public period"
            continue
        if issue := classify_year(rows, year, latest, newer_start, evidence):
            return issue
        newer_start = rows[0].period_end
    return "pass", None, "all required quarters passed; pre-public years exempt only with evidence"


def read_rows(path: Path) -> Iterator[dict[str, str]]:
    """Read CSV rows without treating missing files/fields as negative evidence."""
    with path.open(encoding="utf-8", newline="") as stream:
        yield from csv.DictReader(stream)


def security_key(row: dict[str, str]) -> Security:
    """Identify a specific listed security by issuer and ticker."""
    return int(row["cik"]), row["ticker"].upper()


def load_quarters(paths: list[Path], candidates: set[Security]) -> dict[Security, list[Quarter]]:
    """Group eligible quarter rows by security; missing evidence stays absent."""
    result: dict[Security, list[Quarter]] = defaultdict(list)
    rows = (row for path in paths for row in read_rows(path))
    for row in rows:
        if not row["ticker"]:
            continue
        key = security_key(row)
        if key not in candidates:
            continue
        value = row["announcement_date"]
        announced = dt.date.fromisoformat(value) if value else None
        result[key].append(
            Quarter(
                int(row["year"]),
                dt.date.fromisoformat(row["period_end"]),
                announced,
                row["quarter_status"],
            )
        )
    return result


def load_ipos(path: Path | None) -> dict[Security, IPO]:
    """Load unique IPO attestations; conflicting records grant no exemption."""
    if path is None:
        return {}
    grouped: dict[Security, set[IPO]] = defaultdict(set)
    for row in read_rows(path):
        grouped[security_key(row)].add(
            IPO(
                dt.date.fromisoformat(row["ipo_date"]),
                dt.date.fromisoformat(row["first_announcement"]),
                row["ipo_source_url"],
                row["first_announcement_source_url"],
            )
        )
    return {key: next(iter(values)) for key, values in grouped.items() if len(values) == 1}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the explicit history inputs and output path."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--candidates", type=Path, required=True, help="current verified_screen.csv with cik,ticker"
    )
    parser.add_argument(
        "--quarters",
        type=Path,
        nargs="+",
        required=True,
        help="per-year history_quarters.csv files",
    )
    parser.add_argument("--ipos", type=Path, help="dated IPO evidence CSV")
    parser.add_argument("--latest", type=int, required=True)
    parser.add_argument("--earliest", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.earliest > args.latest:
        parser.error("earliest year must not exceed latest")
    return args


def main(argv: list[str] | None = None) -> None:
    """Compose explicit file inputs with pure history classification."""
    args = parse_args(argv)
    candidates = {security_key(row) for row in read_rows(args.candidates)}
    records = load_quarters(args.quarters, candidates)
    ipos = load_ipos(args.ipos)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["cik", "ticker", "history_status", "stopped_year", "reason"])
        for key in sorted(candidates):
            result = classify(records.get(key, []), args.latest, args.earliest, ipos.get(key))
            writer.writerow([*key, *result])


if __name__ == "__main__":
    main()
