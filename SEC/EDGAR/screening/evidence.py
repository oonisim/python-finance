"""Parse externally attested evidence; invalid fields remain explicitly unknown.

flowchart LR
    CSV --> parse --> TypedEvidence --> policy
    parse --> invalid[unknown fields]
"""

import csv
import math
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from urllib.parse import urlsplit


def parse_date(value: str | None) -> date | None:
    """Return a valid ISO date or unknown."""
    try:
        return date.fromisoformat(value or "")
    except ValueError:
        return None


def parse_time(value: str | None) -> datetime | None:
    """Require explicit timezone and normalize to UTC."""
    try:
        result = datetime.fromisoformat(value or "")
        return result.astimezone(UTC) if result.tzinfo else None
    except ValueError:
        return None


def parse_number(value: str | None) -> float | None:
    """Reject non-finite numeric values."""
    try:
        result = float(value or "")
        return result if math.isfinite(result) else None
    except ValueError:
        return None


def parse_cik(value: str | None) -> int | None:
    """Return a positive issuer identifier or unknown."""
    try:
        result = int(value or "")
        return result if result > 0 else None
    except ValueError:
        return None


def source(value: str | None) -> bool:
    """Recognize an explicit HTTP(S) source, without fetching or attesting its claim."""
    try:
        parts = urlsplit(value or "")
        return (
            parts.scheme in ("http", "https")
            and bool(parts.hostname)
            and not any(ch.isspace() for ch in (value or ""))
        )
    except ValueError:
        return False


@dataclass(frozen=True)
class Consensus:  # pylint: disable=too-many-instance-attributes  # immutable schema
    """A security-specific release and pre-announcement estimate."""

    cik: int | None
    ticker: str
    period_end: date | None
    announcement_at: datetime | None
    estimate_at: datetime | None
    eps_actual: float | None
    eps_estimate: float | None
    actual_basis: str
    estimate_basis: str
    revenue_actual: float | None
    revenue_estimate: float | None
    currency: str
    source_url: str
    actual_source_url: str


@dataclass(frozen=True)
class Valuation:
    """Same-security quote and trailing GAAP earnings evidence."""

    cik: int | None
    ticker: str
    price_date: date | None
    price_usd: float | None
    ttm_gaap_eps: float | None
    source_url: str


@dataclass(frozen=True)
class Review:  # pylint: disable=too-many-instance-attributes  # immutable schema
    """Dated issuer-level industry, social value and core earnings attestations."""

    cik: int | None
    review_date: date | None
    industry_status: str
    industry_source_url: str
    social_status: str
    social_source_url: str
    core_earnings_status: str
    core_earnings_source_url: str


@dataclass(frozen=True)
class Evidence:
    """All evidence, with malformed-row count retained for run diagnostics."""

    consensus: tuple[Consensus, ...]
    valuations: tuple[Valuation, ...]
    reviews: tuple[Review, ...]
    malformed_rows: int


def read_rows(path: Path | None, columns: tuple[str, ...]) -> list[dict[str, str]]:
    """Reject wrong schemas; allow absent optional input files."""
    if path is None:
        return []
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None or not set(columns) <= set(reader.fieldnames):
            raise ValueError("Required evidence columns missing")
        rows = []
        for row in reader:
            if None in row or any(row[column] is None for column in columns):
                raise ValueError("Malformed evidence CSV row")
            rows.append({column: row[column].strip() for column in columns})
        return rows


def consensus_row(row: Mapping[str, str]) -> Consensus:
    """Parse without discarding a row that can invalidate a matching report."""
    return Consensus(
        parse_cik(row["cik"]),
        row["ticker"].upper(),
        parse_date(row["period_end"]),
        parse_time(row["announcement_at"]),
        parse_time(row["estimate_at"]),
        parse_number(row["eps_actual"]),
        parse_number(row["eps_estimate"]),
        row["actual_basis"].lower(),
        row["estimate_basis"].lower(),
        parse_number(row["revenue_actual"]),
        parse_number(row["revenue_estimate"]),
        row["currency"].upper(),
        row["source_url"],
        row["actual_source_url"],
    )


def valuation_row(row: Mapping[str, str]) -> Valuation:
    """Parse valuation fields; missing or malformed values remain unknown."""
    return Valuation(
        parse_cik(row["cik"]),
        row["ticker"].upper(),
        parse_date(row["price_date"]),
        parse_number(row["price_usd"]),
        parse_number(row["ttm_gaap_eps"]),
        row["source_url"],
    )


def review_row(row: Mapping[str, str]) -> Review:
    """Parse reviewer attestations without inferring approval."""
    return Review(
        parse_cik(row["cik"]),
        parse_date(row["review_date"]),
        row["industry_status"].lower(),
        row["industry_source_url"],
        row["social_status"].lower(),
        row["social_source_url"],
        row["core_earnings_status"].lower(),
        row["core_earnings_source_url"],
    )


def read_evidence(
    consensus: Path | None, valuations: Path | None, reviews: Path | None
) -> Evidence:
    """Read the three explicit evidence contracts."""
    c = [consensus_row(r) for r in read_rows(consensus, tuple(Consensus.__annotations__))]
    v = [valuation_row(r) for r in read_rows(valuations, tuple(Valuation.__annotations__))]
    r = [review_row(row) for row in read_rows(reviews, tuple(Review.__annotations__))]
    malformed = sum(x.cik is None or not x.ticker or x.period_end is None for x in c)
    malformed += sum(x.cik is None or not x.ticker or x.price_date is None for x in v)
    malformed += sum(x.cik is None or x.review_date is None for x in r)
    return Evidence(tuple(c), tuple(v), tuple(r), malformed)


def announcement_dates(
    evidence: Evidence, symbols: Mapping[int, set[str]]
) -> dict[int, dict[date, date | None]]:
    """Only valid dated source evidence may override the SEC filing date proxy."""
    result: dict[int, dict[date, date | None]] = defaultdict(dict)
    for row in evidence.consensus:
        if row.cik is None or row.period_end is None or row.announcement_at is None:
            continue
        announced = row.announcement_at.date()
        if row.ticker not in symbols.get(row.cik, set()):
            continue
        if not source(row.actual_source_url) or row.period_end > announced:
            continue
        issuer = result[row.cik]
        if row.period_end in issuer and issuer[row.period_end] != announced:
            issuer[row.period_end] = None
        else:
            issuer[row.period_end] = announced
    return result
