"""Assess independently reported, comparable fiscal evidence as of a historical decision date.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| csv, pathlib, hashlib, io (stdlib) | yes | Single-snapshot CSV ingestion and identity |
| dataclasses, datetime, math, collections.abc (stdlib) | yes | Evidence types and validation |

Call Flow
---------
load_evidence(path, expected_sha256) -> read/hash/parse same bytes -> FinancialEvidence tuple
assess(symbol, evidence, cutoff)
    -> _eligible() -> _select_latest() -> _comparable()
    -> growth/change arithmetic -> FinancialAssessment

Pipeline/helper map
-------------------
load_evidence checks the expected snapshot hash before parsing the same bytes.
_optional_date/_optional_float map only blank fields to None; _parse_row builds
the dated immutable record. _eligible rejects future announcements; _select_latest
resolves available revisions, with ambiguity reported explicitly. _comparable checks
periods and accounting/unit metadata before _change computes signed differences.

Core mechanism
--------------
Financial evidence is a separately reviewed pair of fiscal measurements. Exact
report timestamps must precede the price decision cutoff; date-only evidence is
deferred to the following date. Comparable revenue growth, signed EPS change and
independently scoped operating cash flow produce improving, mixed, partial or
unavailable evidence, without changing the price signal. This module owns evidence
validation and fiscal comparison; it imports only stdlib, never provider SDKs,
market history, investment recommendation, orchestration or report generation.
Providers must not import application financial policy.
"""

import csv
import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from io import StringIO
from math import isfinite
from pathlib import Path


@dataclass(frozen=True)
class FinancialEvidence:  # pylint: disable=too-many-instance-attributes  # immutable schema
    """A reported current/prior comparable fiscal measurement."""

    symbol: str
    reported_on: date
    period_end: date
    source_url: str
    basis: str
    revenue: float | None = None
    prior_revenue: float | None = None
    eps: float | None = None
    prior_eps: float | None = None
    cfo: float | None = None
    prior_cfo: float | None = None
    period_start: date | None = None
    prior_period_start: date | None = None
    prior_period_end: date | None = None
    currency: str = ""
    currency_units: str = ""
    eps_basis: str = ""
    cfo_scope: str = ""
    reported_at: datetime | None = None

    def __post_init__(self) -> None:
        """Reject internally inconsistent evidence while preserving missing fields as unknown.

        Args:
            self: Proposed source-reviewed immutable fiscal evidence.

        Returns:
            None; the observation remains unchanged.

        Raises:
            ValueError: Identity, report date, numeric finiteness or timestamp is inconsistent.

        Usage::
            FinancialEvidence("TEST", date(2025, 5, 1), date(2025, 3, 31), "source", "quarter")
        """
        if not self.symbol or not self.source_url or self.period_end > self.reported_on:
            raise ValueError("Invalid financial observation identity or dates")
        values = (self.revenue, self.prior_revenue, self.eps, self.prior_eps,
                  self.cfo, self.prior_cfo)
        if any(value is not None and not isfinite(value) for value in values):
            raise ValueError("Financial values must be finite")
        if self.reported_at is not None and self.reported_at.utcoffset() is None:
            raise ValueError("Financial report timestamp requires timezone")
        if (self.reported_at is not None
                and self.reported_at.date() != self.reported_on):
            raise ValueError("Report timestamp and publication date disagree")


@dataclass(frozen=True)
class FinancialAssessment:  # pylint: disable=too-many-instance-attributes  # immutable schema
    """Separate quality evidence with no effect on momentum classification."""

    status: str
    reported_on: date | None = None
    period_end: date | None = None
    source_url: str = ""
    revenue_growth: float | None = None
    eps_change: float | None = None
    cfo_change: float | None = None
    reason: str = ""


def _optional_date(value: str) -> date | None:
    """Parse a supplied ISO date while leaving blank CSV evidence absent.

    Args:
        value: ISO calendar date string or empty text.

    Returns:
        Date or None.

    Raises:
        ValueError: A nonblank date is invalid.

    Usage::
        _optional_date("2025-03-31")
    """
    return date.fromisoformat(value) if value else None


def _optional_float(value: str) -> float | None:
    """Parse a number without treating blank measurements as zero.

    Args:
        value: Numeric string or blank.

    Returns:
        Parsed number or None.

    Raises:
        ValueError: A nonblank number is invalid.

    Usage::
        _optional_float("-0.20")
    """
    return float(value) if value else None


def _parse_row(row: Mapping[str, str]) -> FinancialEvidence:
    """Translate source evidence columns into the immutable reporting record.

    Args:
        row: Named CSV fields with identity and optional comparable accounting values.

    Returns:
        Validated FinancialEvidence preserving missing fields.

    Raises:
        KeyError: A required column is absent.
        ValueError: A supplied field is invalid.

    Usage::
        _parse_row({"symbol": "TEST", "reported_on": "2025-05-01",
                    "period_end": "2025-03-31", "basis": "quarter", "source_url": "source"})
    """
    values = {key: _optional_float(row.get(key, "")) for key in
              ("revenue", "prior_revenue", "eps", "prior_eps", "cfo", "prior_cfo")}
    dates = {key: _optional_date(row.get(key, "")) for key in
             ("period_start", "prior_period_start", "prior_period_end")}
    report = row.get("reported_at", "")
    return FinancialEvidence(
        symbol=row["symbol"], reported_on=date.fromisoformat(row["reported_on"]),
        period_end=date.fromisoformat(row["period_end"]), basis=row["basis"],
        source_url=row["source_url"], currency=row.get("currency", ""),
        currency_units=row.get("currency_units", ""), eps_basis=row.get("eps_basis", ""),
        cfo_scope=row.get("cfo_scope", ""),
        reported_at=datetime.fromisoformat(report.replace("Z", "+00:00")) if report else None,
        **values, **dates,
    )


def load_evidence(
    path: Path | str, *, expected_sha256: str | None = None
) -> tuple[FinancialEvidence, ...]:
    """Read and verify one source-reviewed financial CSV snapshot before parsing.

    The optional expected digest identifies the exact bytes that are parsed; this
    prevents a later filesystem change from silently invalidating source provenance.

    Args:
        path: Local UTF-8 CSV with required publication and fiscal identifiers.
        expected_sha256: Exact lowercase SHA-256 hex of expected bytes, if pinned.

    Returns:
        Tuple of immutable FinancialEvidence records.

    Raises:
        ValueError: Digest mismatch, decoding failure, missing columns or invalid values.
        OSError: CSV cannot be accessed.

    Usage::
        load_evidence("evidence.csv")
    """
    snapshot = Path(path).read_bytes()
    if expected_sha256 is not None and hashlib.sha256(snapshot).hexdigest() != expected_sha256:
        raise ValueError("Financial evidence SHA-256 mismatch")
    with StringIO(snapshot.decode("utf-8-sig"), newline="") as handle:
        reader = csv.DictReader(handle)
        required = {"symbol", "reported_on", "period_end", "basis", "source_url"}
        if not required.issubset(reader.fieldnames or ()):
            raise ValueError("Financial CSV lacks required evidence columns")
        return tuple(_parse_row(row) for row in reader)


def _eligible(row: FinancialEvidence, as_of: date, instant: datetime | None) -> bool:
    """Require source publication at or before a historically available decision cutoff.

    Args:
        row: Fiscal record with a report date and optional exact timestamp.
        as_of: Market-session calendar date.
        instant: Exact timezone-aware market cutoff when available.

    Returns:
        True if the report was eligible; date-only evidence requires a prior day.

    Usage::
        _eligible(record, date(2025, 5, 2), None)
    """
    if row.reported_on > as_of:
        return False
    if row.reported_at is not None and instant is not None:
        return row.reported_at <= instant
    # Lacking a market-close timestamp or report time, never assume a
    # same-date release preceded the market decision.
    return row.reported_on < as_of


def _comparable(row: FinancialEvidence) -> bool:
    """Reject measurements lacking compatible units, accounting basis or fiscal periods.

    Args:
        row: A source-reviewed current/prior fiscal evidence pair.

    Returns:
        True when currency, basis and YoY period duration are comparable.

    Usage::
        _comparable(record)
    """
    if row.period_start is None or row.prior_period_start is None or row.prior_period_end is None:
        return False
    currency_known = len(row.currency) == 3 and row.currency.isascii() and row.currency.isalpha()
    if not currency_known or not row.currency.isupper() or row.currency_units != "full":
        return False
    if row.basis not in {"quarter", "half_year", "annual", "ttm"}:
        return False
    if row.eps_basis not in {"gaap_basic", "gaap_diluted", "ifrs_basic", "ifrs_diluted"}:
        return False
    current_duration = (row.period_end - row.period_start).days + 1
    prior_duration = (row.prior_period_end - row.prior_period_start).days + 1
    expected_duration = {"quarter": 91, "half_year": 182, "annual": 365, "ttm": 365}
    return (abs(current_duration - expected_duration[row.basis]) <= 10
            and abs(current_duration - prior_duration) <= 8
            and abs((row.period_end - row.prior_period_end).days - 365) <= 10
            and abs((row.period_start - row.prior_period_start).days - 365) <= 10)


def _change(current: float | None, previous: float | None) -> float | None:
    """Calculate signed change rather than invalid percent growth on nonpositive bases.

    Args:
        current: Current measurement or explicit absence.
        previous: Comparable prior measurement or explicit absence.

    Returns:
        Signed delta, or None if either measurement is missing.

    Usage::
        _change(-0.20, -0.50)
    """
    return current - previous if current is not None and previous is not None else None


def _select_latest(
    rows: Sequence[FinancialEvidence],
) -> FinancialEvidence | FinancialAssessment:
    """Resolve eligible reports without selecting conflicting revisions by accident.

    Args:
        rows: Nonempty sequence of already eligible records for one symbol.

    Returns:
        Latest source record or partial assessment if exact ordering is ambiguous.

    Usage::
        _select_latest((record,))
    """
    latest_period = max(row.period_end for row in rows)
    candidates = [row for row in rows if row.period_end == latest_period]
    latest_report = max(row.reported_on for row in candidates)
    candidates = [row for row in candidates if row.reported_on == latest_report]
    # Multiple conflicting records at a date-only resolution cannot be ranked.
    if len(set(candidates)) > 1 and any(row.reported_at is None for row in candidates):
        return FinancialAssessment("partial", latest_report, latest_period,
                                   reason="ambiguous same-date financial releases")
    latest = max(
        (item.reported_at for item in candidates if item.reported_at is not None),
        default=datetime.min.replace(tzinfo=UTC),
    )
    newest = {item for item in candidates if item.reported_at == latest or item.reported_at is None}
    if len(newest) != 1:
        return FinancialAssessment("partial", latest_report, latest_period,
                                   reason="ambiguous same-timestamp financial releases")
    return next(iter(newest))


def assess(
    symbol: str, evidence: Sequence[FinancialEvidence], as_of: date, *,
    as_of_instant: datetime | None = None
) -> FinancialAssessment:
    """Compare the latest eligible fiscal period independently of price decisions.

    Only available comparable periods are evaluated; uncertain customer cash or
    unknown accounting evidence can never certify improvement.

    Args:
        symbol: Exact identifier in source evidence.
        evidence: Immutable source-reviewed reporting observations.
        as_of: Market decision date, not current execution date.
        as_of_instant: Exact aware cutoff when available; otherwise conservative date mode.

    Returns:
        Improving, mixed, partial or unavailable FinancialAssessment with source/metrics.

    Raises:
        ValueError: Exact cutoff has no timezone.

    Usage::
        assess("TEST", records, date(2025, 5, 2))
    """
    if as_of_instant is not None and as_of_instant.utcoffset() is None:
        raise ValueError("As-of instant requires timezone")
    rows = [row for row in evidence if row.symbol == symbol
            and _eligible(row, as_of, as_of_instant)]
    if not rows:
        return FinancialAssessment("unavailable", reason="no eligible published evidence")
    row = _select_latest(rows)
    if isinstance(row, FinancialAssessment):
        return row
    shared = {"reported_on": row.reported_on, "period_end": row.period_end,
              "source_url": row.source_url}
    if not _comparable(row):
        return FinancialAssessment("partial", **shared,
                                   reason="incomplete or non-comparable periods/units/basis")
    growth = ((row.revenue - row.prior_revenue) / row.prior_revenue
              if row.revenue is not None and row.prior_revenue is not None
              and row.prior_revenue > 0 else None)
    eps = _change(row.eps, row.prior_eps)
    cash = (_change(row.cfo, row.prior_cfo)
            if row.cfo_scope in {"core", "operating_ex_customer_funds"} else None)
    metrics = {"revenue_growth": growth, "eps_change": eps, "cfo_change": cash}
    if growth is None or eps is None or cash is None:
        return FinancialAssessment("partial", **shared, **metrics,
                                   reason="missing growth or independently scoped cash evidence")
    if growth > 0 and eps > 0 and cash > 0:
        return FinancialAssessment("improving", **shared, **metrics,
                                   reason="revenue, EPS and core cash improve year-on-year")
    return FinancialAssessment("mixed", **shared, **metrics,
                               reason="one or more growth dimensions did not improve")
