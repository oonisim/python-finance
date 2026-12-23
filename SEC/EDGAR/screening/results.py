"""Materialize the domain decisions into the storage port's named artifacts.

flowchart LR
    Issuers & Reports & Evidence --> evaluate --> ScreenSnapshot
    ScreenSnapshot --> Store
    ScreenSnapshot --> CSV
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import astuple, dataclass, field, fields

from screening.evaluation import (
    Match,
    Rollup,
    group_evidence,
    match_reports,
    quarter_status,
    rollup,
    verified_security,
)
from screening.evidence import Consensus, Evidence
from screening.model import Issuer, Policy, Report, Window
from src.service.interface.database.store import Scalar, ScreenSnapshot, Table

REPORT_COLUMNS = tuple(field.name for field in fields(Report))
ISSUER_COLUMNS = tuple(field.name for field in fields(Issuer))
ROLLUP_COLUMNS = ISSUER_COLUMNS + tuple(field.name for field in fields(Rollup))
MATCH_COLUMNS = (
    "cik",
    "ticker",
    "period_end",
    "accession",
    "filed",
    "revenue",
    "growth_pct",
    "eps_actual",
    "eps_estimate",
    "actual_basis",
    "estimate_basis",
    "revenue_actual",
    "revenue_estimate",
    "announcement_at",
    "estimate_at",
    "source_url",
    "actual_source_url",
    "announcement_date",
    "status",
)
VERIFIED_COLUMNS = (
    *ROLLUP_COLUMNS,
    "ticker",
    "price_date",
    "price_usd",
    "ttm_gaap_eps",
    "pe_ttm",
    "valuation_source_url",
    "review_date",
    "industry_source_url",
    "social_source_url",
    "core_earnings_source_url",
)
HISTORY_COLUMNS = ("cik", "ticker", "period_end", "announcement_date", "year", "quarter_status")
SYMBOL_COLUMNS = ("cik", "ticker", "exchange", "name")
Row = tuple[Scalar, ...]


def table(columns: tuple[str, ...], rows: Iterable[Row]) -> Table:
    """Freeze a complete output artifact."""
    return Table(columns, tuple(rows))


def consensus_values(row: Consensus | None) -> Row:
    """Map normalized external evidence fields into the public output schema."""
    if row is None:
        return (None,) * 10
    return (
        row.eps_actual,
        row.eps_estimate,
        row.actual_basis,
        row.estimate_basis,
        row.revenue_actual,
        row.revenue_estimate,
        row.announcement_at,
        row.estimate_at,
        row.source_url,
        row.actual_source_url,
    )


def match_row(match: Match) -> Row:
    """Expose source comparison, even where insufficient for verification."""
    report = match.report
    return (
        report.cik,
        match.ticker,
        report.period_end,
        report.accession,
        report.filed,
        report.revenue,
        report.growth_pct,
        *consensus_values(match.evidence),
        match.announcement_date,
        match.status,
    )


def verified_rows(
    summary: Row,
    matches: list[Match],
    evidence: Evidence,
    inputs: Inputs,
    cik: int,
) -> list[Row]:
    """Return only securities meeting every current evidence gate."""
    rows = []
    for ticker in sorted({symbol[0].upper() for symbol in inputs.symbols[cik]}):
        accepted = verified_security(ticker, matches, evidence, inputs.policy, inputs.window)
        if not accepted:
            continue
        valuation, review = accepted
        assert valuation.price_usd is not None and valuation.ttm_gaap_eps is not None
        rows.append(
            (
                *summary,
                valuation.ticker,
                valuation.price_date,
                valuation.price_usd,
                valuation.ttm_gaap_eps,
                valuation.price_usd / valuation.ttm_gaap_eps,
                valuation.source_url,
                review.review_date,
                review.industry_source_url,
                review.social_source_url,
                review.core_earnings_source_url,
            )
        )
    return rows


SequenceSymbols = list[tuple[str, str, str]]


@dataclass
class ResultTables:
    """Local output accumulator, never shared across runs."""

    summaries: list[Row] = field(default_factory=list)
    growth: list[Row] = field(default_factory=list)
    operating: list[Row] = field(default_factory=list)
    verified: list[Row] = field(default_factory=list)
    matches: list[Match] = field(default_factory=list)


@dataclass(frozen=True)
class Inputs:
    """One run's normalized issuer, report and policy context."""

    issuers: list[Issuer]
    reports: list[Report]
    symbols: dict[int, SequenceSymbols]
    evidence: Evidence
    policy: Policy
    window: Window


def add_issuer_result(
    result: ResultTables,
    issuer: Issuer,
    reports: list[Report],
    own: Evidence,
    inputs: Inputs,
) -> None:
    """Accumulate one issuer's independently evaluated result categories."""
    matches = match_reports(reports, own.consensus, inputs.window)
    result.matches.extend(matches)
    metrics = rollup(reports, inputs.policy)
    summary = (*astuple(issuer), *astuple(metrics))
    result.summaries.append(summary)
    if metrics.growth_status != "growth_pass" or issuer.mechanical_status == "excluded":
        return
    result.growth.append(summary)
    if metrics.operating_status != "operating_pass":
        return
    result.operating.append(summary)
    if not inputs.evidence.malformed_rows:
        result.verified.extend(verified_rows(summary, matches, own, inputs, issuer.cik))


def build_snapshot(inputs: Inputs) -> ScreenSnapshot:
    """Compute all result tables through the single policy authority."""
    grouped: dict[int, list[Report]] = defaultdict(list)
    for report in inputs.reports:
        grouped[report.cik].append(report)
    result = ResultTables()
    evidence_by_cik = group_evidence(inputs.evidence)
    for issuer in inputs.issuers:
        relevant = sorted(grouped[issuer.cik], key=lambda r: (r.period_end, r.filed, r.accession))
        own_evidence = evidence_by_cik.get(issuer.cik, Evidence((), (), (), 0))
        add_issuer_result(result, issuer, relevant, own_evidence, inputs)
    return snapshot_tables(inputs, result)


def snapshot_tables(inputs: Inputs, result: ResultTables) -> ScreenSnapshot:
    """Translate results, not business logic, to immutable port artifacts."""
    history = (
        (
            m.report.cik,
            m.ticker,
            m.report.period_end,
            m.announcement_date,
            inputs.window.year,
            "unknown" if inputs.evidence.malformed_rows else quarter_status(m, inputs.policy),
        )
        for m in result.matches
    )
    return ScreenSnapshot(
        reports=table(REPORT_COLUMNS, (astuple(row) for row in inputs.reports)),
        issuer_screen=table(ROLLUP_COLUMNS, result.summaries),
        verified_screen=table(VERIFIED_COLUMNS, result.verified),
        consensus_matches=table(MATCH_COLUMNS, (match_row(m) for m in result.matches)),
        growth_candidates=table(ROLLUP_COLUMNS, result.growth),
        operating_candidates=table(ROLLUP_COLUMNS, result.operating),
        history_quarters=table(HISTORY_COLUMNS, history),
        issuers=table(ISSUER_COLUMNS, (astuple(issuer) for issuer in inputs.issuers)),
        issuer_symbols=table(
            SYMBOL_COLUMNS, ((cik, *row) for cik, rows in inputs.symbols.items() for row in rows)
        ),
    )
