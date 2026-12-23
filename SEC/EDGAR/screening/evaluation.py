"""Independent screening authority; SEC evidence and current policy in, decisions out.

flowchart LR
    Reports --> growth
    Reports --> operating
    ExternalEvidence --> consensus
    ExternalEvidence --> valuation
    ExternalEvidence --> review
    growth & operating & consensus & valuation & review --> Verified
"""

import itertools
from collections import defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date
from typing import TypeVar

from screening.evidence import Consensus, Evidence, Review, Valuation, source
from screening.model import Policy, Report, Window

BASES = {"gaap_diluted", "adjusted_diluted", "gaap_basic", "adjusted_basic"}


@dataclass(frozen=True)
class Rollup:  # pylint: disable=too-many-instance-attributes  # immutable schema
    """Explain the independent revenue and operating gates for an issuer."""

    report_count: int
    periods: int
    comparable_growth: int
    minimum_growth_pct: float | None
    revenue_four_quarters: float | None
    operating_income_four_quarters: float | None
    prior_operating_income_four_quarters: float | None
    latest_period: date | None
    latest_operating_income: float | None
    latest_prior_operating_income: float | None
    latest_cfo_ytd: float | None
    latest_prior_cfo_ytd: float | None
    growth_status: str
    operating_status: str


def classify_issuer(
    cik: int, tickers: Sequence[str], sic: int | None, policy: Policy
) -> tuple[str, str]:
    """Apply issuer-wide mechanical exclusions, never infer affirmative social review."""
    if cik in policy.excluded_ciks:
        return "excluded", "CIK exclusion"
    if {ticker.upper() for ticker in tickers} & set(policy.excluded_symbols):
        return "excluded", "issuer has excluded security symbol"
    if sic in policy.excluded_sic:
        return "excluded", f"SIC {sic}"
    if sic is not None and any(lo <= sic <= hi for lo, hi in policy.excluded_sic_ranges):
        return "excluded", f"SIC {sic} in excluded range"
    if sic is None or sic in policy.review_sic:
        return "review", "missing SIC or requires industry review"
    return "preliminary", "not on mechanical exclusion list; review required"


def complete_sum(values: Sequence[float | None]) -> float | None:
    """A partial sum is not a comparable complete result."""
    return sum(v for v in values if v is not None) if values and None not in values else None


def growth_status(reports: list[Report], policy: Policy) -> str:
    """Require exactly four consecutive comparable quarterly reports."""
    if not reports:
        return "no_eligible_reports"
    periods = [r.period_end for r in reports]
    if len(periods) != 4 or len(set(periods)) != 4:
        return "incomplete_or_conflicting_reports"
    if any(not 70 <= (b - a).days <= 110 for a, b in itertools.pairwise(periods)):
        return "incomplete_or_conflicting_reports"
    growth = [r.growth_pct for r in reports]
    if None in growth:
        return "missing_revenue_comparison"
    return (
        "growth_pass"
        if all(x >= policy.growth_floor for x in growth if x is not None)
        else "growth_fail"
    )


def operating_status(reports: list[Report]) -> str:
    """Check comparable core operating income and cash flow, not net investment gains."""
    if not reports:
        return "operating_evidence_incomplete"
    current = [r.operating_income for r in reports]
    prior = [r.prior_operating_income for r in reports]
    latest = reports[-1]
    if len(reports) != 4 or None in current or None in prior:
        return "operating_evidence_incomplete"
    if latest.cfo_ytd is None or latest.prior_cfo_ytd is None:
        return "operating_evidence_incomplete"
    now, old = complete_sum(current), complete_sum(prior)
    assert now is not None and old is not None
    assert latest.operating_income is not None and latest.prior_operating_income is not None
    if any(x is not None and x <= 0 for x in current) or latest.cfo_ytd <= 0:
        return "operating_profit_or_cash_fail"
    if (
        now < old
        or latest.operating_income < latest.prior_operating_income
        or latest.cfo_ytd < latest.prior_cfo_ytd
    ):
        return "operating_trend_review"
    return "operating_pass"


def rollup(reports: list[Report], policy: Policy) -> Rollup:
    """Construct a complete metrics record without imputing missing facts."""
    growth = [r.growth_pct for r in reports if r.growth_pct is not None]
    latest = reports[-1] if reports else None
    return Rollup(
        len(reports),
        len({r.period_end for r in reports}),
        len(growth),
        min(growth) if growth else None,
        complete_sum([r.revenue for r in reports]),
        complete_sum([r.operating_income for r in reports]),
        complete_sum([r.prior_operating_income for r in reports]),
        latest.period_end if latest else None,
        latest.operating_income if latest else None,
        latest.prior_operating_income if latest else None,
        latest.cfo_ytd if latest else None,
        latest.prior_cfo_ytd if latest else None,
        growth_status(reports, policy),
        operating_status(reports),
    )


def announcement_date(report: Report, row: Consensus, window: Window) -> date | None:
    """Return the sourced announcement date only if visible and in the target window."""
    if row.announcement_at is None or not source(row.actual_source_url):
        return None
    announced = row.announcement_at.date()
    if (
        report.period_end <= announced <= report.filed
        and window.start <= announced <= window.cutoff
    ):
        return announced
    return None


def consensus_status(report: Report, row: Consensus, window: Window) -> str:
    """Compare same-basis dated estimates with SEC-reconciled released values."""
    if (
        announcement_date(report, row, window) is None
        or row.estimate_at is None
        or row.announcement_at is None
        or row.estimate_at >= row.announcement_at
    ):
        return "missing_invalid"
    if (
        row.actual_basis != row.estimate_basis
        or row.actual_basis not in BASES
        or row.currency != "USD"
        or not source(row.source_url)
    ):
        return "missing_invalid"
    rev, forecast = row.revenue_actual, row.revenue_estimate
    actual_eps, forecast_eps = row.eps_actual, row.eps_estimate
    if rev is None or forecast is None or actual_eps is None or forecast_eps is None:
        return "missing_invalid"
    if report.revenue is None or rev < 0 or forecast < 0:
        return "missing_invalid"
    if abs(rev - report.revenue) > max(10000, abs(report.revenue) * 0.00001):
        return "missing_invalid"
    return "pass" if actual_eps >= forecast_eps and rev >= forecast else "miss"


def valid_valuation(row: Valuation, policy: Policy, window: Window) -> bool:
    """Require recent same-security price, positive earnings, and strict ceilings."""
    if row.price_date is None or not source(row.source_url):
        return False
    if not 0 <= (window.as_of - row.price_date).days <= policy.price_max_age_days:
        return False
    price, eps = row.price_usd, row.ttm_gaap_eps
    return (
        price is not None
        and eps is not None
        and 0 < price < policy.price_ceiling
        and eps > 0
        and price / eps < policy.pe_ceiling
    )


def valid_review(row: Review, policy: Policy, window: Window) -> bool:
    """Accept only current, sourced affirmative review in all three dimensions."""
    if row.review_date is None:
        return False
    if not 0 <= (window.as_of - row.review_date).days <= policy.review_max_age_days:
        return False
    return all(
        status == "pass" and source(url)
        for status, url in (
            (row.industry_status, row.industry_source_url),
            (row.social_status, row.social_source_url),
            (row.core_earnings_status, row.core_earnings_source_url),
        )
    )


T = TypeVar("T")


def latest_unique(rows: Sequence[T], get_date: Callable[[T], date | None], as_of: date) -> T | None:
    """Do not fall back to stale records after a conflicting or malformed latest input."""
    dates = [(get_date(row), row) for row in rows]
    if any(day is None for day, _ in dates):
        return None
    eligible = [(day, row) for day, row in dates if day is not None and day <= as_of]
    if not eligible:
        return None
    latest = max(day for day, _ in eligible)
    matches = [row for day, row in eligible if day == latest]
    return matches[0] if len(matches) == 1 else None


@dataclass(frozen=True)
class Match:
    """A report/evidence join. Null row means no externally sourced comparison."""

    report: Report
    evidence: Consensus | None
    announcement_date: date | None
    status: str

    @property
    def ticker(self) -> str | None:
        """Security identity for this independent comparison."""
        return self.evidence.ticker if self.evidence else None


def match_reports(
    reports: list[Report], evidence: Sequence[Consensus], window: Window
) -> list[Match]:
    """Preserve all conflicting rows and an explicit unknown for unmatched reports."""
    index: dict[date | None, list[Consensus]] = defaultdict(list)
    for row in evidence:
        index[row.period_end].append(row)
    matches = []
    for report in reports:
        possible = index[report.period_end]
        if not possible:
            matches.append(Match(report, None, None, "missing_invalid"))
        for row in possible:
            matches.append(
                Match(
                    report,
                    row,
                    announcement_date(report, row, window),
                    consensus_status(report, row, window),
                )
            )
    return matches


def quarter_status(match: Match, policy: Policy) -> str:
    """Classify the historical quarter independently of today's valuation."""
    growth = match.report.growth_pct
    if match.announcement_date is None or growth is None:
        return "unknown"
    if growth < policy.growth_floor or match.status == "miss":
        return "miss"
    return "pass" if match.status == "pass" else "unknown"


def verified_security(
    ticker: str, matches: list[Match], evidence: Evidence, policy: Policy, window: Window
) -> tuple[Valuation, Review] | None:
    """Require four unambiguous report matches and the independent current gates."""
    own = [m for m in matches if m.ticker == ticker]
    if len(own) != 4 or len({m.report.period_end for m in own}) != 4:
        return None
    if any(m.status != "pass" for m in own):
        return None
    if any(c.ticker == ticker and c.period_end is None for c in evidence.consensus):
        return None
    price = latest_unique(
        [v for v in evidence.valuations if v.ticker == ticker], lambda v: v.price_date, window.as_of
    )
    review = latest_unique(evidence.reviews, lambda r: r.review_date, window.as_of)
    if (
        price
        and review
        and valid_valuation(price, policy, window)
        and valid_review(review, policy, window)
    ):
        return price, review
    return None


def group_evidence(evidence: Evidence) -> dict[int, Evidence]:
    """Index once by issuer, preserving independent immutable sets of records."""
    consensus: dict[int, list[Consensus]] = defaultdict(list)
    valuations: dict[int, list[Valuation]] = defaultdict(list)
    reviews: dict[int, list[Review]] = defaultdict(list)
    for row in evidence.consensus:
        if row.cik is not None:
            consensus[row.cik].append(row)
    for row in evidence.valuations:
        if row.cik is not None:
            valuations[row.cik].append(row)
    for row in evidence.reviews:
        if row.cik is not None:
            reviews[row.cik].append(row)
    return {
        cik: Evidence(tuple(consensus[cik]), tuple(valuations[cik]), tuple(reviews[cik]), 0)
        for cik in consensus.keys() | valuations.keys() | reviews.keys()
    }
