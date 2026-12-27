"""Pure quality-growth risk evaluation. All amounts USD, spreads basis points."""

from dataclasses import dataclass

from screening.quality.facts import Comparison

Number = float | None


@dataclass(frozen=True)
class QualityPolicy:  # pylint: disable=too-many-instance-attributes  # immutable policy
    """Conservative configurable heuristics, not universal industry standards."""

    eps_growth_floor: float = 5.0
    roe_floor: float = 15.0
    max_net_debt_ebitda: float = 3.0
    min_interest_coverage: float = 2.0
    min_runway_months: float = 12.0
    dividend_yield_warning: float = 10.0
    cds_warning_bp: float = 500.0
    cds_severe_bp: float = 1000.0


def percent_growth(current: Number, prior: Number) -> Number:
    """Positive comparable base required; loss-to-profit is not percentage growth."""
    return 100 * (current / prior - 1) if current is not None and prior and prior > 0 else None


def ratio(numerator: Number, denominator: Number) -> Number:
    """Unknown or nonpositive denominator never generates a valuation ratio."""
    return (
        numerator / denominator
        if numerator is not None and denominator and denominator > 0
        else None
    )


def subtract(left: Number, right: Number) -> Number:
    """No imputation, even for absent capital expenditures."""
    return left - right if left is not None and right is not None else None


def sum_known(*values: Number) -> Number:
    """Require all debt components rather than silently assigning missing debt zero."""
    return sum(v for v in values if v is not None) if None not in values else None


def paired_fcf(cfo: Comparison, capex: Comparison) -> Comparison:
    """Free cash flow before financing and acquisitions, not liquid cash balance."""
    return Comparison(subtract(cfo.value, capex.value), subtract(cfo.prior, capex.prior))


def quality_status(eps: list[Comparison], policy: QualityPolicy, expected: int = 20) -> str:
    """A single confirmed quarterly miss fails; any missing pair prevents pass."""
    if any(
        r.value is not None
        and r.prior is not None
        and (
            r.value <= 0
            or r.prior <= 0
            or percent_growth(r.value, r.prior) < policy.eps_growth_floor
        )
        for r in eps
    ):
        return "fail"
    if len(eps) != expected or any(r.value is None or r.prior is None for r in eps):
        return "unknown"
    return "pass"


def risk_flags(metrics: dict, policy: QualityPolicy) -> list[str]:
    """Report warnings and missing evidence separately; never count unknown as safe."""
    flags = []
    rules = (
        ("roe_pct", lambda x: x < policy.roe_floor, "roe_below_floor"),
        (
            "net_debt_ebitda_lower_bound",
            lambda x: x > policy.max_net_debt_ebitda,
            "leveraged_lower_bound",
        ),
        ("net_debt_ebitda", lambda x: x > policy.max_net_debt_ebitda, "leveraged"),
        ("interest_coverage", lambda x: x < policy.min_interest_coverage, "interest_coverage_low"),
        ("runway_months", lambda x: x < policy.min_runway_months, "runway_lt_12m"),
        ("dividend_yield_pct", lambda x: x >= policy.dividend_yield_warning, "high_dividend_yield"),
        ("cds_5y_bp", lambda x: x >= policy.cds_warning_bp, "cds_high"),
        ("cds_5y_bp", lambda x: x >= policy.cds_severe_bp, "cds_severe"),
    )
    for name, check, flag in rules:
        value = metrics.get(name)
        if value is not None and check(value):
            flags.append(flag)
    for name in ("operating_ttm", "cfo_ttm", "fcf_ttm"):
        value = metrics.get(name)
        if value is not None and value <= 0:
            flags.append(f"{name}_nonpositive")
    for name in ("revenue_growth_pct", "operating_growth_pct", "cfo_growth_pct", "fcf_growth_pct"):
        value = metrics.get(name)
        if value is not None and value < 0:
            flags.append(f"{name}_negative")
    dividends, fcf = metrics.get("dividends_ttm"), metrics.get("fcf_ttm")
    if dividends is not None and fcf is not None and dividends > 0 and dividends > fcf:
        flags.append("dividends_exceed_fcf")
    return flags + cash_quality_flags(metrics, policy)


def cash_quality_flags(metrics: dict, policy: QualityPolicy) -> list[str]:
    """Detect growth versus cash-conversion deterioration for independent review."""
    flags = []
    revenue_growth = metrics.get("revenue_growth_pct")
    if revenue_growth is not None and revenue_growth >= policy.eps_growth_floor:
        for name in ("operating", "cfo", "fcf"):
            change = metrics.get(f"{name}_change_usd")
            if change is not None and change <= 0:
                flags.append(f"sales_grow_{name}_stagnant_or_down")
    dso = metrics.get("dso_change_days")
    if dso is not None and dso > 15:
        flags.append("dso_rising_review_cash_independence")
    ar, rev = metrics.get("receivables_yoy_pct"), metrics.get("revenue_growth_pct")
    if ar is not None and rev is not None and ar - rev > 15:
        flags.append("receivables_outgrow_revenue")
    conversion = metrics.get("cfo_revenue_change_pp")
    if conversion is not None and conversion < -5:
        flags.append("cash_conversion_deteriorated")
    return flags


def investment_growth_track(metrics: dict, policy: QualityPolicy) -> str:
    """Retain deliberate growth investment candidates as a separate research cohort.

    Qualitative investment intent, unit economics and actual adoption need
    independent evidence; quantitative positives alone never certify sustainability.
    """
    income, operating = metrics.get("income_ttm"), metrics.get("operating_ttm")
    if not any(x is not None and x <= 0 for x in (income, operating)):
        return "not_loss_track" if income is not None and operating is not None else "unknown"
    runway = metrics.get("runway_months")
    if runway is not None and runway < policy.min_runway_months:
        return "loss_track_high_risk"
    revenue, cfo = metrics.get("revenue_growth_pct"), metrics.get("cfo_ttm")
    cfo_delta = metrics.get("cfo_change_usd")
    cash_improving = (cfo is not None and cfo > 0) or (cfo_delta is not None and cfo_delta > 0)
    if revenue is not None and revenue >= policy.eps_growth_floor and cash_improving:
        return "investment_growth_watch"
    return "loss_track_unverified_or_weak"
