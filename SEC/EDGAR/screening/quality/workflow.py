"""Evaluate the candidate ledger with a provider-independent quality overlay."""

from datetime import date
from itertools import pairwise

from screening.quality.evaluation import (
    QualityPolicy,
    paired_fcf,
    percent_growth,
    quality_status,
    ratio,
    risk_flags,
    sum_known,
)
from screening.quality.facts import comparison, extract, reports, trailing


def evaluate(company: dict, as_of: date, policy: QualityPolicy) -> tuple[dict, list[dict]]:
    """Produce evidence-level comparisons and one explicit issuer-quality record."""
    index = extract(company, as_of)
    filings = reports(index, date(2020, 1, 1), as_of)
    if not filings:
        return {"quality_status": "unknown", "unknown": "no_original_filings"}, []
    quarters = [f for f in filings if f.filed.year >= 2022]
    evidence = []
    eps = []
    revenues = []
    for filing in quarters:
        values = {
            name: comparison(index, filing, name, "quarter")
            for name in ("revenue", "eps", "operating")
        }
        eps.append(values["eps"])
        revenues.append(values["revenue"])
        evidence.append(
            {
                "period_end": str(filing.end),
                "filed": str(filing.filed),
                "accession": filing.accession,
                "comparisons": values,
            }
        )
    expected = (as_of.year - 2022 + 1) * 4
    eps_status = quality_status(eps, policy, expected)
    if eps_status == "pass" and any(
        not 70 <= (b.end - a.end).days <= 110 for a, b in pairwise(quarters)
    ):
        eps_status = "unknown"
    metrics, evidence = summarize(index, filings, evidence, eps, eps_status)
    metrics["revenue_growth_status"] = quality_status(revenues, policy, expected)
    return metrics, evidence


def summarize(index, filings, evidence, eps, eps_status):  # pylint: disable=too-many-locals  # one immutable metrics record
    """Summarize cash flows and balance sheet without external market data."""
    latest = filings[-1]
    flows = {
        name: trailing(index, filings, name)
        for name in (
            "revenue",
            "income",
            "gross_profit",
            "operating_expenses",
            "rd",
            "sga",
            "stock_comp",
            "labor",
            "operating",
            "cfo",
            "capex",
            "da",
            "interest",
            "dividends",
        )
    }
    balance = {
        name: comparison(index, latest, name, "instant")
        for name in (
            "equity",
            "cash",
            "borrowings",
            "debt_current",
            "debt_noncurrent",
            "receivables",
            "contract_assets",
        )
    }
    fcf = paired_fcf(flows["cfo"], flows["capex"])
    equity = balance["equity"]
    average_equity = (
        (equity.value + equity.prior) / 2
        if equity.value is not None
        and equity.prior is not None
        and min(equity.value, equity.prior) > 0
        else None
    )
    cash = balance["cash"].value
    debt = sum_known(
        *(balance[name].value for name in ("borrowings", "debt_current", "debt_noncurrent"))
    )
    debt_lower = (
        sum(
            v.value
            for k, v in balance.items()
            if k in ("borrowings", "debt_current", "debt_noncurrent") and v.value is not None
        )
        if any(
            balance[k].value is not None for k in ("borrowings", "debt_current", "debt_noncurrent")
        )
        else None
    )
    ebitda = sum_known(flows["operating"].value, flows["da"].value)
    net_debt = debt - cash if debt is not None and cash is not None else None
    roe = ratio(flows["income"].value, average_equity)
    runway = (
        ratio(cash * 12, -fcf.value)
        if cash is not None and fcf.value is not None and fcf.value < 0
        else None
    )
    metrics = {
        "latest_period": str(latest.end),
        "latest_filing": latest.accession,
        "eps_growth_status": eps_status,
        "eps_quarters_observed": len(eps),
        "eps_quarters_comparable": sum(r.value is not None and r.prior is not None for r in eps),
        "roe_pct": roe * 100 if roe is not None else None,
        "net_debt": net_debt,
        "net_debt_ebitda": ratio(net_debt, ebitda),
        "debt_lower_bound": debt_lower,
        "net_debt_ebitda_lower_bound": ratio(debt_lower - cash, ebitda)
        if debt_lower is not None and cash is not None
        else None,
        "interest_coverage": ratio(flows["operating"].value, flows["interest"].value),
        "cash": cash,
        "runway_months": runway,
        "runway_status": (
            "not_burning"
            if fcf.value is not None and fcf.value >= 0
            else "measured"
            if runway is not None
            else "unknown"
        ),
        "fcf_ttm": fcf.value,
        "fcf_growth_pct": percent_growth(fcf.value, fcf.prior),
        "cash_less_debt_due_12m": cash - balance["debt_current"].value
        if cash is not None and balance["debt_current"].value is not None
        else None,
    }
    for name, value in flows.items():
        metrics[f"{name}_ttm"] = value.value
        metrics[f"{name}_growth_pct"] = percent_growth(value.value, value.prior)
        metrics[f"{name}_change_usd"] = (
            value.value - value.prior
            if value.value is not None and value.prior is not None
            else None
        )
    metrics.update(cash_integrity(flows, balance))
    for name in ("operating_expenses", "rd", "sga", "stock_comp", "labor"):
        cost_ratio = ratio(flows[name].value, flows["revenue"].value)
        metrics[f"{name}_revenue_pct"] = 100 * cost_ratio if cost_ratio is not None else None
    evidence.append(
        {
            "period_end": str(latest.end),
            "filed": str(latest.filed),
            "accession": latest.accession,
            "trailing": flows,
            "balance": balance,
        }
    )
    return metrics, evidence


def finish(metrics: dict, market: dict, policy: QualityPolicy) -> dict:
    """Merge separately dated market observations; missing metrics stay explicit."""
    metrics = {**metrics, **market}
    warnings = risk_flags(metrics, policy)
    fields = (
        "roe_pct",
        "net_debt_ebitda",
        "interest_coverage",
        "dividend_yield_pct",
        "cds_5y_bp",
        "fcf_ttm",
        "cfo_growth_pct",
        "fcf_growth_pct",
        "operating_growth_pct",
    )
    missing = [field for field in fields if metrics.get(field) is None]
    if metrics.get("runway_status") == "unknown":
        missing.append("runway_months")
    metrics["warnings"] = ";".join(warnings)
    metrics["missing"] = ";".join(missing)
    if warnings or any(
        metrics.get(k) == "fail" for k in ("eps_growth_status", "revenue_growth_status")
    ):
        metrics["quality_status"] = "review_risk_or_growth_failure"
    elif missing or any(
        metrics.get(k) != "pass" for k in ("eps_growth_status", "revenue_growth_status")
    ):
        metrics["quality_status"] = "unknown"
    else:
        metrics["quality_status"] = "financial_screen_pass_only"
    return metrics


def cash_integrity(flows, balance):
    """Quantitative warning proxies. Not a determination of circular transactions."""
    revenue, cfo, income = (flows[k] for k in ("revenue", "cfo", "income"))
    receivables = balance["receivables"]
    dso = ratio(receivables.value, revenue.value)
    prior_dso = ratio(receivables.prior, revenue.prior)
    cash_ratio = ratio(cfo.value, revenue.value)
    old_ratio = ratio(cfo.prior, revenue.prior)
    return {
        "receivables_yoy_pct": percent_growth(receivables.value, receivables.prior),
        "contract_assets_yoy_pct": percent_growth(
            balance["contract_assets"].value, balance["contract_assets"].prior
        ),
        "dso_days": dso * 365 if dso is not None else None,
        "dso_change_days": (dso - prior_dso) * 365
        if dso is not None and prior_dso is not None
        else None,
        "cfo_revenue_pct": cash_ratio * 100 if cash_ratio is not None else None,
        "cfo_revenue_change_pp": (cash_ratio - old_ratio) * 100
        if cash_ratio is not None and old_ratio is not None
        else None,
        "cfo_net_income_ratio": ratio(cfo.value, income.value),
    }
