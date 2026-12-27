"""Period-aligned workforce productivity and independent scale economics."""

import math
from datetime import date

from screening.quality.adoption import valid_url
from screening.quality.evaluation import percent_growth, ratio


def number(row: dict, key: str) -> float | None:
    """Missing/non-finite numerical evidence remains unavailable."""
    try:
        value = float(row[key])
        return value if math.isfinite(value) else None
    except (KeyError, ValueError, TypeError):
        return None


def scalability_record(row: dict, as_of: date) -> dict:
    """Import comparable annual workforce figures, not unmatched TTM estimates.

    The reviewer attests same periods, currency, workforce definitions and
    outsourcing scope. Total personnel costs should include contract labor.
    One-off capacity investments are evidence review, not an automatic rejection.
    """
    try:
        end = date.fromisoformat(row["period_end"])
        prior = date.fromisoformat(row["prior_period_end"])
        valid = (
            0 <= (as_of - end).days <= 400
            and 350 <= (end - prior).days <= 380
            and valid_url(row["source_url"])
            and row.get("comparable_basis") == "yes"
            and bool(row.get("workforce_definition"))
        )
    except (KeyError, ValueError):
        valid = False
    if not valid:
        return {"scalability_status": "unverified"}
    current, previous = number(row, "average_fte"), number(row, "prior_average_fte")
    result = {
        "workforce_period_end": str(end),
        "workforce_source": row["source_url"],
        "workforce_definition": row["workforce_definition"],
        "fte_growth_pct": percent_growth(current, previous),
        "average_fte": current,
    }
    growth = {}
    for name in ("revenue", "gross_profit", "operating", "cfo", "volume", "personnel_cost"):
        now, old = number(row, name), number(row, f"prior_{name}")
        per_person, old_per_person = ratio(now, current), ratio(old, previous)
        result[f"annual_{name}_per_fte"] = per_person
        result[f"annual_{name}_per_fte_growth_pct"] = percent_growth(per_person, old_per_person)
        growth[name] = percent_growth(now, old)
    return {**result, **scale_decision(result, growth, row)}


def scale_decision(metrics: dict, growth: dict, evidence: dict) -> dict:
    """Distinguish improving productivity from human-month scaling and incomplete costs."""
    rev, staff, cost = growth["revenue"], metrics["fte_growth_pct"], growth["personnel_cost"]
    outsourcing = evidence.get("includes_outsourcing") == "yes"
    result = {
        "annual_personnel_cost_growth_pct": cost,
        "annual_revenue_growth_pct": rev,
        "personnel_cost_includes_outsourcing": outsourcing,
    }
    if None in (rev, staff, cost) or not outsourcing:
        return {**result, "scalability_status": "unverified"}
    if rev > 0 and (staff >= rev or cost >= rev):
        status = "human_month_or_cost_growth_review"
    elif rev > 0 and staff < rev and cost < rev:
        status = "operating_scale_evidence"
    else:
        status = "scale_not_established"
    return {**result, "scalability_status": status}
