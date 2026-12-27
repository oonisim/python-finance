"""Separate foreign-issuer financial periods: no half-year-to-quarter fabrication."""

from datetime import date
from typing import Any

from screening.quality.evaluation import percent_growth
from screening.quality.facts import TAGS

FORMS = frozenset({"20-F", "40-F", "6-K"})
IFRS = {
    "revenue": ("Revenue",),
    "eps": ("DilutedEarningsLossPerShare",),
    "operating": ("ProfitLossFromOperatingActivities",),
    "income": ("ProfitLoss",),
    "cfo": ("CashFlowsFromUsedInOperatingActivities",),
    "capex": ("PurchaseOfPropertyPlantAndEquipment",),
    "gross_profit": ("GrossProfit",),
}
METRICS = ("revenue", "eps", "operating", "income", "cfo", "capex", "gross_profit")


def observations(company: dict, cutoff: date) -> list[dict]:
    """Parse original tagged duration facts across US GAAP and IFRS, all currencies."""
    return [
        record
        for taxonomy, tags in (("us-gaap", TAGS), ("ifrs-full", IFRS))
        for record in taxonomy_observations(
            company.get("facts", {}).get(taxonomy, {}), tags, taxonomy, cutoff
        )
    ]


def taxonomy_observations(facts: dict, tags: dict, taxonomy: str, cutoff: date) -> list[dict]:
    """Keep source taxonomy independent even when concepts have the same label."""
    result = []
    for metric in METRICS:
        for tag in tags.get(metric, ()):
            for unit, entries in facts.get(tag, {}).get("units", {}).items():
                result.extend(
                    record
                    for raw in entries
                    if (record := foreign_fact(raw, cutoff, metric, unit, taxonomy, tag))
                )
    return result


# pylint: disable-next=too-many-arguments,too-many-positional-arguments  # explicit provenance
def foreign_fact(
    raw: dict, cutoff: date, metric: str, unit: str, taxonomy: str, tag: str
) -> dict | None:
    """Validate a filing observation without reusing quarterly-only normalization."""
    if raw.get("form") not in FORMS or not raw.get("start"):
        return None
    start, end, filed = (date.fromisoformat(raw[k]) for k in ("start", "end", "filed"))
    duration = (end - start).days
    basis = (
        "annual"
        if 330 <= duration <= 390
        else "half_year"
        if 160 <= duration <= 200
        else "quarter"
        if 70 <= duration <= 110
        else None
    )
    if not basis or not start <= end <= filed <= cutoff:
        return None
    if raw["form"] in ("20-F", "40-F") and basis != "annual":
        return None
    return {
        "metric": metric,
        "tag": tag,
        "taxonomy": taxonomy,
        "unit": unit,
        "form": raw["form"],
        "start": str(start),
        "end": str(end),
        "filed": str(filed),
        "duration": duration,
        "basis": basis,
        "value": float(raw["val"]),
        "accession": raw["accn"],
    }


def paired(records: list[dict]) -> list[dict]:
    """Match same tag, currency, accession and duration against prior comparable year."""
    result = []
    for current in records:
        end = date.fromisoformat(current["end"])
        prior = [
            item
            for item in records
            if item["accession"] == current["accession"]
            and item["tag"] == current["tag"]
            and item["taxonomy"] == current["taxonomy"]
            and item["unit"] == current["unit"]
            and item["basis"] == current["basis"]
            and 350 <= (end - date.fromisoformat(item["end"])).days <= 380
            and abs(item["duration"] - current["duration"]) <= 10
        ]
        comparable = {item["value"] for item in prior}
        if len(comparable) != 1:
            continue
        previous = comparable.pop()
        result.append(
            {
                **current,
                "prior_value": previous,
                "yoy_pct": percent_growth(current["value"], previous),
            }
        )
    return result


def foreign_review(company: dict[str, Any], cutoff: date) -> tuple[dict, list[dict]]:
    """Return foreign comparable-period metrics, never a strict four-quarter pass."""
    pairs = paired(observations(company, cutoff))
    if not pairs:
        return {}, []
    newest = max(item["end"] for item in pairs)
    latest = [item for item in pairs if item["end"] == newest]
    forms = sorted({item["form"] for item in latest})
    basis = sorted({item["basis"] for item in latest})
    result = {
        "foreign_reporting_status": "separate_review_required",
        "foreign_latest_period": newest,
        "foreign_forms": ";".join(forms),
        "foreign_reporting_basis": ";".join(basis),
    }
    for metric in METRICS:
        candidates = [r for r in latest if r["metric"] == metric]
        if candidates:
            most_recent = max(r["filed"] for r in candidates)
            candidates = [r for r in candidates if r["filed"] == most_recent]
            # Ambiguous concepts/currencies remain unresolved rather than silently merged.
            values = {(r["value"], r["prior_value"], r["unit"], r["basis"]) for r in candidates}
            if len(values) == 1:
                item = candidates[0]
                result.update(
                    {
                        f"foreign_{metric}": item["value"],
                        f"foreign_{metric}_prior": item["prior_value"],
                        f"foreign_{metric}_growth_pct": item["yoy_pct"],
                        f"foreign_{metric}_unit": item["unit"],
                        f"foreign_{metric}_source_accession": item["accession"],
                    }
                )
    return result, pairs


def interim_review(row: dict, cutoff: date) -> dict:
    """Import source-reviewed 6-K/issuer statement when companyfacts has no XBRL."""
    try:
        end, prior, filed = (
            date.fromisoformat(row[k]) for k in ("period_end", "prior_period_end", "filed")
        )
        basis = row["basis"]
        if not (
            0 <= (cutoff - filed).days <= 400
            and end <= filed
            and 350 <= (end - prior).days <= 380
            and basis in ("quarter", "half_year", "annual")
            and row["source_url"].startswith("https://")
            and row["currency"]
        ):
            return {}
    except (ValueError, KeyError):
        return {}
    result = {
        "interim_period": str(end),
        "interim_basis": basis,
        "interim_currency": row["currency"],
        "interim_source": row["source_url"],
    }
    for metric in (*METRICS, "transaction_revenue", "customer_funds_change", "net_interest"):
        try:
            current, old = float(row[metric]), float(row[f"prior_{metric}"])
            result.update(
                {
                    f"interim_{metric}": current,
                    f"interim_{metric}_prior": old,
                    f"interim_{metric}_growth_pct": percent_growth(current, old),
                }
            )
        except (ValueError, KeyError):
            continue
    if all(f"interim_{k}" in result for k in ("cfo", "customer_funds_change")):
        result["interim_cfo_ex_customer_funds"] = (
            result["interim_cfo"] - result["interim_customer_funds_change"]
        )
        result["interim_cfo_ex_customer_funds_prior"] = (
            result["interim_cfo_prior"] - result["interim_customer_funds_change_prior"]
        )
    return result
