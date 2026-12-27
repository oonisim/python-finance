"""Independent, human-reviewed evidence of social value and commercial adoption."""

from datetime import date
from urllib.parse import urlsplit


def valid_url(url: str) -> bool:
    """Validate provenance format; the workflow does not independently read its content."""
    parsed = urlsplit(url)
    return parsed.scheme == "https" and bool(parsed.netloc)


def adoption_record(row: dict, as_of: date) -> dict:
    """Allow two pathways: breakthrough or critical enabling input.

    Only explicit verified customer/usage evidence can pass the adoption gate.
    A signed agreement alone need not establish actual deployment.
    """
    fields = (
        "problem",
        "mechanism",
        "users",
        "use_case",
        "selection_reason",
        "adoption_evidence",
        "limitation",
    )
    try:
        reviewed = date.fromisoformat(row["review_date"])
        if not 0 <= (as_of - reviewed).days <= 120:
            return {"societal_adoption_status": "unknown"}
    except (KeyError, ValueError):
        return {"societal_adoption_status": "unknown"}
    review = row.get("impact_status"), row.get("adoption_status")
    lifecycle = row.get("lifecycle", "unknown")
    lifecycle_evidence = row.get("lifecycle_evidence", "")
    lifecycle_source = row.get("lifecycle_source", "")
    supported = all(valid_url(row.get(field, "")) for field in ("impact_source", "adoption_source"))
    life_supported = bool(lifecycle_evidence and valid_url(lifecycle_source))
    growth_lifecycle = lifecycle in ("recognition", "expansion") and life_supported
    if ("fail" in review and supported) or (
        lifecycle in ("maturity", "decline") and life_supported
    ):
        status = "fail"
    elif (
        review == ("pass", "pass")
        and row.get("impact_pathway") in ("breakthrough", "critical_input")
        and growth_lifecycle
        and all(row.get(field) for field in fields)
        and supported
    ):
        status = "pass"
    else:
        status = "unknown"
    return {
        "societal_adoption_status": status,
        "lifecycle": lifecycle,
        "lifecycle_evidence": lifecycle_evidence,
        "lifecycle_source": lifecycle_source,
        **{field: row.get(field, "") for field in fields},
        "impact_pathway": row.get("impact_pathway", ""),
        "impact_source": row.get("impact_source", ""),
        "adoption_source": row.get("adoption_source", ""),
        "review_date": str(reviewed),
    }
