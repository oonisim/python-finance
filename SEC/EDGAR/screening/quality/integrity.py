"""Source-reviewed transaction independence and material conduct evidence."""

from datetime import date

from screening.quality.adoption import valid_url


def integrity_record(row: dict, as_of: date) -> dict:
    """A documented linked customer-financing pattern is a mandate exclusion.

    Missing or inconclusive information never certifies commercial independence.
    The evidence is supplied by a reviewer, not inferred as fraud by this program.
    """
    try:
        reviewed = date.fromisoformat(row["review_date"])
        valid = (
            0 <= (as_of - reviewed).days <= 120
            and valid_url(row["source_url"])
            and bool(row["evidence"])
        )
    except (KeyError, ValueError):
        valid = False
    if not valid:
        return {"integrity_status": "review_required"}
    decision = row.get("decision")
    status = {
        "linked_customer_financing": "exclude_linked_customer_financing",
        "material_conduct_problem": "exclude_material_conduct",
        "independent_demand_verified": "review_pass",
    }.get(decision, "review_required")
    return {
        "integrity_status": status,
        "integrity_evidence": row["evidence"],
        "integrity_source": row["source_url"],
        "integrity_review_date": str(reviewed),
    }
