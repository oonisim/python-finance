"""Separate proven shorter public history from incomplete issuer data."""

from datetime import date
from itertools import pairwise
from urllib.parse import urlsplit

from screening.quality.evaluation import QualityPolicy, quality_status


# pylint: disable-next=too-many-return-statements  # explicit evidence gate failures
def coverage(observations: list[dict], ipo: dict | None, as_of: date, policy: QualityPolicy) -> str:
    """Never exempt missing historical quarters without a sourced first public report."""
    quarters = sorted(
        (item for item in observations if "comparisons" in item),
        key=lambda item: item["period_end"],
    )
    days = [date.fromisoformat(item["period_end"]) for item in quarters]
    continuous = all(70 <= (b - a).days <= 110 for a, b in pairwise(days))
    if len(quarters) == (as_of.year - 2022 + 1) * 4 and continuous:
        return "established_window"
    if not ipo:
        return "unverified_history"
    try:
        listing = date.fromisoformat(ipo["ipo_date"])
        first_period = date.fromisoformat(ipo["first_report_period_end"])
        first_release = date.fromisoformat(ipo["first_announcement"])
        urls = [urlsplit(ipo[k]) for k in ("source_url", "first_report_source_url")]
        if not all(url.scheme == "https" and url.netloc for url in urls):
            return "unverified_history"
        if not listing <= first_release <= as_of or first_period > first_release:
            return "unverified_history"
        if not quarters or date.fromisoformat(quarters[0]["period_end"]) != first_period:
            return "unverified_history"
    except (ValueError, KeyError):
        return "unverified_history"
    if not continuous:
        return "unverified_history"
    if (as_of - days[-1]).days > 160:
        return "unverified_history"
    count = len(quarters)
    if count < 4:
        return "early_watch"
    statuses = [
        quality_status([q["comparisons"][metric] for q in quarters], policy, count)
        for metric in ("eps", "revenue")
    ]
    if "fail" in statuses:
        return "short_history_growth_fail"
    if any(s != "pass" for s in statuses):
        return "short_history_unverified"
    return "short_history_growth_pass_only"
