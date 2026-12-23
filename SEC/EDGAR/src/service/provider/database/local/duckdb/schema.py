"""Map logical snapshot fields to DuckDB physical scalar types.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| stdlib  | yes      | Physical identifier validation |

Call Flow
---------
schema -> identifier
       -> column_type

The adapter owns SQL identifiers and types, not business thresholds or decisions.
Empty outputs retain the same physical schema as nonempty outputs."""

import re

_INTEGER: set[str] = {
    "cik",
    "sic",
    "report_count",
    "periods",
    "comparable_growth",
    "year",
}
_NUMBER: set[str] = {
    "revenue",
    "prior_revenue",
    "operating_income",
    "prior_operating_income",
    "cfo_ytd",
    "prior_cfo_ytd",
    "minimum_growth_pct",
    "revenue_four_quarters",
    "operating_income_four_quarters",
    "prior_operating_income_four_quarters",
    "latest_operating_income",
    "latest_prior_operating_income",
    "latest_cfo_ytd",
    "latest_prior_cfo_ytd",
    "growth_pct",
    "eps_actual",
    "eps_estimate",
    "revenue_actual",
    "revenue_estimate",
    "price_usd",
    "ttm_gaap_eps",
    "pe_ttm",
}
_DATE: set[str] = {
    "filed",
    "period_end",
    "latest_period",
    "announcement_date",
    "price_date",
    "review_date",
}
_TIME: set[str] = {"announcement_at", "estimate_at"}
_TEXT: set[str] = {
    "name",
    "ticker",
    "exchange",
    "accession",
    "form",
    "revenue_tag",
    "revenue_method",
    "revenue_source_accession",
    "operating_method",
    "operating_source_accession",
    "mechanical_status",
    "mechanical_reason",
    "growth_status",
    "operating_status",
    "actual_basis",
    "estimate_basis",
    "source_url",
    "actual_source_url",
    "status",
    "valuation_source_url",
    "industry_source_url",
    "social_source_url",
    "core_earnings_source_url",
    "quarter_status",
}
_IDENTIFIER: re.Pattern[str] = re.compile(r"[a-z][a-z0-9_]*\Z")


def identifier(name: str) -> str:
    """Allow only simple identifiers and quote them for reserved-word safety."""
    if not _IDENTIFIER.fullmatch(name):
        raise ValueError("Invalid snapshot identifier")
    return f'"{name}"'


def column_type(name: str) -> str:
    """Map known logical fields to stable physical types; reject unknown fields."""
    for names, sql_type in (
        (_INTEGER, "BIGINT"),
        (_NUMBER, "DOUBLE"),
        (_DATE, "DATE"),
        (_TIME, "TIMESTAMPTZ"),
        (_TEXT, "VARCHAR"),
    ):
        if name in names:
            return sql_type
    raise ValueError("Unknown snapshot field")


def schema(columns: tuple[str, ...]) -> str:
    """Return provider-owned SQL column definitions for a typed snapshot table."""
    return ",".join(f"{identifier(name)} {column_type(name)}" for name in columns)
