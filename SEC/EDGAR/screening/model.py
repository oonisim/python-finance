"""Financial evidence and policy parameters independent of storage technology.

flowchart LR
    SEC --> Report
    JSON --> Policy
    Report --> Evaluator
    Policy --> Evaluator
"""

from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class Report:  # pylint: disable=too-many-instance-attributes  # immutable schema
    """The current/prior comparable quarterly values; absent values are not zero."""

    cik: int
    name: str
    accession: str
    form: str
    filed: date
    period_end: date
    revenue: float | None
    prior_revenue: float | None
    revenue_tag: str | None
    revenue_method: str
    revenue_source_accession: str | None
    operating_income: float | None
    prior_operating_income: float | None
    operating_method: str
    operating_source_accession: str | None
    cfo_ytd: float | None
    prior_cfo_ytd: float | None

    @property
    def growth_pct(self) -> float | None:
        """Return comparable year-on-year revenue growth in percentage points."""
        if self.prior_revenue is None or self.prior_revenue <= 0:
            return None
        if self.revenue is None or self.revenue < 0:
            return None
        return 100 * (self.revenue / self.prior_revenue - 1)


@dataclass(frozen=True)
class Issuer:
    """Issuer-level mechanical exclusions apply across all share classes."""

    cik: int
    name: str
    sic: int | None
    mechanical_status: str
    mechanical_reason: str


@dataclass(frozen=True)
class Policy:  # pylint: disable=too-many-instance-attributes  # immutable schema
    """Screen thresholds and the independent issuer exclusion lists."""

    growth_floor: float
    pe_ceiling: float
    price_ceiling: float
    price_max_age_days: int
    review_max_age_days: int
    excluded_ciks: tuple[int, ...]
    excluded_symbols: tuple[str, ...]
    excluded_sic: tuple[int, ...]
    excluded_sic_ranges: tuple[tuple[int, int], ...]
    review_sic: tuple[int, ...]


@dataclass(frozen=True)
class Window:
    """A target release year and the observation date, both explicit."""

    year: int
    as_of: date

    @property
    def start(self) -> date:
        """First date included in the target year."""
        return date(self.year, 1, 1)

    @property
    def cutoff(self) -> date:
        """Last possible release date under the requested as-of."""
        return min(self.as_of, date(self.year, 12, 31))
