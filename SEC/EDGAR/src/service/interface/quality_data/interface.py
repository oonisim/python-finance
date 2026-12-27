"""Contract for retrieving dated SEC standardized company facts."""

from typing import Protocol


class CompanyFactsProvider(Protocol):  # pylint: disable=too-few-public-methods  # single capability
    """Obtain one issuer's standardized SEC companyfacts document."""

    def get(self, cik: int) -> dict:
        """Return the document or raise an explicit retrieval error."""
