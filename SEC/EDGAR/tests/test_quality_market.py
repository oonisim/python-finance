"""Market adapter date, coverage and dividend conventions."""

import unittest
from datetime import UTC, date, datetime

from src.service.provider.quality_data.yahoo import observations


def timestamp(year, month, day):
    """Create a UTC market-calendar timestamp."""
    return int(datetime(year, month, day, tzinfo=UTC).timestamp())


class QualityMarketTest(unittest.TestCase):
    """Avoid stale, split-affected and partial history being treated as returns."""

    def test_complete_yield_and_split(self):
        """Scenario: matching USD chart has a year of prices and one cash dividend.

        Given:    Closing price $20 and one $2 dividend.
        When:     Evaluating a full year; then adding a stock split.
        Then:     Observed yield is exactly 10%; split makes yield unknown.
        """
        chart = {
            "meta": {"currency": "USD", "symbol": "ABC"},
            "timestamp": [timestamp(2025, 12, 24), timestamp(2026, 12, 24)],
            "indicators": {"quote": [{"close": [15, 20]}]},
            "events": {"dividends": {"i": {"amount": 2, "date": timestamp(2026, 6, 1)}}},
        }
        payload = {"chart": {"result": [chart]}}
        result = observations(payload, "ABC", date(2026, 12, 28))
        self.assertEqual(result[1]["value"], 10)
        chart["events"]["splits"] = {"i": {"numerator": 2}}
        result = observations(payload, "ABC", date(2026, 12, 28))
        self.assertEqual([r["metric"] for r in result], ["price_usd"])
