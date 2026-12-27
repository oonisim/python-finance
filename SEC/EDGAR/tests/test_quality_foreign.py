"""Foreign annual and interim periods remain separate from 10-Q."""

import unittest
from datetime import date

from screening.quality.foreign import foreign_fact, paired


class ForeignTest(unittest.TestCase):
    """Foreign data inclusion must not create synthetic quarterly financials."""

    def test_20f_and_6k_periods(self):
        """Scenario: same-currency annual 20-F contains previous year comparison.

        Given:    Original 20-F with annual 100 and 80, and later 6-K six-month data.
        When:     Matching comparisons and classifying the filing period.
        Then:     Annual growth 25%; 6-K is labelled half_year, not quarter.
        """
        common = {"form": "20-F", "filed": "2026-06-25", "accn": "a"}
        prior = foreign_fact(
            {**common, "start": "2024-04-01", "end": "2025-03-31", "val": 80},
            date(2026, 12, 28),
            "revenue",
            "USD",
            "us-gaap",
            "Revenue",
        )
        current = foreign_fact(
            {**common, "start": "2025-04-01", "end": "2026-03-31", "val": 100},
            date(2026, 12, 28),
            "revenue",
            "USD",
            "us-gaap",
            "Revenue",
        )
        result = paired([prior, current])
        self.assertEqual(result[0]["yoy_pct"], 25)
        self.assertEqual(result[0]["basis"], "annual")
        half = foreign_fact(
            {
                "form": "6-K",
                "filed": "2026-11-13",
                "accn": "b",
                "start": "2026-04-01",
                "end": "2026-09-30",
                "val": 60,
            },
            date(2026, 12, 28),
            "revenue",
            "USD",
            "us-gaap",
            "Revenue",
        )
        self.assertEqual(half["basis"], "half_year")
