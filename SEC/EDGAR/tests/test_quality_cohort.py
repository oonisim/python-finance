"""A young public company can be researched without treating gaps as history."""

import unittest
from datetime import date

from screening.quality.cohort import coverage
from screening.quality.evaluation import QualityPolicy
from screening.quality.facts import Comparison


class CohortTest(unittest.TestCase):
    """Require independently established first public report and continuity."""

    def test_short_history_not_equivalent_to_established(self):
        """Scenario: four public quarters since a documented IPO.

        Given:    Four complete comparable growing quarters.
        When:     Checking with independent IPO dates, then removing IPO evidence.
        Then:     Shorter growth passes only in its lane; missing dates stay unverified.
        """
        observations = [
            {
                "period_end": day,
                "comparisons": {"eps": Comparison(2, 1), "revenue": Comparison(2, 1)},
            }
            for day in ("2025-12-31", "2026-03-31", "2026-06-30", "2026-09-30")
        ]
        ipo = {
            "ipo_date": "2025-12-01",
            "first_report_period_end": "2025-12-31",
            "first_announcement": "2026-02-01",
            "source_url": "https://example.com/ipo",
            "first_report_source_url": "https://example.com/report",
        }
        self.assertEqual(
            coverage(observations, ipo, date(2026, 12, 28), QualityPolicy()),
            "short_history_growth_pass_only",
        )
        self.assertEqual(
            coverage(observations, None, date(2026, 12, 28), QualityPolicy()), "unverified_history"
        )
        self.assertEqual(
            coverage(observations[1:], ipo, date(2026, 12, 28), QualityPolicy()),
            "unverified_history",
        )
