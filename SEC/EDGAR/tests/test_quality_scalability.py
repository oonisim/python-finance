"""Workforce economics require comparable people costs, including contractors."""

import unittest
from datetime import date

from screening.quality.scalability import scalability_record


class ScalabilityTest(unittest.TestCase):
    """Revenue scalably growing more rapidly than total workforce cost."""

    def test_productivity_and_outside_costs(self):
        """Scenario: revenue triples but average FTE and people cost double.

        Given:    Comparable annual periods, same FTE scope and outsourced cost included.
        When:     Reviewing the workforce figures, then omitting outsourcing coverage.
        Then:     Revenue per FTE improves 50%; scale is unverified without total costs.
        """
        row = {
            "period_end": "2026-03-31",
            "prior_period_end": "2025-03-31",
            "source_url": "https://example.com/report",
            "comparable_basis": "yes",
            "workforce_definition": "average FTE, consistent scope",
            "average_fte": "20",
            "prior_average_fte": "10",
            "revenue": "300",
            "prior_revenue": "100",
            "personnel_cost": "100",
            "prior_personnel_cost": "50",
            "includes_outsourcing": "yes",
        }
        result = scalability_record(row, date(2026, 12, 28))
        self.assertEqual(result["annual_revenue_per_fte_growth_pct"], 50)
        self.assertEqual(result["scalability_status"], "operating_scale_evidence")
        row["includes_outsourcing"] = "no"
        self.assertEqual(
            scalability_record(row, date(2026, 12, 28))["scalability_status"], "unverified"
        )
