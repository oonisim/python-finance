"""Social-value and adoption gates require sourced real use."""

import unittest
from datetime import date

from screening.quality.adoption import adoption_record


class QualityAdoptionTest(unittest.TestCase):
    """Treat promises and missing evidence distinctly from proven adoption."""

    def test_pass_only_with_all_fields(self):
        """Scenario: reviewed breakthrough with identified customer implementation.

        Given:    Both reviews passed with URLs and concrete evidence.
        When:     Classifying that evidence, then removing the customer identity.
        Then:     First passes; second becomes unknown.
        """
        row = {
            "review_date": "2026-12-28",
            "impact_status": "pass",
            "adoption_status": "pass",
            "impact_pathway": "breakthrough",
            "lifecycle": "expansion",
            "lifecycle_evidence": "growing use",
            "lifecycle_source": "https://example.com/growth",
            "problem": "disease",
            "mechanism": "new approach",
            "users": "named customer",
            "use_case": "production",
            "selection_reason": "benefit",
            "adoption_evidence": "paid deployment",
            "limitation": "not yet randomized",
            "impact_source": "https://example.com/impact",
            "adoption_source": "https://example.com/adoption",
        }
        self.assertEqual(
            adoption_record(row, date(2026, 12, 28))["societal_adoption_status"], "pass"
        )
        row["users"] = ""
        self.assertEqual(
            adoption_record(row, date(2026, 12, 28))["societal_adoption_status"], "unknown"
        )
