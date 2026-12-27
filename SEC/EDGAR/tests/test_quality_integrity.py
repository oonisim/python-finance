"""Integrity review decisions cannot be inferred from an unsupported accusation."""

import unittest
from datetime import date

from screening.quality.integrity import integrity_record


class IntegrityTest(unittest.TestCase):
    """Require source evidence of seller-funded demand."""

    def test_linked_financing_needs_evidence(self):
        """Scenario: customer equipment purchase is tied to company-funded credit.

        Given:    Dated filing and concrete contract evidence in review.
        When:     Applying the mandate, then removing the source.
        Then:     First is excluded; second requires review.
        """
        row = {
            "review_date": "2026-12-28",
            "source_url": "https://example.com/filing",
            "evidence": "Customer guarantee contract requires product purchase",
            "decision": "linked_customer_financing",
        }
        self.assertEqual(
            integrity_record(row, date(2026, 12, 28))["integrity_status"],
            "exclude_linked_customer_financing",
        )
        row["source_url"] = ""
        self.assertEqual(
            integrity_record(row, date(2026, 12, 28))["integrity_status"], "review_required"
        )
