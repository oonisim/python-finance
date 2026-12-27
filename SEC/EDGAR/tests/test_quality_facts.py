"""Quality fact normalization tests, including quarterly EPS basis."""

import unittest
from datetime import date

from screening.normalization import Fact, Filing
from screening.quality.facts import duration_pair, extract


class QualityFactsTest(unittest.TestCase):
    """Validate SEC units and avoid subtracting weighted-average earnings rates."""

    def test_eps_annual_not_subtracted(self):
        """Scenario: the report provides annual EPS only.

        Given:    A 10-K and an annual EPS of 4.
        When:     Requesting Q4 standalone EPS.
        Then:     The quarter is unknown, not 4 or annual minus YTD.
        """
        filing = Filing("a", "10-K", date(2026, 2, 1), date(2025, 12, 31))
        fact = Fact("a", "10-K", filing.filed, filing.end, date(2025, 1, 1), 4)
        self.assertIsNone(duration_pair([fact], filing, False).value)

    def test_eps_unit_and_cutoff(self):
        """Scenario: per-share facts differ from monetary totals.

        Given:    An original diluted EPS USD/shares and a later future observation.
        When:     Reading an earlier cutoff.
        Then:     Only the first per-share observation is retained.
        """
        data = {
            "facts": {
                "us-gaap": {
                    "EarningsPerShareDiluted": {
                        "units": {
                            "USD/shares": [
                                {
                                    "accn": "a",
                                    "form": "10-Q",
                                    "filed": "2026-05-01",
                                    "start": "2026-01-01",
                                    "end": "2026-03-31",
                                    "val": 1,
                                },
                                {
                                    "accn": "b",
                                    "form": "10-Q",
                                    "filed": "2026-08-01",
                                    "start": "2026-04-01",
                                    "end": "2026-06-30",
                                    "val": 2,
                                },
                            ]
                        }
                    }
                }
            }
        }
        result = extract(data, date(2026, 6, 1))["EarningsPerShareDiluted"]
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].value, 1)
