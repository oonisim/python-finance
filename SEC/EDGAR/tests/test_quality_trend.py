"""Verify persistent decline and recovery are separate decisions."""

import unittest

from screening.quality.trend import classify_trend


class TrendTest(unittest.TestCase):
    """A long-term downtrend alone must not obscure a real reversal."""

    def test_reversal_watch_and_decline(self):
        """Scenario: sustained prior decline then recovery versus continued losses.

        Given:    12/6 month losses and prices below long moving averages.
        When:     Recent positive and rising 50-day trend replaces the decline.
        Then:     Continued decline excludes; recovery is watch then confirming above SMA200.
        """
        data = {
            "return_12m_pct": -40,
            "return_6m_pct": -25,
            "return_3m_pct": -10,
            "return_1m_pct": -5,
            "price_vs_sma50_pct": -5,
            "price_vs_sma200_pct": -10,
            "sma50_change_20d_pct": -2,
        }
        self.assertEqual(classify_trend(data), "persistent_downtrend_exclude")
        data.update(return_3m_pct=15, return_1m_pct=8, price_vs_sma50_pct=3, sma50_change_20d_pct=2)
        self.assertEqual(classify_trend(data), "reversal_watch")
        data["price_vs_sma200_pct"] = 2
        self.assertEqual(classify_trend(data), "reversal_confirming")
        del data["return_12m_pct"]
        self.assertEqual(classify_trend(data), "unknown")
