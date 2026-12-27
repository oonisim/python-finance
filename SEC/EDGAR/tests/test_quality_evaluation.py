"""Quality-policy evidence and risk regression tests."""

import unittest

from screening.quality.evaluation import (
    QualityPolicy,
    paired_fcf,
    quality_status,
    risk_flags,
    sum_known,
)
from screening.quality.facts import Comparison


class QualityEvaluationTest(unittest.TestCase):
    """Ensure financial warnings never interpret incomplete evidence as safety."""

    def test_eps_requires_twenty_comparable_periods(self):
        """Scenario: EPS growth must be demonstrated for the full window.

        Given:    20 quarters of EPS 1.10 versus 1.00.
        When:     Screening the window, then omitting one observation.
        Then:     Complete data passes, missing data is unknown.
        """
        good = [Comparison(1.1, 1.0)] * 20
        self.assertEqual(quality_status(good, QualityPolicy()), "pass")
        self.assertEqual(quality_status(good[:-1], QualityPolicy()), "unknown")
        self.assertEqual(quality_status([*good[:-1], Comparison()], QualityPolicy()), "unknown")

    def test_eps_loss_not_percent_growth(self):
        """Scenario: both a loss quarter and missing data exist.

        Given:    Negative current EPS and positive prior.
        When:     Classifying EPS.
        Then:     The confirmed miss fails, even with a missing quarter.
        """
        self.assertEqual(
            quality_status([Comparison(-0.1, 0.2), Comparison()], QualityPolicy()), "fail"
        )

    def test_cash_and_debt_missing_not_zero(self):
        """Scenario: capex/debt not reported.

        Given:    CFO 100 and absent capex; one debt component absent.
        When:     Calculating FCF and debt.
        Then:     Both remain unknown.
        """
        self.assertIsNone(paired_fcf(Comparison(100, 80), Comparison()).value)
        self.assertIsNone(sum_known(30, None, 100))
        self.assertEqual(paired_fcf(Comparison(100, 80), Comparison(30, 20)).value, 70)

    def test_risk_flags(self):
        """Scenario: earnings cannot finance obligations.

        Given:    8 months runway, debt lower bound 4x, interest coverage 1.5x,
                  dividend yield 12%, dividends exceed FCF, CDS 1000bp.
        When:     Evaluating credit flags.
        Then:     Each corresponding warning appears, without guessing missing ROE.
        """
        actual = risk_flags(
            {
                "runway_months": 8,
                "net_debt_ebitda_lower_bound": 4,
                "interest_coverage": 1.5,
                "dividend_yield_pct": 12,
                "dividends_ttm": 10,
                "fcf_ttm": -2,
                "cds_5y_bp": 1000,
            },
            QualityPolicy(),
        )
        self.assertTrue(
            {
                "runway_lt_12m",
                "leveraged_lower_bound",
                "interest_coverage_low",
                "high_dividend_yield",
                "dividends_exceed_fcf",
                "cds_high",
                "cds_severe",
                "fcf_ttm_nonpositive",
            }
            <= set(actual)
        )
        self.assertNotIn("roe_below_floor", actual)


class InvestmentGrowthTest(unittest.TestCase):
    """Do not mechanically exclude a growing loss-making company."""

    def test_growth_loss_separate(self):
        """Scenario: intentional reinvestment keeps GAAP earnings negative.

        Given:    Positive revenue growth, improving CFO, and 24-month runway.
        When:     Classifying; then cutting runway to ten months.
        Then:     First is retained for review, second flagged high-risk.
        """
        from screening.quality.evaluation import investment_growth_track

        metrics = {
            "income_ttm": -20,
            "operating_ttm": -15,
            "revenue_growth_pct": 30,
            "cfo_ttm": -1,
            "cfo_change_usd": 10,
            "runway_months": 24,
        }
        self.assertEqual(
            investment_growth_track(metrics, QualityPolicy()), "investment_growth_watch"
        )
        metrics["runway_months"] = 10
        self.assertEqual(investment_growth_track(metrics, QualityPolicy()), "loss_track_high_risk")
