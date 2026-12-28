"""Specify synthetic price/replay policy behavior independently of any market-data vendor.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| unittest, datetime, dataclasses (stdlib) | yes | Test runner and fixture variation |
| market_data.interface.history | yes | Immutable synthetic completed sessions |
| market_momentum.indicators/policy/replay/scanner | yes | Public domain APIs under test |

Call Flow
---------
unittest -> TestPriceTransitions.test_*() -> history_of() -> public domain API
    -> compare stage, numeric evidence, historical transitions, or explicit failure

Pipeline/helper map
-------------------
history_of builds a synthetic USD constant-price or rising/falling daily fixture;
replace modifies only the tested volume or chronological prefix. Each test covers
one documented mechanism using explicit data, never real prices or remote data.

Ownership
---------
This is a test module; it owns only fixture construction and observable assertions.
Production modules do not import tests; no provider, I/O or decision logic belongs here.
"""

import unittest
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from itertools import pairwise
from typing import Any

from market_data.interface.history import Bar, History
from market_momentum.indicators import high_events, preceding_drawdown, relative_volume
from market_momentum.policy import Policy
from market_momentum.replay import replay
from market_momentum.scanner import scan


def history_of(prices: list[float], **kwargs: Any) -> History:
    """Construct a completed, strictly ordered test series."""
    day = date(2024, 1, 1)
    bars = tuple(Bar(day + timedelta(days=index), price, 100)
                 for index, price in enumerate(prices))
    metadata = {"symbol": "TEST", "currency": "USD", "exchange": "NYSE",
                "exchange_timezone": "America/New_York", "source_url": "https://example.com",
                "bars": bars, "split_dates": (), "split_coverage": "verified",
                "calendar_completeness": "verified", "snapshot_id": "test",
                "fetched_at": datetime(2026, 1, 1, tzinfo=UTC)}
    metadata.update(kwargs)
    return History(**metadata)


class TestPriceTransitions(unittest.TestCase):
    """Given completed bars, classify transitions without using future observations."""

    def test_insufficient_history(self) -> None:
        """Scenario: Short history cannot establish a market trend.

        Given: Synthetic TEST history with 20 completed sessions, each close 100 USD.
        When: scan() classifies the last session under default Policy.
        Then: stage equals "insufficient_history".
        Test Condition: 20 bars cannot initialize the required moving average.
        """
        self.assertEqual(scan(history_of([100.0] * 20)).stage, "insufficient_history")

    def test_strict_high_excludes_equal_and_event(self) -> None:
        """Scenario: Price ties are not new highs.

        Given: Synthetic closes 10,10,10,10,11 with 3-session high and event windows.
        When: high_events() compares each eligible close with preceding values.
        Then: The sole event is at index 4 with prior level 10.
        Test Condition: A new-high comparison is strict and excludes the event close.
        """
        events = high_events((10.0, 10.0, 10.0, 10.0, 11.0), 3, 3)
        self.assertEqual([(event.index, event.level) for event in events], [(4, 10.0)])

    def test_relative_volume_preceding_sessions_only(self) -> None:
        """Scenario: Relative volume requires known and comparable preceding observations.

        Given: Synthetic 22-bar TEST history, prior volume 100 and event volume 200.
        Given: Variants with unknown split coverage, split at bar 10, and missing volume.
        When: relative_volume() measures event index 21 over its preceding 20 sessions.
        Then: Verified complete ratio equals 2.0.
        Then: Unknown split coverage, in-window split and missing volume each return None.
        Test Condition: Event exclusion and three source-coverage safeguards are observable.
        """
        history = history_of([100.] * 22)
        bars = (*history.bars[:-1], replace(history.bars[-1], volume=200))
        self.assertEqual(relative_volume(bars, 21, 20, (), "verified"), 2.0)
        self.assertIsNone(relative_volume(bars, 21, 20, (), "unknown"))
        self.assertIsNone(relative_volume(bars, 21, 20, (bars[10].date,), "verified"))
        missing = (*bars[:10], replace(bars[10], volume=None), *bars[11:])
        self.assertIsNone(relative_volume(missing, 21, 20, (), "verified"))

    def test_breakout_holds_latest_level(self) -> None:
        """Scenario: A recent strict breakout must hold its resistance.

        Given: TEST closes 100 for 70 synthetic bars then 110; volume normally 100.
        Given: Variants with last volume 200 and an additional subsequent close of 99.
        When: scan() classifies each independently with default thresholds.
        Then: Initial stage is breakout_watch, resistance 100, event date last bar.
        Then: 200 event volume yields breakout_volume_confirmed.
        Then: Subsequent 99 close yields failed_breakout.
        Test Condition: Confirmed classification depends on continued price and volume evidence.
        """
        history = history_of([100.0] * 70 + [110.0])
        breakout = scan(history)
        self.assertEqual(breakout.stage, "breakout_watch")
        self.assertEqual(breakout.breakout_level, 100)
        self.assertEqual(breakout.breakout_date, history.bars[-1].date)
        session = replace(history.bars[-1], volume=200)
        confirmed = scan(replace(history, bars=(*history.bars[:-1], session)))
        self.assertEqual(confirmed.stage, "breakout_volume_confirmed")
        failed = scan(history_of([100.0] * 70 + [110.0, 99.0]))
        self.assertEqual(failed.stage, "failed_breakout")

    def test_crossover_after_recent_trough(self) -> None:
        """Scenario: Reversal uses its own qualifying recent drawdown, not an older unrelated fall.

        Given: Synthetic TEST closes 100x80, 70x14, 95x3.
        Given: Control closes 100x80, 70x40, 75x60, 76.
        When: scan() evaluates both histories.
        Then: First stage is early_reversal_watch, drawdown 0.30 and reversal date present.
        Then: Control is not early_reversal_watch and has no reversal date.
        Test Condition: A recent qualifying trough is required after the relevant prior peak.
        """
        prices = [100.0] * 80 + [70.0] * 14 + [95.0] * 3
        result = scan(history_of(prices))
        self.assertEqual(result.stage, "early_reversal_watch")
        self.assertAlmostEqual(result.drawdown, 0.3)
        self.assertIsNotNone(result.reversal_date)
        stale = scan(history_of([100.0] * 80 + [70.0] * 40 + [75.0] * 60 + [76.0]))
        self.assertNotEqual(stale.stage, "early_reversal_watch")
        self.assertIsNone(stale.reversal_date)

    def test_repeated_high_count_needs_full_observation(self) -> None:
        """Scenario: Long-window count requires every event observation to be initialized.

        Given: Synthetic strictly increasing closes of lengths 271 and 272.
        When: scan() evaluates both with 252 preceding sessions and 20 recent event sessions.
        Then: 271-bar result has unknown 252-session high count.
        Then: 272-bar result has count 20 and repeated_52_week_highs classification.
        Test Condition: The total warmup boundary is 252 + 20 completed sessions.
        """
        partial = scan(history_of([float(value) for value in range(1, 272)]))
        self.assertIsNone(partial.high_count_252)
        full = scan(history_of([float(value) for value in range(1, 273)]))
        self.assertEqual(full.high_count_252, 20)
        self.assertEqual(full.stage, "repeated_52_week_highs")

    def test_replay_prefix_only_and_failed_transition(self) -> None:
        """Scenario: Later price collapse cannot alter an earlier observed breakout.

        Given: Synthetic closes 100x70, then 110, 99, 80.
        When: replay() projects historical transitions; scan() evaluates only 71-bar prefix.
        Then: The first breakout_watch record equals the independent prefix scan.
        Then: A subsequent failed_breakout transition is present.
        Test Condition: Historical classifications use only the prefix through each event session.
        """
        source = history_of([100.0] * 70 + [110.0, 99.0, 80.0])
        transitions = replay(source)
        active = next(signal for signal in transitions if signal.stage == "breakout_watch")
        self.assertEqual(active, scan(replace(source, bars=source.bars[:71])))
        self.assertIn("failed_breakout", [signal.stage for signal in transitions])

    def test_policy_rejects_invalid_windows(self) -> None:
        """Scenario: A zero moving-average window is invalid.

        Given: Policy constructor argument ma_short=0.
        When: Policy() validates the injected threshold set.
        Then: Construction raises ValueError.
        Test Condition: Moving-average windows are positive session counts.
        """
        with self.assertRaises(ValueError):
            Policy(ma_short=0)


    def test_policy_rejects_threshold_boundaries(self) -> None:
        """Scenario: Invalid threshold or window ordering must fail before scanning.

        Given: Synthetic overrides for negative/boolean window and equal MA/high lengths,
               drawdown outside (0,1), volume <=0/NaN/infinity, or highs exceeding event age.
        When: Policy() validates each override independently.
        Then: Every override raises ValueError.
        Test Condition: Invalid domain/configuration constraints cannot become a scan policy.
        """
        cases = (
            {"ma_short": -1}, {"ma_short": True}, {"ma_short": 200},
            {"high_short": 126}, {"reversal_drawdown": 0}, {"reversal_drawdown": 1},
            {"volume_threshold": 0}, {"volume_threshold": float("inf")},
            {"volume_threshold": float("nan")}, {"repeated_highs": 21},
        )
        for overrides in cases:
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                Policy(**overrides)

    def test_policy_accepts_adjacent_valid_thresholds(self) -> None:
        """Scenario: Valid minimum/interior thresholds are not rejected.

        Given: Policy with MA windows 1,2; high windows 1,2,3; event/high count 1;
               positive volume 0.01 and drawdown just below 1.
        When: Policy() constructs the overrides.
        Then: The values 1,2,3 and 0.99 are retained.
        Test Condition: Strict order and positive interior numeric values pass.
        """
        selected = Policy(ma_short=1, ma_long=2, high_short=1, high_medium=2, high_long=3,
                          event_age=1, repeated_highs=1, reversal_drawdown=0.99,
                          volume_threshold=0.01, trough_age=1, volume_window=1)
        self.assertEqual((selected.high_short, selected.high_medium, selected.high_long), (1, 2, 3))
        self.assertEqual(selected.reversal_drawdown, 0.99)

    def test_drawdown_without_prior_segment_is_unknown(self) -> None:
        """Scenario: Two early observations cannot establish a prior trough segment.

        Given: A synthetic close sequence 100,95 and candidate crossover at index 1.
        When: preceding_drawdown() evaluates the candidate against default Policy.
        Then: The result is None.
        Test Condition: A prior peak and subsequent distinct trough are required.
        """
        self.assertIsNone(preceding_drawdown((100.0, 95.0), 1, Policy()))

    def test_relative_volume_rejects_zero_baseline(self) -> None:
        """Scenario: A zero historical volume denominator does not imply infinite volume.

        Given: Synthetic 21 sessions with prior twenty volumes all zero, event volume 100.
        When: relative_volume() evaluates index 20 with verified split coverage.
        Then: Ratio is None.
        Test Condition: Average baseline must be strictly positive.
        """
        source = history_of([100.0] * 21)
        sessions = tuple(replace(session, volume=0) for session in source.bars[:-1])
        self.assertIsNone(relative_volume((*sessions, source.bars[-1]), 20, 20, (), "verified"))

    def test_relative_volume_requires_full_window(self) -> None:
        """Scenario: Event before the required volume window cannot be confirmed.

        Given: Synthetic TEST history with 20 sessions and 20-session volume window.
        When: relative_volume() measures event index 19.
        Then: Ratio is None.
        Test Condition: Event must have a complete preceding baseline of 20 sessions.
        """
        self.assertIsNone(relative_volume(history_of([100.0] * 20).bars, 19, 20, (), "verified"))

    def test_volume_confirmation_at_threshold(self) -> None:
        """Scenario: Exactly 1.5x average event volume confirms a held breakout.

        Given: Synthetic 70 close=100 sessions then 110, with volumes 100 then 150.
        When: scan() uses the default 1.5x volume threshold.
        Then: stage is breakout_volume_confirmed and relative volume equals 1.5.
        Test Condition: Positive volume confirmation includes the threshold boundary.
        """
        source = history_of([100.0] * 70 + [110.0])
        event = replace(source.bars[-1], volume=150)
        result = scan(replace(source, bars=(*source.bars[:-1], event)))
        self.assertEqual(result.stage, "breakout_volume_confirmed")
        self.assertEqual(result.volume_ratio, 1.5)

    def test_source_uncertainty_preserved(self) -> None:
        """Scenario: Unknown coverage and suspicious dates remain visible in output.

        Given: Synthetic 70 close=100 sessions, coverage unknown; final gap >7 days.
        When: scan() classifies the resulting valid immutable history.
        Then: Stage no_signal; coverage fields unknown; suspicious gap count 1.
        Then: Reason names calendar, split and suspicious observed gap uncertainty.
        Test Condition: Unknown source coverage neither vanishes nor confirms a signal.
        """
        source = history_of([100.0] * 70, calendar_completeness="unknown",
                            split_coverage="unknown")
        delayed = replace(source.bars[-1], date=source.bars[-1].date + timedelta(days=10))
        result = scan(replace(source, bars=(*source.bars[:-1], delayed)))
        self.assertEqual(result.stage, "no_signal")
        self.assertEqual(
            (result.calendar_completeness, result.split_coverage), ("unknown", "unknown")
        )
        self.assertEqual(result.suspicious_gap_count, 1)
        for reason in ("calendar completeness unknown", "split coverage unknown", "session gaps"):
            self.assertIn(reason, result.reason)

    def test_mid_warmup_no_signal_remains_insufficient(self) -> None:
        """Scenario: Short MA availability alone cannot establish a completed breakout window.

        Given: Synthetic 50 close=100 sessions; short rolling high requires 63 prior sessions.
        When: scan() classifies the last session.
        Then: Stage is insufficient_history and reason names the short breakout window.
        Test Condition: Missing high window is not treated as a fully evaluated no-signal case.
        """
        result = scan(history_of([100.0] * 50))
        self.assertEqual(result.stage, "insufficient_history")
        self.assertIn("short breakout window", result.reason)


    def test_replay_emits_only_stage_changes(self) -> None:
        """Scenario: Consecutive identical stage classifications emit a single transition.

        Given: Synthetic completed 70 constant closes then 110 twice and 99 twice.
        When: replay() traverses each prefix.
        Then: Breakout watch and failed breakout each appear exactly once.
        Then: Adjacent transitions have distinct stage labels.
        Test Condition: Repeated daily classifications are not duplicate historical events.
        """
        results = replay(history_of([100.0] * 70 + [110.0, 110.0, 99.0, 99.0]))
        stages = tuple(result.stage for result in results)
        self.assertEqual(stages.count("breakout_watch"), 1)
        self.assertEqual(stages.count("failed_breakout"), 1)
        self.assertTrue(all(left != right for left, right in pairwise(stages)))


if __name__ == "__main__":
    unittest.main()
