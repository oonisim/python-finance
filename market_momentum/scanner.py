"""Classify observed momentum stages from immutable provider-neutral market histories.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| dataclasses, datetime (stdlib) | yes | Immutable evidence and date |
| market_data.interface.history | yes | Validated completed observations |
| market_momentum.indicators/policy | yes | Pure mathematics and thresholds |

Call Flow
---------
scan(history, policy)
    -> _collect() -> rolling evidence, _recent_reversal()
    -> _classify() -> stage and reason
    -> Signal -> workflow/replay

Pipeline/helper map
-------------------
_recent_reversal accepts a crossover only with its own qualifying recent drawdown.
_collect evaluates recent rolling highs, prior resistance, trend and relative volume.
_classify determines precedence and active/failed status, then scan attaches dates,
source and coverage metadata to the immutable result.

Core mechanism
--------------
Given a completed ordered history and fixed policy, short and long trends,
breakouts, drawdown reversals and repeated highs may produce distinct watch or
confirmed stages, failed breakout, no signal or insufficient history. These are
price observations, not forecasts or trading decisions. Unknown calendar/split
evidence stays unknown. The scanner owns stage policy; dependencies are pure
indicator and interface contracts, never SDKs, concrete providers, CLI, telemetry,
financial screening or output writers. Concrete adapters must not import the scanner.
"""

from dataclasses import dataclass
from datetime import date

from market_data.interface.history import History
from market_momentum.indicators import (
    HighEvent,
    crossover,
    high_events,
    moving_average,
    preceding_drawdown,
    prior_high,
    relative_volume,
)
from market_momentum.policy import DEFAULT_POLICY, Policy


@dataclass(frozen=True)
class Signal:  # pylint: disable=too-many-instance-attributes  # immutable schema
    """Evidence-bearing, immutable signal result in native currency."""

    symbol: str
    currency: str
    session_date: date | None
    source_url: str
    stage: str
    reason: str
    ma50: float | None = None
    ma200: float | None = None
    drawdown: float | None = None
    prior_high_63: float | None = None
    prior_high_126: float | None = None
    prior_high_252: float | None = None
    reversal_date: date | None = None
    breakout_date: date | None = None
    breakout_level: float | None = None
    volume_ratio: float | None = None
    high_count_63: int | None = None
    high_count_126: int | None = None
    high_count_252: int | None = None
    calendar_completeness: str = "unknown"
    snapshot_id: str = ""
    split_coverage: str = "unknown"
    suspicious_gap_count: int = 0


@dataclass(frozen=True)
class _Reversal:
    """A qualifying recent crossover and associated prior drawdown."""

    index: int
    drawdown: float


@dataclass(frozen=True)
class _Evidence:  # pylint: disable=too-many-instance-attributes  # immutable schema
    """Computed price evidence independent of precedence/classification."""

    short_ma: float | None
    long_ma: float | None
    rising: bool
    reversal: _Reversal | None
    breakout: HighEvent | None
    relative_volume: float | None
    counts: tuple[int | None, int | None, int | None]
    levels: tuple[float | None, float | None, float | None]


def _recent_reversal(prices: tuple[float, ...], policy: Policy) -> _Reversal | None:
    """Find the latest actual crossover associated with a recent qualifying decline.

    Args:
        prices: Ordered comparable adjusted closes.
        policy: Reversal window, moving average and minimum drawdown.

    Returns:
        Qualifying indexed crossover/drawdown, or None if not observed.

    Usage::
        _recent_reversal((100.0,) * 80 + (70.0,) * 14 + (95.0,) * 3, Policy())
    """
    for index in range(len(prices) - 1, max(0, len(prices) - policy.event_age) - 1, -1):
        if crossover(prices, index, policy.ma_short):
            drawdown = preceding_drawdown(prices, index, policy)
            if drawdown is not None and drawdown >= policy.reversal_drawdown:
                return _Reversal(index, drawdown)
    return None


def _collect(history: History, policy: Policy) -> _Evidence:
    """Build underlying numeric evidence without deciding classification precedence.

    Args:
        history: Already validated immutable completed sessions.
        policy: Thresholds and window counts defining the observation.

    Returns:
        Immutable evidence with moving averages, highs, volume and reversal.

    Usage::
        _collect(history, Policy())
    """
    prices = tuple(session.adjusted_close for session in history.bars)
    last = len(prices) - 1
    short_ma = moving_average(prices, last, policy.ma_short)
    long_ma = moving_average(prices, last, policy.ma_long)
    previous = moving_average(prices, last - 1, policy.ma_short)
    rising = previous is not None and short_ma is not None and short_ma > previous
    windows = (policy.high_short, policy.high_medium, policy.high_long)
    events = tuple(high_events(prices, window, policy.event_age) for window in windows)
    # Full window required for comparable counts. A shorter history may still
    # establish a breakout event using its available preceding observations.
    counts = tuple(len(found) if len(prices) >= window + policy.event_age else None
                   for window, found in zip(windows, events, strict=True))
    breakout = max(events[0] + events[1], key=lambda event: (event.index, event.level),
                   default=None)
    volume = (relative_volume(history.bars, breakout.index, policy.volume_window,
                              history.split_dates, history.split_coverage)
              if breakout is not None else None)
    levels = tuple(prior_high(prices, last, window) for window in windows)
    return _Evidence(short_ma, long_ma, rising, _recent_reversal(prices, policy),
                     breakout, volume, (counts[0], counts[1], counts[2]),
                     (levels[0], levels[1], levels[2]))


def _classify(close: float, evidence: _Evidence, policy: Policy) -> tuple[str, str]:
    """Resolve mutually distinct price stages without making investment decisions.

    Args:
        close: Latest completed adjusted closing price.
        evidence: Immutable computed rolling/trend/crossover evidence.
        policy: Classification thresholds.

    Returns:
        Stage label and concise explanatory reason.

    Usage::
        _classify(history.bars[-1].adjusted_close, _collect(history, Policy()), Policy())
    """
    if evidence.short_ma is None:
        return "insufficient_history", "50-session average unavailable"
    above_short = close > evidence.short_ma
    if (evidence.breakout is not None and
            (close <= evidence.breakout.level or not above_short)):
        return "failed_breakout", "latest breakout resistance or short trend not held"
    repeated = evidence.counts[2] is not None and evidence.counts[2] >= policy.repeated_highs
    above_long = evidence.long_ma is not None and evidence.short_ma > evidence.long_ma
    if repeated and evidence.rising and above_long and above_short:
        return "repeated_52_week_highs", "strict recent long-window highs with rising trend"
    if evidence.breakout is not None and evidence.rising:
        volume_confirmed = (
            evidence.relative_volume is not None
            and evidence.relative_volume >= policy.volume_threshold
        )
        return (
            ("breakout_volume_confirmed", "held breakout with verified relative volume")
            if volume_confirmed else
            ("breakout_watch", "held breakout; volume unavailable or below threshold")
        )
    if evidence.reversal is not None and above_short:
        return "early_reversal_watch", "recent post-drawdown crossover remains above short trend"
    return (
        ("insufficient_history", "short breakout window unavailable")
        if evidence.levels[0] is None else
        ("no_signal", "no qualifying active price transition")
    )


def scan(history: History, policy: Policy = DEFAULT_POLICY) -> Signal:
    """Classify the last completed session using only the supplied history.

    A qualifying stage indicates observed price behavior; source uncertainty remains
    explicit and financial or investment eligibility is evaluated separately.

    Args:
        history: Validated provider-neutral history; no incomplete/live sessions.
        policy: Injected immutable classification thresholds (default Policy).

    Returns:
        Signal with stage, dates, native-currency levels, coverage and provenance.

    Usage::
        scan(history, Policy())
    """
    if not history.bars:
        return Signal(history.symbol, history.currency, None, history.source_url,
                      "insufficient_history", "no session observations",
                      calendar_completeness=history.calendar_completeness,
                      snapshot_id=history.snapshot_id)
    evidence = _collect(history, policy)
    session = history.bars[-1]
    stage, reason = _classify(session.adjusted_close, evidence, policy)
    if history.calendar_completeness == "unknown":
        reason += "; exchange calendar completeness unknown"
    if history.session_gaps:
        reason += "; suspicious observed session gaps"
    if history.split_coverage == "unknown":
        reason += "; split coverage unknown"
    return Signal(
        history.symbol, history.currency, session.date, history.source_url, stage, reason,
        evidence.short_ma, evidence.long_ma,
        evidence.reversal.drawdown if evidence.reversal else None,
        *evidence.levels,
        reversal_date=history.bars[evidence.reversal.index].date if evidence.reversal else None,
        breakout_date=history.bars[evidence.breakout.index].date if evidence.breakout else None,
        breakout_level=evidence.breakout.level if evidence.breakout else None,
        volume_ratio=evidence.relative_volume,
        high_count_63=evidence.counts[0], high_count_126=evidence.counts[1],
        high_count_252=evidence.counts[2],
        calendar_completeness=history.calendar_completeness, snapshot_id=history.snapshot_id,
        split_coverage=history.split_coverage, suspicious_gap_count=len(history.session_gaps),
    )
