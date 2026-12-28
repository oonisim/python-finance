"""Calculate pure rolling price and volume evidence over completed market sessions.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| statistics, dataclasses, datetime, collections.abc (stdlib) | yes | Math/types |
| market_data.interface.history | yes | Immutable session contract |
| market_momentum.policy | yes | Indicator window definitions |

Call Flow
---------
scanner._collect()
    -> moving_average(), prior_high(), high_events(), relative_volume()
    -> crossover() + preceding_drawdown() -> potential reversal evidence

Pipeline/helper map
-------------------
moving_average includes the event bar; prior_high deliberately excludes it.
high_events applies that strict comparison to recent candidate sessions.
crossover compares actual consecutive daily averages and closes; preceding_drawdown
looks backwards from the crossover to a recent trough and its own prior peak.
relative_volume verifies split coverage and preceding volumes before calculating a ratio.

Core mechanism
--------------
The inputs are ordered native-currency adjusted closing prices and verified or
explicitly unknown split/volume information. Outputs are numeric evidence or None
when an observation is unknowable; strict highs never count price ties. This module
owns calculation only and imports stable history/policy contracts, never provider
implementations, network SDKs, scanning orchestration, or reporting. Adapters must
not import these application calculations; classification belongs to scanner.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from statistics import fmean

from market_data.interface.history import Bar
from market_momentum.policy import Policy


@dataclass(frozen=True)
class HighEvent:
    """Strict new closing high and the preceding resistance level."""

    index: int
    level: float


def moving_average(prices: Sequence[float], end: int, window: int) -> float | None:
    """Average a completed-session window, including the selected close.

    Args:
        prices: Ordered adjusted closes, in a comparable native currency.
        end: Inclusive index of the selected session.
        window: Positive number of contiguous observed sessions.

    Returns:
        Arithmetic mean or None before the required warmup.

    Usage::
        moving_average((10.0, 12.0, 14.0), 2, 2)
    """
    if end < window - 1:
        return None
    return fmean(prices[end - window + 1:end + 1])


def prior_high(prices: Sequence[float], end: int, window: int) -> float | None:
    """Find closing resistance preceding, not including, the selected session.

    Args:
        prices: Ordered adjusted closes.
        end: Current decision session index.
        window: Number of preceding sessions needed to establish resistance.

    Returns:
        Highest preceding close or None before warmup.

    Usage::
        prior_high((10.0, 12.0, 14.0), 2, 2)
    """
    return max(prices[end - window:end]) if end >= window else None


def high_events(prices: Sequence[float], window: int, age: int) -> tuple[HighEvent, ...]:
    """Collect strict rolling-high events rather than counting unchanged price ties.

    Args:
        prices: Chronologically ordered adjusted closes.
        window: Required preceding resistance window.
        age: Number of most recent sessions eligible for events.

    Returns:
        Ordered HighEvent records for eligible strict new closing highs.

    Usage::
        high_events((10.0, 10.0, 12.0), 2, 1)
    """
    events = []
    for index in range(max(window, len(prices) - age), len(prices)):
        level = prior_high(prices, index, window)
        if level is not None and prices[index] > level:
            events.append(HighEvent(index, level))
    return tuple(events)


def crossover(prices: Sequence[float], end: int, window: int) -> bool:
    """Detect the session when price genuinely crosses from below to above trend.

    Args:
        prices: Ordered adjusted close observations.
        end: Candidate crossover session index.
        window: Moving-average session count.

    Returns:
        True only if both averages exist and the previous close was at/below trend.

    Usage::
        crossover((10.0, 9.0, 11.0), 2, 2)
    """
    previous = moving_average(prices, end - 1, window)
    current = moving_average(prices, end, window)
    return (previous is not None and current is not None
            and prices[end - 1] <= previous and prices[end] > current)


def preceding_drawdown(
    prices: Sequence[float], end: int, policy: Policy
) -> float | None:
    """Measure the relevant recent trough's drawdown before a candidate crossover.

    An earlier lower or equal close closes the historical drawdown segment so
    the candidate cannot borrow a peak from a different prior decline.

    Args:
        prices: Ordered positive adjusted closes.
        end: Index of the candidate crossover session, not part of the trough.
        policy: Injected long lookback and recent trough window.

    Returns:
        Fractional peak-to-recent-trough decline, or None without a prior segment.

    Usage::
        preceding_drawdown((100.0, 70.0, 95.0), 2, Policy())
    """
    start = max(0, end - policy.high_long)
    recent = max(start + 1, end - policy.trough_age)
    if recent >= end:
        return None
    # Select the first recent trough. An earlier equal/lower low closes its
    # drawdown segment; never borrow the peak from a different old decline.
    trough = min(range(recent, end), key=prices.__getitem__)
    trough_price = prices[trough]
    peak = trough_price
    for index in range(trough - 1, start - 1, -1):
        if prices[index] <= trough_price:
            break
        peak = max(peak, prices[index])
    return (peak - trough_price) / peak


def relative_volume(
    bars: Sequence[Bar], event: int, window: int,
    split_dates: Sequence[date], split_coverage: str
) -> float | None:
    """Measure event-volume amplification without inventing comparable split evidence.

    Args:
        bars: Ordered immutable completed sessions with optional raw volume.
        event: Index of the event under examination.
        window: Number of preceding sessions to form the baseline.
        split_dates: Known corporate split effective dates.
        split_coverage: Verified or unknown completeness of the split observations.

    Returns:
        Event volume divided by average preceding volume, or None when unverified.

    Usage::
        relative_volume(bars, 21, 20, (), "verified")
    """
    if event < window or split_coverage != "verified":
        return None
    observations = bars[event - window:event + 1]
    if any(observations[0].date <= value <= observations[-1].date for value in split_dates):
        return None
    volumes = [session.volume for session in observations]
    if any(volume is None for volume in volumes):
        return None
    known = [volume for volume in volumes if volume is not None]
    average = fmean(known[:-1])
    return known[-1] / average if average > 0 else None
