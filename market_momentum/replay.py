"""Reconstruct retrospective momentum state transitions from chronologically bounded prefixes.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| dataclasses (stdlib) | yes | Replace immutable history with a prefix |
| market_data.interface.history | yes | Source history and session dates |
| market_momentum.policy/scanner | yes | Same policy and classification as current scan |

Call Flow
---------
replay(history, policy)
    -> for each session: replace(history, prefix, known splits)
        -> scan(prefix, policy) -> Signal
    -> retain stage transitions only

Core mechanism
--------------
Each historical classification uses only bars and splits through that session.
Retrospectively downloaded adjustment factors may remain later-restated; this is
not an as-published dataset or predictive backtest. Replay owns prefix traversal
and stage-transition projection, not indicator mathematics, provider acquisition,
reporting or investment decisions. It imports contracts/scanner only; those
upstream modules and concrete adapters do not import replay.
"""

from dataclasses import replace

from market_data.interface.history import History
from market_momentum.policy import DEFAULT_POLICY, Policy
from market_momentum.scanner import Signal, scan


def replay(history: History, policy: Policy = DEFAULT_POLICY) -> tuple[Signal, ...]:
    """Emit historical stage transitions without consulting future bars.

    Args:
        history: Completed dated price history; retrospective vendor adjustments possible.
        policy: The same immutable threshold configuration used for current scans.

    Returns:
        Chronological tuple of Signal records whenever the stage changes.

    Usage::
        replay(history, Policy())
    """
    transitions = []
    previous = None
    for count in range(1, len(history.bars) + 1):
        cutoff = history.bars[count - 1].date
        prefix = replace(
            history, bars=history.bars[:count],
            split_dates=tuple(value for value in history.split_dates if value <= cutoff),
        )
        result = scan(prefix, policy)
        if result.stage != previous:
            transitions.append(result)
            previous = result.stage
    return tuple(transitions)
