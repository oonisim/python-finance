"""Define validated, immutable momentum thresholds without selecting market signals.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| dataclasses (stdlib) | yes | Immutable policy value object |

Call Flow
---------
Policy(...) -> __post_init__() -> validated instance -> scanner/indicators

Core mechanism
--------------
Windows count completed trading sessions: moving averages and rolling highs must
increase in length; event count must fit the recent event window. Thresholds for
drawdown and volume must be meaningful and finite. Invalid values raise ValueError.
This module owns configuration integrity, not price classification. It imports only
stdlib; scanners consume the policy, while providers and infrastructure know
nothing about it. It neither reads market data nor assembles providers.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Policy:  # pylint: disable=too-many-instance-attributes  # immutable schema
    """Thresholds measured in completed trading sessions."""

    ma_short: int = 50
    ma_long: int = 200
    high_short: int = 63
    high_medium: int = 126
    high_long: int = 252
    event_age: int = 20
    reversal_drawdown: float = 0.20
    volume_window: int = 20
    volume_threshold: float = 1.5
    repeated_highs: int = 3
    trough_age: int = 20

    def __post_init__(self) -> None:
        """Validate that injected thresholds can define meaningful completed-session windows.

        Args:
            self: Proposed immutable policy as supplied by caller.

        Returns:
            None; the dataclass remains unchanged.

        Raises:
            ValueError: A window or threshold is invalid or inconsistent.

        Usage::
            Policy(ma_short=50, ma_long=200)
        """
        windows = (self.ma_short, self.ma_long, self.high_short,
                   self.high_medium, self.high_long, self.event_age,
                   self.volume_window, self.repeated_highs, self.trough_age)
        if any(not isinstance(window, int) or isinstance(window, bool) or window < 1
               for window in windows):
            raise ValueError("Policy windows must be positive integers")
        if not self.ma_short < self.ma_long:
            raise ValueError("Moving average windows must be increasing")
        if not self.high_short < self.high_medium < self.high_long:
            raise ValueError("High windows must be increasing")
        if not 0 < self.reversal_drawdown < 1:
            raise ValueError("Drawdown threshold must be between zero and one")
        if not 0 < self.volume_threshold < float("inf"):
            raise ValueError("Volume threshold must be positive and finite")
        if self.repeated_highs > self.event_age:
            raise ValueError("Repeated highs must fit the event observation window")


DEFAULT_POLICY: Policy = Policy()
