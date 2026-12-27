"""Pure market trend classification: prolonged decline vs reversal watch."""

from dataclasses import dataclass

TREND_METRICS = (
    "return_12m_pct",
    "return_6m_pct",
    "return_3m_pct",
    "return_1m_pct",
    "price_vs_sma50_pct",
    "price_vs_sma200_pct",
    "sma50_change_20d_pct",
)


@dataclass(frozen=True)
class TrendPolicy:
    """Explicit thresholds for decline and possible reversal."""

    decline_pct: float = 0.0
    recovery_pct: float = 5.0


def classify_trend(metrics: dict, policy: TrendPolicy = TrendPolicy()) -> str:
    """Use adjusted-price history; a reversal is a watchlist, never financial approval."""
    keys = TREND_METRICS
    if any(metrics.get(k) is None for k in keys):
        return "unknown"
    year, half, quarter, month, sma50, sma200, slope = (metrics[k] for k in keys)
    prolonged = year < policy.decline_pct and half < policy.decline_pct
    recovery = month >= policy.recovery_pct and quarter > 0 and sma50 > 0 and slope > 0
    if prolonged and recovery:
        return "reversal_confirming" if sma200 > 0 else "reversal_watch"
    if prolonged and sma50 < 0 and sma200 < 0:
        return "persistent_downtrend_exclude"
    return "mixed_or_uptrend"
