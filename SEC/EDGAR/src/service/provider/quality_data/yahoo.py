"""Optional public Yahoo chart observations (unofficial API; may be unavailable)."""

import datetime as dt
import json
import logging
import math
import time
import urllib.parse
import urllib.request
from pathlib import Path

LOGGER = logging.getLogger(__name__)


# pylint: disable-next=too-many-locals  # retain raw market observation and provenance
def observations(payload: dict, ticker: str, as_of: dt.date) -> list[dict]:
    """Compute dated quote and TTM cash-dividend yield if full coverage is available."""
    chart = payload["chart"]["result"][0]
    meta = chart["meta"]
    if meta["currency"] != "USD" or meta["symbol"].upper() != ticker.upper():
        raise ValueError("unexpected security or currency")
    times = chart["timestamp"]
    closes = chart["indicators"]["quote"][0]["close"]
    pairs = [
        (dt.datetime.fromtimestamp(t, dt.UTC).date(), float(p))
        for t, p in zip(times, closes, strict=True)
        if p is not None and p > 0
    ]
    eligible = [(day, p) for day, p in pairs if day <= as_of and math.isfinite(p)]
    if not eligible:
        raise ValueError("no as-of prices")
    day, price = max(eligible)
    if (as_of - day).days > 7:
        raise ValueError("last quote is stale")
    root = {
        "ticker": ticker,
        "date": str(day),
        "source_url": f"https://finance.yahoo.com/quote/{ticker}/history/",
    }
    result = [{**root, "metric": "price_usd", "value": price}]
    result.extend(trend_observations(chart, root, day))
    events = chart.get("events", {})
    if events.get("splits") or (day - min(d for d, _ in eligible)).days < 350:
        return result  # A split or incomplete history prevents comparable yield.
    dividends = events.get("dividends", {}).values()
    amounts = [
        float(event["amount"])
        for event in dividends
        if 0 <= (day - dt.datetime.fromtimestamp(event["date"], dt.UTC).date()).days < 365
    ]
    if all(math.isfinite(amount) and amount >= 0 for amount in amounts):
        result.append({**root, "metric": "dividend_yield_pct", "value": 100 * sum(amounts) / price})
    return result


def fetch(ticker: str, as_of: dt.date, cache: Path) -> list[dict]:
    """Read cached raw API response or acquire a new one; no login, cookies or bypass."""
    symbol = urllib.parse.quote(ticker, safe="")
    cache.mkdir(parents=True, exist_ok=True)
    path = cache / f"{symbol}-{as_of}.json"
    if path.exists():
        return observations(json.loads(path.read_text()), ticker, as_of)
    start = dt.datetime.combine(as_of - dt.timedelta(days=372), dt.time(), dt.UTC)
    end = dt.datetime.combine(as_of + dt.timedelta(days=1), dt.time(), dt.UTC)
    query = urllib.parse.urlencode(
        {
            "period1": int(start.timestamp()),
            "period2": int(end.timestamp()),
            "interval": "1d",
            "events": "div,splits",
        }
    )
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}?{query}"
    request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    time.sleep(1)
    try:
        with urllib.request.urlopen(request, timeout=25) as response:
            payload = json.load(response)
        result = observations(payload, ticker, as_of)
        path.write_text(json.dumps(payload), encoding="utf-8")
        LOGGER.info("Yahoo chart completed ticker=%s", ticker)
        return result
    except (OSError, ValueError, KeyError, TypeError, IndexError) as exc:
        LOGGER.warning("Yahoo chart unavailable ticker=%s error=%s", ticker, type(exc).__name__)
        return []


def trend_observations(chart: dict, root: dict, day: dt.date) -> list[dict]:
    """Calculate only dated adjusted-return and moving-average metrics.

    Adjusted closes account for splits and cash distributions as supplied by Yahoo.
    A sufficiently long, nearly complete calendar interval is required.
    """
    indicators = chart["indicators"].get("adjclose", [])
    if not indicators:
        return []
    points = [
        (dt.datetime.fromtimestamp(t, dt.UTC).date(), float(p))
        for t, p in zip(chart["timestamp"], indicators[0]["adjclose"], strict=True)
        if p is not None and p > 0 and math.isfinite(p)
    ]
    points = [(d, p) for d, p in points if d <= day]
    if len(points) < 210 or points[-1][0] != day or (day - points[0][0]).days < 350:
        return []
    current = points[-1][1]
    values = [p for _, p in points]

    def historical(days: int) -> float | None:
        target = day - dt.timedelta(days=days)
        preceding = [(d, p) for d, p in points if d <= target]
        if not preceding or (target - preceding[-1][0]).days > 7:
            return None
        return preceding[-1][1]

    metrics = {}
    for name, days in (("12m", 365), ("6m", 182), ("3m", 91), ("1m", 30)):
        prior = historical(days)
        if prior:
            metrics[f"return_{name}_pct"] = 100 * (current / prior - 1)
    sma50 = sum(values[-50:]) / 50
    sma200 = sum(values[-200:]) / 200
    prior_sma50 = sum(values[-70:-20]) / 50
    metrics.update(
        {
            "price_vs_sma50_pct": 100 * (current / sma50 - 1),
            "price_vs_sma200_pct": 100 * (current / sma200 - 1),
            "sma50_change_20d_pct": 100 * (sma50 / prior_sma50 - 1),
        }
    )
    return [{**root, "metric": key, "value": value} for key, value in metrics.items()]
