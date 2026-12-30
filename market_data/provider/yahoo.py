"""Adapt Yahoo's unofficial chart endpoint to the portable daily history contract.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| Python standard library (urllib, json, datetime, zoneinfo, hashlib, logging) | yes | source |
| market_data.interface.history | yes | stable portable data contract |
| market_data.lib.observation | yes | structured boundary evidence |
| market_data.lib.snapshot | yes | atomic raw snapshot persistence |

Call Flow
---------
YahooHistoryProvider.fetch()
    ├── validate_request() and _url()
    ├── _snapshot()
    │   ├── verified cache pointer -> exact bytes and retrieval timestamp
    │   └── _download() -> raw SHA-256 -> atomic persist + evidence
    └── _parse() -> _chart() -> _bars() -> completed_session_date() / Bar -> History

Pipeline / Helper Map
---------------------
_timestamp and _url pad UTC query boundaries for exchange-local date filtering.
_sha fingerprints original bytes. _read_cache verifies pointer against immutable evidence;
_preserve_snapshot gives
new raw evidence an append-only digest before publishing its request pointer.
_utc_epoch and _regular_close normalize source
timestamps. _chart rejects ambiguous result payloads. _indicator_arrays checks parallel array
lengths; _bars filters the synchronized
indicator arrays and cuts off incomplete sessions before validating observations.

Core Mechanism
--------------
The final freshness gate rejects an uncertain stale latest session beyond seven days.
Only a matching security, complete local sessions and unchanged source records
may become History. Retrieved bytes and time are retained; cached evidence must
hash-match. Yahoo does not attest completeness of split/calendar coverage; both
remain unknown. Source failure is explicit and not a negative market signal.

Boundary Ownership
------------------
This concrete provider owns transport, raw evidence preservation and Yahoo field
mapping. It imports stdlib, the upstream contract and atomic-write infrastructure
only. Application workflows import the contract, not this provider; composition
roots inject it. It never classifies signals, selects investments, or imports
application code or unrelated provider implementations. No raw payload or URL
query is emitted to operational logs.
"""
import hashlib
import json
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, date, datetime, time, timedelta
from logging import Logger, LoggerAdapter
from pathlib import Path
from typing import Any, TypeAlias
from urllib.error import URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from market_data.interface.history import (
    Bar,
    History,
    HistoryError,
    HistoryInvalid,
    HistoryUnavailable,
    completed_session_date,
    ensure_fresh,
    parse_instant,
    require_aware,
    validate_request,
)
from market_data.lib.observation import observe_snapshot
from market_data.lib.snapshot import atomic_write

Transport: TypeAlias = Callable[[str, float], bytes]
Clock: TypeAlias = Callable[[], datetime]


def _download(url: str, timeout: float) -> bytes:
    """Request the unofficial chart endpoint without recording its payload in logs.

    Args:
        url: Chart endpoint with encoded date interval and security identifier.
        timeout: Positive socket timeout in seconds.

    Returns:
        Original response bytes.

    Raises:
        OSError: Network request cannot complete.

    Usage::

        payload = _download(source_url, 20.0)
    """
    request = Request(url, headers={"User-Agent": "Mozilla/5.0 market-history research"})
    with urlopen(request, timeout=timeout) as response:
        return response.read()


def _utc_now() -> datetime:
    """Return the UTC instant used by the live source clock.

    Returns:
        Current timezone-aware UTC datetime.

    Usage::

        instant = _utc_now()
    """
    return datetime.now(UTC)


def _timestamp(day: date) -> int:
    """Convert a date boundary into the chart query's Unix seconds.

    Args:
        day: UTC calendar date marking a padded request boundary.

    Returns:
        Integer Unix seconds.

    Usage::

        seconds = _timestamp(date(2024, 1, 2))
    """
    return int(datetime.combine(day, time.min, UTC).timestamp())


def _url(symbol: str, start: date, end: date) -> str:
    """Build a bounded daily chart query, including corporate-action evidence.

    Padding around UTC midnight permits exchange-local date filtering later.

    Args:
        symbol: Exact chart security identifier.
        start: Inclusive first exchange-local date.
        end: Inclusive last exchange-local date.

    Returns:
        Encoded HTTPS chart URL.

    Usage::

        source = _url("BE", date(2024, 1, 2), date(2024, 1, 3))
    """
    params = urlencode({
        "period1": _timestamp(start - timedelta(days=1)),
        "period2": _timestamp(end + timedelta(days=2)),
        "interval": "1d",
        "events": "div,split",
        "includeAdjustedClose": "true",
    })
    return f"https://query1.finance.yahoo.com/v8/finance/chart/{quote(symbol, safe='')}?{params}"


def _sha(payload: bytes) -> str:
    """Identify unmodified snapshot bytes for reproducibility.

    Args:
        payload: Raw source or metadata bytes.

    Returns:
        Lowercase SHA-256 hexadecimal digest.

    Usage::

        digest = _sha(b"{}")
    """
    return hashlib.sha256(payload).hexdigest()


def _utc_epoch(value: int | float) -> datetime:
    """Validate and convert chart epoch seconds into a UTC instant.

    Args:
        value: Numeric Unix second value, not a boolean.

    Returns:
        Timezone-aware datetime.

    Raises:
        HistoryInvalid: Source timestamp invalid or outside datetime range.

    Usage::

        instant = _utc_epoch(1704240000)
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise HistoryInvalid("invalid source timestamp")
    try:
        return datetime.fromtimestamp(value, UTC)
    except (ValueError, OverflowError, OSError) as error:
        raise HistoryInvalid("invalid source timestamp") from error


class YahooHistoryProvider:  # pylint: disable=too-few-public-methods  # One-operation port
    """Fetch daily snapshots, retaining original bytes and their SHA-256 locally."""

    def __init__(  # pylint: disable=too-many-arguments  # Explicit dependency injection
        self, cache_dir: Path, *, timeout: float = 20.0,
        transport: Transport | None = None, clock: Clock = _utc_now,
        cache_only: bool = False, refresh: bool = False,
        logger: Logger | LoggerAdapter | None = None,
    ) -> None:
        """Configure source retrieval, snapshot access and injected dependencies.

        Args:
            cache_dir: Local source snapshot directory outside committed code.
            timeout: Positive network timeout in seconds.
            transport: Optional injected byte retrieval callable.
            clock: Injected retrieval clock, returning an aware datetime.
            cache_only: Fail if a matching source snapshot is absent; no network.
            refresh: Bypass existing pointer and retain newly retrieved evidence.
            logger: Optional caller-provided run-scoped logging sink.

        Returns:
            None.

        Raises:
            HistoryInvalid: Nonpositive timeout or contradictory cache flags.

        Usage::

            provider = YahooHistoryProvider(Path("/tmp/market-cache"), cache_only=True)
        """
        if timeout <= 0 or (cache_only and refresh):
            raise HistoryInvalid("invalid Yahoo provider configuration")
        self.cache_dir = Path(cache_dir)
        self.timeout = timeout
        self.transport = transport or _download
        self.clock = clock
        self.cache_only = cache_only
        self.refresh = refresh
        self.logger = logger

    def _read_snapshot(self, source: str) -> tuple[bytes, datetime, str]:
        """Resolve cached snapshot or preserve new raw evidence before parsing.

        Args:
            source: Exact encoded chart query (never emitted to logs).

        Returns:
            Original bytes, retrieval instant, raw SHA-256 identifier.

        Raises:
            HistoryError: Missing, invalid or unavailable source evidence.

        Usage::

            payload, fetched_at, digest = provider._snapshot(source_url)
        """
        pointer = self.cache_dir / f"{_sha(source.encode())}.meta.json"
        if pointer.is_file() and not self.refresh:
            return self._read_cache(pointer, source)
        if self.cache_only:
            raise HistoryUnavailable("requested raw snapshot is not cached")
        try:
            payload = self.transport(source, self.timeout)
        except (URLError, TimeoutError, OSError) as error:
            raise HistoryUnavailable("Yahoo chart source unavailable") from error
        return self._preserve_snapshot(payload, source, pointer)

    def _read_cache(self, pointer: Path, source: str) -> tuple[bytes, datetime, str]:
        """Recover prior source bytes after verifying raw and metadata fingerprints.

        The original retrieval timestamp is part of point-in-time evidence. A
        mutable pointer must still match the archived retrieval record.

        Args:
            pointer: Request-keyed metadata path.
            source: Exact source URL expected in metadata.

        Returns:
            Original bytes, retrieval instant and raw SHA-256.

        Raises:
            HistoryInvalid: Cache pointer, raw payload or metadata invalid.

        Usage::

            payload, fetched_at, digest = provider._read_cache(pointer, source)
        """
        try:
            pointer_bytes = pointer.read_bytes()
            evidence = self.cache_dir / f"{_sha(pointer_bytes)}.evidence.json"
            if evidence.read_bytes() != pointer_bytes:
                raise HistoryInvalid("cached retrieval metadata provenance mismatch")
            metadata = json.loads(pointer_bytes)
            digest = metadata["snapshot_id"]
            if len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest):
                raise HistoryInvalid("invalid cached snapshot digest")
            payload = (self.cache_dir / f"{digest}.raw.json").read_bytes()
            if _sha(payload) != digest or metadata["source_url"] != source:
                raise HistoryInvalid("cached snapshot provenance mismatch")
            return payload, parse_instant(metadata["fetched_at"]), digest
        except (OSError, KeyError, TypeError, ValueError) as error:
            raise HistoryInvalid("cannot read cached snapshot evidence") from error


    def _preserve_snapshot(
        self, payload: bytes, source: str, pointer: Path
    ) -> tuple[bytes, datetime, str]:
        """Persist new raw evidence before returning source bytes to normalization.

        Args:
            payload: Exact transport response bytes.
            source: Original chart query for local provenance.
            pointer: Request-keyed metadata path.

        Returns:
            Original bytes, retrieval instant and raw SHA-256.

        Raises:
            HistoryInvalid: Invalid transport response or corrupt raw cache.
            HistoryUnavailable: Raw source evidence cannot be preserved.

        Usage::

            evidence = provider._preserve_snapshot(payload, source, pointer)
        """
        fetched_at = self.clock()
        require_aware(fetched_at)
        if not isinstance(payload, bytes):
            raise HistoryInvalid("Yahoo transport must return bytes")
        digest = _sha(payload)
        # Write exact bytes first, then the pointer; a partial or corrupt cache is invalid.
        try:
            self.cache_dir.mkdir(parents=True, exist_ok=True)
            raw = self.cache_dir / f"{digest}.raw.json"
            if raw.exists():
                if _sha(raw.read_bytes()) != digest:
                    raise HistoryInvalid("cached raw snapshot provenance mismatch")
            else:
                atomic_write(raw, payload)
            metadata = json.dumps({
                "source_url": source,
                "snapshot_id": digest,
                "fetched_at": fetched_at.isoformat(),
            }, sort_keys=True).encode()
            atomic_write(self.cache_dir / f"{_sha(metadata)}.evidence.json", metadata)
            atomic_write(pointer, metadata)
        except OSError as error:
            raise HistoryUnavailable("cannot preserve raw snapshot evidence") from error
        return payload, fetched_at, digest

    def _snapshot(self, source: str) -> tuple[bytes, datetime, str]:
        """Observe the physical source/cache operation, independently of the application.

        Args:
            source: Exact source URI retained only in snapshot metadata.

        Returns:
            Original bytes, retrieval instant and SHA-256.

        Raises:
            HistoryError: Expected source failure, logged as a sanitized warning.

        Usage::

            payload, instant, digest = provider._snapshot(source)
        """
        pointer = self.cache_dir / f"{_sha(source.encode())}.meta.json"
        operation = "snapshot_cache" if pointer.is_file() and not self.refresh else "snapshot_http"
        return observe_snapshot(lambda: self._read_snapshot(source), logger=self.logger,
                                provider="yahoo", operation=operation,
                                expected_error=HistoryError)

    def fetch(
        self, symbol: str, start: date, end: date, *, as_of_instant: datetime | None = None
    ) -> History:
        """Retrieve complete local sessions without substituting source values.

        Args:
            symbol: Canonical chart listing identifier.
            start: Inclusive first exchange-local session date.
            end: Inclusive last exchange-local session date.
            as_of_instant: Optional aware evaluation cutoff.

        Returns:
            Immutable normalized History.

        Raises:
            HistoryError: Source data invalid or unavailable.

        Usage::

            history = provider.fetch("BE", date(2024, 1, 2), date(2024, 1, 3))
        """
        validate_request(symbol, start, end, as_of_instant)
        source = _url(symbol, start, end)
        payload, fetched_at, digest = self._snapshot(source)
        history = _parse(payload, symbol, start, end, source, fetched_at, digest, as_of_instant)
        return ensure_fresh(history, end, as_of_instant)


def _chart(payload: bytes) -> dict[str, Any]:
    """Extract the single chart result without choosing arbitrary alternatives.

    Args:
        payload: Original JSON response bytes.

    Returns:
        The single chart result mapping.

    Raises:
        HistoryInvalid: Malformed or ambiguous result.
        HistoryUnavailable: Source returns an error or no history.

    Usage::

        chart = _chart(payload)
    """
    try:
        chart = json.loads(payload)["chart"]
        if chart["error"] is not None or not chart["result"]:
            raise HistoryUnavailable("Yahoo did not return chart history")
        if len(chart["result"]) != 1:
            raise HistoryInvalid("ambiguous Yahoo chart result")
        return chart["result"][0]
    except (TypeError, KeyError, IndexError, UnicodeError, json.JSONDecodeError) as error:
        raise HistoryInvalid("malformed Yahoo chart response") from error


def _regular_close(meta: dict[str, Any]) -> datetime | None:
    """Resolve the provider-attested current regular session close.

    Args:
        meta: Chart metadata; current trading period may be absent.

    Returns:
        UTC closing instant or None when unavailable.

    Usage::

        close_instant = _regular_close(metadata)
    """
    regular = meta.get("currentTradingPeriod", {}).get("regular", {})
    end = regular.get("end")
    return _utc_epoch(end) if end is not None else None


def _bars(  # pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals
    # Parallel indicator source fields and explicit immutable cutoff contract.
    result: dict[str, Any], local_zone: ZoneInfo, start: date, end: date,
    fetched_at: datetime, instant: datetime | None,
) -> tuple[Bar, ...]:
    """Extract aligned daily observations and exclude uncompleted sessions.

    Args:
        result: Single chart result with parallel indicator arrays.
        local_zone: Exchange IANA timezone.
        start: Inclusive first local session date.
        end: Inclusive last local session date.
        fetched_at: When the chart bytes were actually retrieved.
        instant: Optional aware evaluation cutoff.

    Returns:
        Ordered, validated complete sessions.

    Raises:
        HistoryInvalid: Misaligned arrays or duplicate/unordered/invalid observations.

    Usage::

        sessions = _bars(chart, zone, start, end, fetched_at, as_of)
    """
    regular_close = _regular_close(result["meta"])
    timestamps, adjusted, volume, closes = _indicator_arrays(result)
    bars: list[Bar] = []
    observed: list[date] = []
    for index, stamp in enumerate(timestamps):
        day = _utc_epoch(stamp).astimezone(local_zone).date()
        if not start <= day <= end:
            continue
        observed.append(day)
        closed_at = (regular_close if regular_close is not None
                     and regular_close.astimezone(local_zone).date() == day else None)
        # Select by the shared temporal contract before parsing a potentially
        # partial source price/volume, which must not invalidate earlier sessions.
        if not completed_session_date(day, closed_at, local_zone.key, fetched_at, instant):
            continue
        bars.append(Bar(day, adjusted[index], volume[index], closes[index], closed_at))
    if observed != sorted(set(observed)):
        raise HistoryInvalid("duplicate or unordered Yahoo session timestamps")
    return tuple(bars)


def _indicator_arrays(result: dict[str, Any]) -> tuple[list, list, list, list]:
    """Require the source's parallel indicator arrays to represent the same sessions.

    Args:
        result: Single chart result with timestamps and quote/adjustment arrays.

    Returns:
        Timestamp, adjusted-close, volume and raw-close arrays in matching order.

    Raises:
        HistoryInvalid: Multiple ambiguous quote arrays or inconsistent lengths.

    Usage::

        timestamps, adjusted, volume, closes = _indicator_arrays(chart)
    """
    timestamps = result["timestamp"]
    indicators = result["indicators"]
    if len(indicators["quote"]) != 1 or len(indicators["adjclose"]) != 1:
        raise HistoryInvalid("ambiguous Yahoo indicator data")
    raw = indicators["quote"][0]
    adjusted = indicators["adjclose"][0]["adjclose"]
    volume = raw["volume"]
    closes = raw["close"]
    if not len(timestamps) == len(adjusted) == len(volume) == len(closes):
        raise HistoryInvalid("Yahoo indicator arrays have inconsistent lengths")
    return timestamps, adjusted, volume, closes


def _normalize_currency(currency: str, bars: tuple[Bar, ...]) -> tuple[str, tuple[Bar, ...]]:
    """Convert explicitly identified UK pence quotes to GBP at the provider boundary.

    Yahoo uses GBp (and may use GBX) for pence, not a separate currency.
    Both close measures are scaled; volume and timestamp evidence stay unchanged.
    Unknown currency codes remain subject to History's existing validation.
    """
    if currency not in {"GBp", "GBX"}:
        return currency, bars
    return "GBP", tuple(replace(observation, adjusted_close=observation.adjusted_close / 100,
                                raw_close=(None if observation.raw_close is None
                                           else observation.raw_close / 100))
                        for observation in bars)


def _parse(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    # Explicit immutable request and provenance fields.
    payload: bytes, symbol: str, start: date, end: date, source: str,
    fetched_at: datetime, digest: str, instant: datetime | None,
) -> History:
    """Build one normalized history with honest uncertainty and source provenance.

    Args:
        payload: Raw snapshot JSON bytes.
        symbol: Requested listing identifier.
        start: Inclusive first exchange-local date.
        end: Inclusive last exchange-local date.
        source: Exact query URI for local output provenance.
        fetched_at: Actual source retrieval instant.
        digest: SHA-256 of raw snapshot.
        instant: Optional point-in-time evaluation cutoff.

    Returns:
        History with normalized ISO currency and incomplete coverage marked unknown.

    Raises:
        HistoryError: Missing or invalid chart data or no complete sessions.

    Usage::

        history = _parse(payload, "BE", start, end, source, fetched_at, digest, None)
    """
    result = _chart(payload)
    try:
        meta = result["meta"]
        if meta["symbol"].upper() != symbol.upper():
            raise HistoryInvalid("Yahoo symbol does not match requested security")
        local_zone = ZoneInfo(meta["exchangeTimezoneName"])
        bars = _bars(result, local_zone, start, end, fetched_at, instant)
        if not bars:
            raise HistoryUnavailable("Yahoo returned no complete requested sessions")
        currency, bars = _normalize_currency(meta["currency"], bars)
        reported_splits = {
            _utc_epoch(split["date"]).astimezone(local_zone).date()
            for split in result.get("events", {}).get("splits", {}).values()
        }
        return History(
            symbol=symbol, currency=currency,
            exchange=meta["exchangeName"], exchange_timezone=local_zone.key,
            source_url=source, bars=bars,
            split_dates=tuple(sorted(day for day in reported_splits
                                     if start <= day <= bars[-1].date)),
            # Yahoo's undocumented endpoint does not attest complete split/calendar
            # coverage; presence of events is not proof of absence of other events.
            split_coverage="unknown", calendar_completeness="unknown",
            snapshot_id=digest, fetched_at=fetched_at,
        )
    except (KeyError, TypeError, IndexError, AttributeError, ZoneInfoNotFoundError,
            ValueError) as error:
        if isinstance(error, HistoryInvalid):
            raise
        raise HistoryInvalid("Yahoo response lacks required exchange/history metadata") from error
