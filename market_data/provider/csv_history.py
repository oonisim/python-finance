"""Adapt an authorized CSV-v1 adjusted-price export to the portable history port.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| Python standard library (csv, io, hashlib, pathlib, datetime, logging) | yes | export parsing |
| market_data.interface.history | yes | stable market-history contract |
| market_data.lib.observation | yes | structured boundary evidence |
| market_data.lib.snapshot | yes | atomic local byte persistence |

Call Flow
---------
CsvHistoryProvider.fetch()
    ├── validate_request()
    ├── _snapshot() -> read original export, SHA-256, optional atomic preservation
    ├── _rows() -> select exact listing and reject inconsistent row provenance
    └── _parse() -> _parse_row() -> Bar -> completed_session() -> History

Pipeline / Helper Map
---------------------
_rows checks v1 column presence and identity consistency before numeric parsing.
_parse_row translates text fields to validated typed observations. _select_sessions applies
chronological and time gates; _parse applies
time cutoffs, preserves split evidence and computes the immutable response.

Core Mechanism
--------------
The final freshness gate rejects an uncertain stale latest session beyond seven days.
The input is an authorized export, not a live market feed. Invalid rows or missing
security are typed errors, not no-signal results. The adapter never certifies a
complete exchange calendar without independent calendar evidence.

Boundary Ownership
------------------
This provider owns mapping one export to the contract. It imports only stdlib,
the upstream port and reusable byte persistence; applications inject the provider
through a composition root. It does not classify signals or own financial policy,
choose investment actions, rewrite source values, or import another provider.
"""
import csv
import hashlib
import io
from datetime import date, datetime
from logging import Logger, LoggerAdapter
from pathlib import Path
from typing import cast
from zoneinfo import ZoneInfoNotFoundError

from market_data.interface.history import (
    Bar,
    Coverage,
    History,
    HistoryError,
    HistoryInvalid,
    HistoryUnavailable,
    completed_session,
    ensure_fresh,
    parse_instant,
    validate_request,
)
from market_data.lib.observation import observe_snapshot
from market_data.lib.snapshot import atomic_write

_REQUIRED: frozenset[str] = frozenset({
    "symbol", "date", "currency", "adjusted_close", "volume", "source_url",
    "exchange", "exchange_timezone", "split_coverage", "split_date", "snapshot_id", "fetched_at",
})
_COMMON: frozenset[str] = frozenset({
    "symbol", "currency", "source_url", "exchange", "exchange_timezone",
    "split_coverage", "snapshot_id", "fetched_at", "calendar_completeness",
    "mic", "adjustment_version",
})


def _rows(payload: bytes, symbol: str) -> list[dict[str, str]]:
    """Read one security's CSV-v1 rows with a consistent source identity.

    Args:
        payload: Original UTF-8 export bytes.
        symbol: Exact listing identifier selected by the caller.

    Returns:
        Ordered rows with required fields and consistent provenance.

    Raises:
        HistoryInvalid: Invalid CSV fields, shape or provenance.
        HistoryUnavailable: Export does not contain the security.

    Usage::

        selected_rows = _rows(payload, "BE")
    """
    try:
        reader = csv.DictReader(io.StringIO(payload.decode("utf-8-sig")))
        if not reader.fieldnames or not set(reader.fieldnames) >= _REQUIRED:
            raise HistoryInvalid("market-history CSV v1 required columns are missing")
        if len(reader.fieldnames) != len(set(reader.fieldnames)):
            raise HistoryInvalid("duplicate CSV field names")
        rows = []
        for row in reader:
            if None in row or any(value is None for value in row.values()):
                raise HistoryInvalid("inconsistent CSV field count")
            if row["symbol"] == symbol:
                rows.append(row)
        if not rows:
            raise HistoryUnavailable("requested security not in CSV history")
        for row in rows[1:]:
            if any(row.get(key) != rows[0].get(key) for key in _COMMON):
                raise HistoryInvalid("inconsistent CSV security identity or provenance")
        return rows
    except (csv.Error, UnicodeError) as error:
        raise HistoryInvalid("invalid market-history CSV") from error


def _parse_row(row: dict[str, str]) -> Bar:
    """Translate one portable CSV row into a validated session value.

    Args:
        row: CSV-v1 mapping containing a session date and price.

    Returns:
        A normalized Bar retaining optional volume, raw close and closing instant.

    Raises:
        ValueError: A numeric or date field cannot be parsed.
        HistoryInvalid: Parsed session violates the history contract.

    Usage::

        session = _parse_row(selected_rows[0])
    """
    return Bar(
        date.fromisoformat(row["date"]),
        float(row["adjusted_close"]),
        int(row["volume"]) if row["volume"] else None,
        float(row["raw_close"]) if row.get("raw_close") else None,
        parse_instant(row["closed_at"]) if row.get("closed_at") else None,
    )


class CsvHistoryProvider:  # pylint: disable=too-few-public-methods  # One-operation port
    """Read an authorized adjusted-price export; retain its byte-level provenance."""

    def __init__(
        self, path: Path, *, cache_dir: Path | None = None,
        logger: Logger | LoggerAdapter | None = None,
    ) -> None:
        """Configure the export reader with explicit dependencies.

        Args:
            path: Authorized local export path.
            cache_dir: Optional immutable raw-snapshot destination.
            logger: Optional caller-provided run-scoped logging sink.

        Returns:
            None.

        Usage::

            provider = CsvHistoryProvider(Path("history.csv"))
        """
        self.path = Path(path)
        self.cache_dir = Path(cache_dir) if cache_dir is not None else None
        self.logger = logger

    def _read_snapshot(self) -> tuple[bytes, str]:
        """Read and preserve exact source bytes and compute their SHA-256.

        Returns:
            Raw CSV bytes and their SHA-256 digest.

        Raises:
            HistoryUnavailable: Reading or preserving source evidence fails.
            HistoryInvalid: Existing cached bytes do not match the expected digest.

        Usage::

            payload, digest = provider._snapshot()
        """
        try:
            payload = self.path.read_bytes()
            digest = hashlib.sha256(payload).hexdigest()
            if self.cache_dir is not None:
                self.cache_dir.mkdir(parents=True, exist_ok=True)
                raw = self.cache_dir / f"{digest}.raw.csv"
                if not raw.exists():
                    atomic_write(raw, payload)
                elif hashlib.sha256(raw.read_bytes()).hexdigest() != digest:
                    raise HistoryInvalid("cached CSV snapshot provenance mismatch")
            return payload, digest
        except OSError as error:
            raise HistoryUnavailable("cannot read or preserve CSV history evidence") from error

    def _snapshot(self) -> tuple[bytes, str]:
        """Observe physical export reading and snapshot preservation.

        Returns:
            Original bytes and SHA-256, excluding source details from logs.

        Raises:
            HistoryError: Expected source failure, logged as a sanitized warning.

        Usage::

            payload, digest = provider._snapshot()
        """
        return observe_snapshot(self._read_snapshot, logger=self.logger, provider="csv",
                                operation="snapshot_read", expected_error=HistoryError)

    def fetch(
        self, symbol: str, start: date, end: date, *, as_of_instant: datetime | None = None
    ) -> History:
        """Return complete requested observations with original export provenance.

        Args:
            symbol: Canonical listing identifier.
            start: Inclusive first local date.
            end: Inclusive last local date.
            as_of_instant: Optional aware cutoff before which all sessions must close.

        Returns:
            Immutable normalized History.

        Raises:
            HistoryError: Export data invalid or unavailable.

        Usage::

            history = provider.fetch("BE", date(2024, 1, 2), date(2024, 1, 3))
        """
        validate_request(symbol, start, end, as_of_instant)
        payload, digest = self._snapshot()
        rows = _rows(payload, symbol)
        history = _parse(rows, digest, start, end, as_of_instant)
        return ensure_fresh(history, end, as_of_instant)


def _parse(
    rows: list[dict[str, str]], digest: str, start: date, end: date,
    as_of_instant: datetime | None,
) -> History:
    """Construct history and enforce the completed-session and source-evidence gates.

    Args:
        rows: Ordered rows for one exact security, with consistent provenance.
        digest: SHA-256 of the export's original bytes.
        start: Inclusive first local session date.
        end: Inclusive last local session date.
        as_of_instant: Optional aware evaluation cutoff.

    Returns:
        Validated immutable History; unverified calendar stays unknown.

    Raises:
        HistoryInvalid: Invalid values or metadata.
        HistoryUnavailable: No complete sessions satisfy the date interval.

    Usage::

        history = _parse(rows, digest, start, end, None)
    """
    meta = rows[0]
    try:
        fetched_at = parse_instant(meta["fetched_at"])
        bars = _select_sessions(rows, meta["exchange_timezone"], start, end,
                                fetched_at, as_of_instant)
        exchange_zone = meta["exchange_timezone"]
        reported_splits = {date.fromisoformat(row["split_date"])
                           for row in rows if row.get("split_date")}
        splits = tuple(sorted(day for day in reported_splits if start <= day <= bars[-1].date))
        upstream = meta["snapshot_id"]
        if not upstream:
            raise HistoryInvalid("original export snapshot identifier is required")
        return History(
            symbol=meta["symbol"], currency=meta["currency"], exchange=meta["exchange"],
            exchange_timezone=exchange_zone, source_url=meta["source_url"], bars=bars,
            split_dates=splits, split_coverage=cast(Coverage, meta["split_coverage"]),
            calendar_completeness="unknown",  # CSV has no independently trusted expected calendar
            snapshot_id=digest, fetched_at=fetched_at,
            mic=meta.get("mic") or None, upstream_snapshot_id=upstream,
            adjustment_version=meta.get("adjustment_version") or "unknown",
        )
    except (ValueError, TypeError, ZoneInfoNotFoundError) as error:
        if isinstance(error, HistoryInvalid):
            raise
        raise HistoryInvalid("CSV history values violate the contract") from error


def _select_sessions(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    # Selection needs the explicit temporal/provenance contract.
    rows: list[dict[str, str]], exchange_zone: str, start: date, end: date,
    fetched_at: datetime, as_of_instant: datetime | None,
) -> tuple[Bar, ...]:
    """Validate original chronological ordering and select complete requested sessions.

    Args:
        rows: All rows matching a single security.
        exchange_zone: Exchange timezone name from consistent export metadata.
        start: Inclusive first session date.
        end: Inclusive last session date.
        fetched_at: Original export retrieval instant.
        as_of_instant: Optional external evaluation cutoff.

    Returns:
        Ordered complete observations.

    Raises:
        HistoryInvalid: Invalid or unordered original source rows.
        HistoryUnavailable: No complete sessions are eligible.

    Usage::

        sessions = _select_sessions(rows, zone, start, end, fetched_at, None)
    """
    all_bars = tuple(_parse_row(row) for row in rows)
    dates = tuple(session.date for session in all_bars)
    if dates != tuple(sorted(set(dates))):
        raise HistoryInvalid("CSV history sessions must be ordered and unique")
    bars = tuple(session for session in all_bars if start <= session.date <= end
             and completed_session(session, exchange_zone, fetched_at, as_of_instant))
    if not bars:
        raise HistoryUnavailable("CSV contains no complete requested sessions")
    return bars
