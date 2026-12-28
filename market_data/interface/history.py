"""Define the technology-independent market-history port and immutable value objects.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| Python standard library (dataclasses, datetime, zoneinfo, math, typing) | yes | immutable data |

Call Flow
---------
HistoryProvider.fetch(symbol, start, end, as_of_instant)
    └── History (validated immutable observations + source evidence)
        ├── Bar (adjusted close, raw close, volume, optional close timestamp)
        └── coverage and provenance (exchange, currency, split and snapshot)

Pipeline / Helper Map
---------------------
validate_request() rejects ambiguous identities and time intervals.
require_aware() and parse_instant() establish timezone-aware UTC evidence.
completed_session() and completed_session_date() share retrieval/evaluation cutoffs.
ensure_fresh() rejects a latest observation more than seven calendar days before the
requested local cutoff when exchange-calendar evidence is absent.
Bar validates numeric observations; History validates identity and source metadata, session
ordering and close timestamps, and split-date integrity via dedicated helpers.

Core Mechanism
--------------
The port returns reliable completed exchange-local sessions or typed source errors.
Missing volume and unverified coverage remain explicitly unknown, not zero.
A same-day session requires a known close; prior vendor adjustments are retrospective.

Boundary Ownership
------------------
This upstream contract owns only portable value semantics and validation. It imports
only the standard library and may be consumed by providers and applications. It must
not import provider implementations, SDKs, application policy, or filesystem helpers.
It does not fetch data, classify signals, choose investments or emit telemetry.
"""
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from itertools import pairwise
from math import isfinite
from typing import Literal, Protocol, TypeAlias
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


class HistoryError(Exception):
    """A history request could not be fulfilled faithfully."""


class HistoryInvalid(HistoryError, ValueError):
    """Input or source data violated the history contract."""


class HistoryUnavailable(HistoryError):
    """The source cannot supply the requested history."""


class HistoryStale(HistoryUnavailable):
    """The requested data is no longer sufficiently current."""


Coverage: TypeAlias = Literal["verified", "unknown"]
MAX_SESSION_GAP_DAYS: int = 7


@dataclass(frozen=True)
class Bar:
    """One complete exchange-local trading session."""

    date: date
    adjusted_close: float
    volume: int | None
    raw_close: float | None = None
    closed_at: datetime | None = None

    def __post_init__(self) -> None:
        """Validate the immutable observations and their source evidence.

        Args:
            self: Newly constructed provider-neutral value.

        Returns:
            None; invalid observations fail construction.

        Raises:
            HistoryInvalid: When values violate the portable history contract.

        Usage::

            Bar(date(2024, 1, 2), 10.0, 0)
        """
        if not isinstance(self.date, date) or isinstance(self.date, datetime):
            raise HistoryInvalid("session date must be a date")
        self._validate_price(self.adjusted_close)
        if self.raw_close is not None:
            self._validate_price(self.raw_close)
        if self.volume is not None and (
            not isinstance(self.volume, int) or isinstance(self.volume, bool) or self.volume < 0
        ):
            raise HistoryInvalid("volume must be a nonnegative integer")
        if self.closed_at is not None:
            require_aware(self.closed_at)

    @staticmethod
    def _validate_price(price: float) -> None:
        """Reject prices that cannot enter a financial indicator.

        Args:
            price: Numeric adjusted or raw price, strictly positive and finite.

        Returns:
            None.

        Raises:
            HistoryInvalid: Price is not finite, numeric, and strictly positive.

        Usage::

            Bar._validate_price(10.0)
        """
        if isinstance(price, bool) or not isinstance(price, (int, float)):
            raise HistoryInvalid("price must be numeric")
        if not isfinite(price) or price <= 0:
            raise HistoryInvalid("price must be finite and positive")


def require_aware(instant: datetime) -> None:
    """Reject ambiguous instants rather than silently treating local time as UTC.

    Args:
        instant: Source or evaluation timestamp with an explicit timezone offset.

    Returns:
        None.

    Raises:
        HistoryInvalid: Timestamp is timezone-naive.

    Usage::

        require_aware(datetime.now(UTC))
    """
    if not isinstance(instant, datetime) or instant.utcoffset() is None:
        raise HistoryInvalid("timestamp must contain timezone information")


def validate_request(symbol: str, start: date, end: date, instant: datetime | None) -> None:
    """Check shared identity and inclusive date interval preconditions.

    Args:
        symbol: Canonical listing symbol without surrounding or embedded whitespace.
        start: Inclusive first exchange-local session date.
        end: Inclusive last exchange-local session date, not before start.
        instant: Optional timezone-aware point-in-time cutoff.

    Returns:
        None.

    Raises:
        HistoryInvalid: Invalid symbol, dates, or instant.

    Usage::

        validate_request("BE", date(2024, 1, 2), date(2024, 1, 3), None)
    """
    if not symbol or symbol.strip() != symbol or any(char.isspace() for char in symbol):
        raise HistoryInvalid("invalid security identifier")
    if any(not isinstance(value, date) or isinstance(value, datetime)
           for value in (start, end)) or start > end:
        raise HistoryInvalid("invalid history date interval")
    if instant is not None:
        require_aware(instant)


@dataclass(frozen=True)
class History:  # pylint: disable=too-many-instance-attributes  # Immutable port schema
    """Immutable history plus provenance; unknown coverage never implies verified."""

    symbol: str
    currency: str
    exchange: str
    exchange_timezone: str
    source_url: str
    bars: tuple[Bar, ...]
    split_dates: tuple[date, ...]
    split_coverage: Coverage
    calendar_completeness: Coverage
    snapshot_id: str
    fetched_at: datetime
    adjustment_version: str = "unknown"
    mic: str | None = None
    upstream_snapshot_id: str | None = None
    session_gaps: tuple[tuple[date, date], ...] = field(init=False)

    def __post_init__(self) -> None:
        """Validate the immutable observations and their source evidence.

        Args:
            self: Newly constructed provider-neutral value.

        Returns:
            None; invalid observations fail construction.

        Raises:
            HistoryInvalid: When values violate the portable history contract.

        Usage::

            History(**normalized_source_metadata)
        """
        self._validate_metadata()
        dates = self._validate_sessions()
        self._validate_splits()
        gaps = tuple((left, right) for left, right in pairwise(dates)
                     if (right - left).days > MAX_SESSION_GAP_DAYS)
        object.__setattr__(self, "session_gaps", gaps)


    def _validate_metadata(self) -> None:
        """Validate the snapshot's portable identity and source provenance.

        Returns:
            None.

        Raises:
            HistoryInvalid: Empty/mutable history, invalid currency or coverage.

        Usage::

            history._validate_metadata()
        """
        if not self.bars or not isinstance(self.bars, tuple):
            raise HistoryInvalid("history must contain immutable session observations")
        validate_request(self.symbol, self.bars[0].date, self.bars[-1].date, None)
        if len(self.currency) != 3 or not self.currency.isascii() or (
            not self.currency.isalpha() or self.currency.upper() != self.currency
        ):
            raise HistoryInvalid("currency must be an uppercase ISO currency code")
        if not self.exchange or not self.source_url or not self.snapshot_id:
            raise HistoryInvalid("history provenance is required")
        require_aware(self.fetched_at)
        if self.split_coverage not in {"unknown", "verified"} or (
            self.calendar_completeness not in {"unknown", "verified"}
        ):
            raise HistoryInvalid("invalid coverage status")

    def _validate_sessions(self) -> tuple[date, ...]:
        """Validate temporal ordering and close timestamps against retrieval.

        Returns:
            Ordered unique exchange-local session dates.

        Raises:
            HistoryInvalid: Invalid timezone, ordering or inconsistent timestamp.

        Usage::

            dates = history._validate_sessions()
        """
        try:
            local_zone = ZoneInfo(self.exchange_timezone)
        except (ValueError, ZoneInfoNotFoundError) as error:
            raise HistoryInvalid("invalid exchange timezone") from error
        dates = tuple(session.date for session in self.bars)
        if tuple(sorted(set(dates))) != dates:
            raise HistoryInvalid("history sessions must be unique and in ascending order")
        for session in self.bars:
            if session.closed_at is not None and (
                session.closed_at.astimezone(local_zone).date() != session.date
                or session.closed_at > self.fetched_at
            ):
                raise HistoryInvalid("session close timestamp conflicts with provenance")
        return dates

    def _validate_splits(self) -> None:
        """Require split event dates to form an immutable ordered set.

        Returns:
            None.

        Raises:
            HistoryInvalid: Non-date, duplicate, mutable or unordered event dates.

        Usage::

            history._validate_splits()
        """
        if not isinstance(self.split_dates, tuple) or any(
            not isinstance(day, date) or isinstance(day, datetime) for day in self.split_dates
        ) or tuple(sorted(set(self.split_dates))) != self.split_dates:
            raise HistoryInvalid("split dates must be ordered and unique")


class HistoryProvider(Protocol):  # pylint: disable=too-few-public-methods  # Single port
    """Technology-independent history retrieval; date interval is inclusive."""

    def fetch(
        self, symbol: str, start: date, end: date, *, as_of_instant: datetime | None = None
    ) -> History:
        """Return complete session records or a typed source error.

        Args:
            symbol: Canonical listing identifier.
            start: Inclusive first exchange-local date.
            end: Inclusive last exchange-local date.
            as_of_instant: Optional timezone-aware cutoff to disallow future sessions.

        Returns:
            Immutable history and source provenance, not a recommendation.

        Raises:
            HistoryError: Invalid, unavailable, or stale source evidence.

        Usage::

            history = provider.fetch("BE", date(2024, 1, 2), date(2024, 1, 3))
        """


def completed_session(
    session: Bar, exchange_timezone: str, fetched_at: datetime, instant: datetime | None
) -> bool:
    """Only consume complete local sessions preceding both cutoffs.

    Earlier local days are complete; a same-day session needs a known close
    timestamp. This does not make historical vendor adjustments point-in-time.

    Args:
        session: Candidate normalized trading observation.
        exchange_timezone: IANA exchange-local timezone.
        fetched_at: Actual timezone-aware source retrieval timestamp.
        instant: Optional requested timezone-aware evaluation cutoff.

    Returns:
        True only when the session is known to have closed at both cutoffs.

    Raises:
        HistoryInvalid: Retrieval or evaluation timestamp lacks a timezone.

    Usage::

        is_closed = completed_session(session, "America/New_York", retrieved_at, as_of)
    """
    return completed_session_date(
        session.date, session.closed_at, exchange_timezone, fetched_at, instant
    )


def completed_session_date(
    session_date: date, closed_at: datetime | None, exchange_timezone: str,
    fetched_at: datetime, instant: datetime | None,
) -> bool:
    """Select eligible dates before parsing price values that may still be incomplete.

    Both source adapters share this cutoff so an uncompleted Yahoo bar can be
    excluded without treating its partial price/volume as an invalid completed bar.

    Args:
        session_date: Exchange-local date of a candidate source observation.
        closed_at: Provider-attested aware close instant, if known.
        exchange_timezone: IANA local exchange timezone.
        fetched_at: Actual aware retrieval timestamp.
        instant: Optional aware requested evaluation cutoff.

    Returns:
        True exactly when the candidate date is complete at both cutoffs.

    Raises:
        HistoryInvalid: Source or evaluation timestamp lacks timezone information.

    Usage::

        is_closed = completed_session_date(day, close, "America/New_York", fetched_at, None)
    """
    if closed_at is not None:
        require_aware(closed_at)
    require_aware(fetched_at)
    if instant is not None:
        require_aware(instant)
    cutoff = min(fetched_at, instant) if instant is not None else fetched_at
    local_date = cutoff.astimezone(ZoneInfo(exchange_timezone)).date()
    return session_date < local_date or (
        session_date == local_date and closed_at is not None and closed_at <= cutoff
    )


def parse_instant(value: str) -> datetime:
    """Normalize an ISO-8601 source timestamp into a UTC instant.

    Args:
        value: ISO-8601 timestamp with UTC marker or explicit offset.

    Returns:
        A timezone-aware UTC datetime.

    Raises:
        HistoryInvalid: Invalid or timezone-naive timestamp.

    Usage::

        instant = parse_instant("2024-01-03T21:00:00Z")
    """
    try:
        instant = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise HistoryInvalid("invalid provenance timestamp") from error
    require_aware(instant)
    return instant.astimezone(UTC)

def ensure_fresh(
    history: History, requested_end: date, as_of_instant: datetime | None
) -> History:
    """Reject stale completed history instead of allowing a misleading current signal.

    Without a trusted exchange calendar, a gap exceeding the conservative seven
    calendar-day limit is uncertain stale evidence, not a confident active trend.

    Args:
        history: Valid normalized completed-session history.
        requested_end: User's inclusive last session date.
        as_of_instant: Optional aware evaluation cutoff in absolute time.

    Returns:
        Unchanged History when latest session is at most seven calendar days old.

    Raises:
        HistoryStale: Latest observation is more than the allowed gap before cutoff.

    Usage::

        current_history = ensure_fresh(history, requested_end, None)
    """
    cutoff = requested_end
    if as_of_instant is not None:
        require_aware(as_of_instant)
        local_cutoff = as_of_instant.astimezone(ZoneInfo(history.exchange_timezone)).date()
        cutoff = min(cutoff, local_cutoff)
    if (cutoff - history.bars[-1].date).days > MAX_SESSION_GAP_DAYS:
        raise HistoryStale("latest completed market session exceeds freshness limit")
    return history
