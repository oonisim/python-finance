"""Orchestrate independently observed securities through an injected history contract.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| Python stdlib | yes | Dataclasses, logging and bounded concurrency |
| market_data.interface | yes | Historical observation port |
| market_momentum | yes | Scanner, policy, replay, financial evidence |

Call Flow
---------
run → validate request → pool.map(_observe) → HistoryProvider.fetch → scan
                          ├─ assess at observed session close
                          ├─ optional replay and assess at transition closes
                          └─ _unavailable if history fails

Pipeline/helper map
-------------------
_signal_record projects signal fields; _unavailable retains failed or stale symbols;
_observe orchestrates one symbol with explicit lineage and time cutoffs.

Core mechanism and boundary
---------------------------
ScanRequest carries immutable scope and policy. ScanResult retains each symbol
in deterministic order, including stale or unavailable outcomes; price findings
and financial evidence are independent. Workflow owns orchestration and
operational evidence. Providers and domain policy must not depend on it; workflow
does not own SDKs, caching, provider choice, serialization or signal mathematics.
"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import date, datetime
from logging import Logger
from time import monotonic
from typing import Any

from market_data.interface.history import HistoryError, HistoryProvider, HistoryStale
from market_momentum.fundamentals import FinancialEvidence, assess
from market_momentum.policy import Policy
from market_momentum.replay import replay
from market_momentum.scanner import Signal, scan


@dataclass(frozen=True)
class ScanRequest:  # pylint: disable=too-many-instance-attributes
    # Immutable request intentionally includes the complete auditable input contract.
    """Immutable, explicit screening request; no process-global configuration."""

    symbols: tuple[str, ...]
    start: date
    end: date
    policy: Policy
    as_of_instant: datetime | None = None
    replay_symbols: tuple[str, ...] = ()
    workers: int = 4
    evidence: tuple[FinancialEvidence, ...] = ()


@dataclass(frozen=True)
class Observation:
    """One symbol's independent price and financial outputs, with source lineage."""

    price: dict[str, Any]
    financial: dict[str, Any]
    source: dict[str, Any]
    transitions: tuple[dict[str, Any], ...] = ()


@dataclass(frozen=True)
class ScanResult:
    """Ordered results retain unavailable securities and actual transition dates."""

    observations: tuple[Observation, ...]


def _signal_record(signal: Signal) -> dict[str, Any]:
    """Project one domain finding into portable record fields.

    Args:
        signal: Price signal from the domain scanner.

    Returns:
        Dictionary preserving signal fields.

    Usage::

        record = _signal_record(signal)
    """
    return asdict(signal)


def _unavailable(symbol: str, error: HistoryError, request: ScanRequest) -> Observation:
    """Preserve failed source observations without interpreting missing data as success.

    Args:
        symbol: Requested exchange identifier.
        error: Typed history failure.
        request: Scan scope and financial evidence.

    Returns:
        Stale or unavailable price finding with financial evidence and failure lineage.

    Usage::

        observation = _unavailable(symbol, error, request)
    """
    return Observation(
        {"symbol": symbol, "stage": "stale" if isinstance(error, HistoryStale) else "unavailable",
         "reason": type(error).__name__},
        asdict(assess(symbol, request.evidence, request.end)),
        {"symbol": symbol, "failure": type(error).__name__},
    )


def _observe(
    symbol: str, request: ScanRequest, provider: HistoryProvider, logger: Logger
) -> Observation:
    """Retrieve, classify and assess one security at its observed time boundary.

    Args:
        symbol: Exchange identifier in the requested scope.
        request: Immutable scope, policy and evidence.
        provider: Injected history port.
        logger: Run-correlated operational logger.

    Returns:
        Price, financial and source records, plus optional replay transitions.

    Usage::

        observation = _observe("BE", request, provider, logger)
    """
    start = monotonic()
    logger.info("History retrieval started", extra={"operation": "history", "outcome": "start"})
    try:
        history = provider.fetch(
            symbol, request.start, request.end, as_of_instant=request.as_of_instant
        )
    except HistoryError as error:
        logger.warning(
            "History unavailable",
            extra={"operation": "history", "outcome": "unavailable",
                   "duration_ms": (monotonic() - start) * 1000,
                   "reason_code": type(error).__name__},
        )
        return _unavailable(symbol, error, request)
    logger.info(
        "History retrieval completed",
        extra={"operation": "history", "outcome": "ok", "count": len(history.bars),
               "duration_ms": (monotonic() - start) * 1000},
    )
    classification_start = monotonic()
    price = scan(history, request.policy)
    session = history.bars[-1]
    # A price signal at the close must not incorporate financial releases after that close.
    financial = assess(
        symbol, request.evidence, session.date, as_of_instant=session.closed_at,
    )
    lineage = {
        "symbol": symbol, "currency": history.currency, "exchange": history.exchange,
        "exchange_timezone": history.exchange_timezone, "mic": history.mic,
        "source_url": history.source_url, "snapshot_id": history.snapshot_id,
        "upstream_snapshot_id": history.upstream_snapshot_id,
        "fetched_at": history.fetched_at, "adjustment_version": history.adjustment_version,
        "calendar_completeness": history.calendar_completeness,
        "split_coverage": history.split_coverage, "session_gaps": history.session_gaps,
    }
    transitions = ()
    if symbol in request.replay_symbols:
        closes = {session_bar.date: session_bar.closed_at for session_bar in history.bars}
        transitions = tuple(
            {
                **_signal_record(event),
                **{f"financial_{key}": value for key, value in asdict(
                    assess(symbol, request.evidence, event.session_date,
                           as_of_instant=closes.get(event.session_date))
                ).items()},
            }
            for event in replay(history, request.policy)
            if event.session_date is not None
        )
    logger.info(
        "Classification completed",
        extra={"operation": "classify", "outcome": "ok", "signal": price.stage,
               "duration_ms": (monotonic() - classification_start) * 1000},
    )
    return Observation(_signal_record(price), asdict(financial), lineage, transitions)


def run(request: ScanRequest, provider: HistoryProvider, logger: Logger) -> ScanResult:
    """Retrieve independent securities concurrently while preserving deterministic input order.

    Args:
        request: Nonempty unique symbol scope and positive worker count.
        provider: Injected historical market data contract.
        logger: Run-correlated operational logger.

    Returns:
        Ordered ScanResult, retaining expected source errors.

    Raises:
        ValueError: Invalid dates, scope, worker count or duplicates.

    Usage::

        result = run(request, provider, logger)
    """
    if request.start > request.end or request.workers < 1 or not request.symbols:
        raise ValueError("invalid scan request")
    if len(request.symbols) != len(set(request.symbols)):
        raise ValueError("duplicate symbols in scan request")
    logger.info("Scan execution started", extra={"operation": "scan", "outcome": "start"})
    start = monotonic()
    with ThreadPoolExecutor(max_workers=request.workers) as pool:
        observations = tuple(pool.map(
            lambda symbol: _observe(symbol, request, provider, logger), request.symbols
        ))
    logger.info(
        "Scan execution completed",
        extra={"operation": "scan", "outcome": "ok", "count": len(observations),
               "duration_ms": (monotonic() - start) * 1000},
    )
    return ScanResult(observations)
