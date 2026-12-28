"""Observe a physical snapshot operation with safe structured logging.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| Python standard library (logging, time, collections.abc, typing) | yes | observation |

Call Flow
---------
observe_snapshot(action)
    ├── DEBUG start
    ├── action() -> INFO complete (byte count)
    └── expected/unexpected exception -> WARNING/ERROR with error category

Pipeline / Helper Map
---------------------
_report_failure centralizes sanitized diagnostics and duration calculation.

Core Mechanism
--------------
The action owns source retrieval and returns a tuple whose first element is its
original bytes. Observation records only operational facts. It rethrows source
errors; it does not choose fallback data, hide failures or mutate decisions.

Boundary Ownership
------------------
This stdlib-only infrastructure function owns physical-boundary observation.
It cannot import provider contracts, SDKs or application code. Providers inject
the logger, action and expected exception type; no global logger or client exists.
It never emits the raw payload, URI, exception message or credentials.
"""
from collections.abc import Callable
from logging import Logger, LoggerAdapter
from time import monotonic
from typing import TypeVar

Snapshot = TypeVar("Snapshot", bound=tuple)


def _report_failure(
    logger: Logger | LoggerAdapter, facts: dict[str, str], started: float,
    error: Exception, expected: bool,
) -> None:
    """Log only the safe category of an operational failure.

    Args:
        logger: Caller-injected run-scoped logger.
        facts: Sanitized source identity and operation.
        started: Start time from a monotonic clock.
        error: Exception whose type, not content, is emitted.
        expected: True for known source failures; False for unexpected failures.

    Returns:
        None.

    Usage::

        _report_failure(logger, facts, started, error, True)
    """
    extras = {
        **facts, "outcome": "unavailable" if expected else "error",
        "reason_code": type(error).__name__, "duration_ms": (monotonic() - started) * 1000,
    }
    if expected:
        logger.warning("Source operation failed", extra=extras)
    else:
        logger.error("Unexpected source failure", extra=extras)


def observe_snapshot(
    action: Callable[[], Snapshot], *, logger: Logger | LoggerAdapter | None,
    provider: str, operation: str, expected_error: type[Exception],
) -> Snapshot:
    """Observe a source/cache action without inspecting or logging its payload.

    Args:
        action: Injected physical retrieval operation, returning bytes as tuple first item.
        logger: Optional injected run-scoped logger.
        provider: Safe provider label, not a user or resource identifier.
        operation: Safe source/cache operation label.
        expected_error: Class identifying known source failures.

    Returns:
        Exactly the original action result.

    Raises:
        Exception: Re-raises the original source error unchanged.

    Usage::

        result = observe_snapshot(action, logger=logger, provider="csv",
                                  operation="snapshot_read", expected_error=OSError)
    """
    if logger is None:
        return action()
    started = monotonic()
    facts = {"component": "market_data", "provider": provider, "operation": operation}
    logger.debug("Source operation started", extra={**facts, "outcome": "start"})
    try:
        result = action()
    except Exception as error:
        _report_failure(logger, facts, started, error, isinstance(error, expected_error))
        raise
    logger.info("Source snapshot available", extra={
        **facts, "outcome": "ok", "count": len(result[0]), "unit": "bytes",
        "duration_ms": (monotonic() - started) * 1000,
    })
    return result
