"""Adapt operational records to local structured logs or injected shared telemetry.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| Python stdlib | yes | Logging, JSON, process identity and timestamps |

Call Flow
---------
Logger → LocalJsonHandler.format → stderr
       → SharedHandler.emit → injected emitter → shared service
                            └─ fallback local output on degradation

Pipeline/helper map
-------------------
LogContext carries run identity; LocalJsonHandler formats operational evidence;
SharedHandler owns only adaptation to the injected emission callback.

Core mechanism and boundary
---------------------------
Records carry an allowlisted metadata set, correlated run identity and sanitized
exception category; the local handler formats JSON and shared handler delivers
through injection, falling back locally on failure. It does not construct the
service, contact a collector, decide business outcomes or run the scanner.
Reusable service providers and market domain must not import this bridge.
"""
import json
import logging
import multiprocessing
import os
import socket
import sys
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

OPERATIONS: tuple[str, ...] = (
    "operation", "outcome", "count", "duration_ms", "signal", "reason_code",
)
LOGGER_NAME: str = "market_momentum"


@dataclass(frozen=True)
class LogContext:
    """Run-scoped baseline logging identity."""

    run_id: str
    environment: str
    provider: str
    initiator: str


class LocalJsonHandler(logging.StreamHandler):
    """Stdlib-only local baseline. No remote transport and no sensitive record payloads."""

    def __init__(self, context: LogContext) -> None:
        """Initialize local JSON delivery with immutable run identity.

        Args:
            context: Run, environment, provider and initiator labels.

        Returns:
            None.

        Usage::

            handler = LocalJsonHandler(context)
        """
        super().__init__(sys.stderr)
        self.context = {
            "run_id": context.run_id, "initiator": context.initiator, "application": LOGGER_NAME,
            "component": "scanner", "environment": context.environment,
            "provider": context.provider,
            "host": socket.gethostname(),
        }

    def format(self, record: logging.LogRecord) -> str:
        """Render one operational event and its correlation metadata without raw exception details.

        Args:
            record: LogRecord whose operational fields are allowlisted.

        Returns:
            One JSON string.

        Raises:
            ValueError: Payload contains a non-finite float.

        Usage::

            line = handler.format(record)
        """
        payload = {
            **self.context, "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname, "logger": record.name,
            "message": record.getMessage(), "process": os.getpid(),
            "processName": multiprocessing.current_process().name,
            "exc_info": type(record.exc_info[1]).__name__ if record.exc_info else None,
            **{key: getattr(record, key) for key in OPERATIONS if hasattr(record, key)},
        }
        return json.dumps(payload, allow_nan=False)


class SharedHandler(LocalJsonHandler):
    """Bridge operational records to the injected, service-owned telemetry facade."""

    def __init__(
        self, context: LogContext, *,
        emit_shared: Callable[[logging.LogRecord], bool],
    ) -> None:
        """Bind shared telemetry through injection and retain a local fallback.

        Args:
            context: Run-scoped operational identity.
            emit_shared: Callback delivering a single record; false signals degradation.

        Returns:
            None.

        Usage::

            handler = SharedHandler(context, emit_shared=emit)
        """
        super().__init__(context)
        self._emit_shared = emit_shared

    def emit(self, record: logging.LogRecord) -> None:
        """Deliver a record through the injected shared service, falling back on degradation.

        Args:
            record: Operational LogRecord with permitted message and fields.

        Returns:
            None.

        Usage::

            handler.emit(record)
        """
        try:
            emitted = self._emit_shared(record)
        except Exception:  # pylint: disable=broad-exception-caught
            # Arbitrary observational adapter failures must not change market decisions.
            emitted = False
        if not emitted:
            super().emit(record)
            warning = logging.LogRecord(LOGGER_NAME, logging.WARNING, "", 0,
                                        "Shared telemetry degraded", (), None)
            warning.operation, warning.outcome = "telemetry", "degraded"
            super().emit(warning)


def counter_identity(operation: str) -> tuple[str, str]:
    """Keep bytes, sessions, and security counts distinct in telemetry metrics.

    Args:
        operation: Safe boundary operation identifier.

    Returns:
        Metric name and unit matching the recorded count's physical meaning.

    Usage:
        counter_identity("snapshot_read") returns ("scanner.source.bytes", "By").
    """
    if operation.startswith("snapshot_"):
        return "scanner.source.bytes", "By"
    if operation == "history":
        return "scanner.history.sessions", "1"
    if operation == "scan":
        return "scanner.securities", "1"
    return "scanner.items", "1"
