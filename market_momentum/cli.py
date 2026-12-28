"""Executable composition root for momentum scanner.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| Python stdlib | yes | CLI parsing, lifecycle, provenance and logs |
| market_data | yes | History contract and provider construction |
| market_momentum | yes | Workflow, policy, financial evidence, report |
| private service | optional | Explicit shared telemetry mode |
| OpenTelemetry SDK | optional | Explicit OTLP mode through private provider |

Call Flow
---------
main → parse/validate → _log_context → _execute → _execute_request
     → workflow.run → write_report → process status → close telemetry

Pipeline/helper map
-------------------
_parser/_parse_instant/_symbols translate CLI input; _history_provider injects
market retrieval; _financial_input fingerprints inputs; _policy loads thresholds;
_revision/_code_hash record lineage; _shared_path/_shared_provider/_shared_handler
validate and wire the private telemetry dependency.

Core mechanism and boundary
---------------------------
This executable is the sole provider composition root. It accepts command-line
configuration, builds a request, injects history and telemetry, and reports
successful completion (0), failure (2) or interruption (130). Other reusable
modules must not import it. It owns initialization, shutdown and process status,
not signal policy, SDK implementation, report serialization or market normalization.
"""

import argparse
import hashlib
import json
import logging
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from time import monotonic
from typing import Any
from uuid import uuid4

from market_data.interface.history import HistoryProvider
from market_data.provider.csv_history import CsvHistoryProvider
from market_data.provider.yahoo import YahooHistoryProvider
from market_momentum.fundamentals import FinancialEvidence, load_evidence
from market_momentum.observability import (
    LOGGER_NAME,
    OPERATIONS,
    LocalJsonHandler,
    LogContext,
    SharedHandler,
    counter_identity,
)
from market_momentum.policy import Policy
from market_momentum.report import ReportProvenance, digest, preserve_input_snapshot, write_report
from market_momentum.workflow import ScanRequest, run

ROOT: Path = Path(__file__).resolve().parent.parent
SHARED_COMMIT: str = "6979abdcb54fb258395eafb8ca5c59b14a2b1543"


def _revision(path: Path) -> str:
    """Identify a source checkout, including an uncommitted-change marker.

    Args:
        path: Directory of the source checkout.

    Returns:
        Git revision with optional dirty marker, or unknown if inaccessible.

    Usage::

        _revision(ROOT)
    """
    try:
        revision = subprocess.run(
            ["git", "-C", str(path), "rev-parse", "HEAD"], check=True,
            capture_output=True, text=True,
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "-C", str(path), "status", "--porcelain"], check=True,
            capture_output=True, text=True,
        ).stdout
        return revision + (":dirty" if dirty else "")
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def _shared_path(args: argparse.Namespace) -> Path:
    """Resolve the explicitly approved telemetry source, failing closed for an invalid pin.

    Args:
        args: Parsed options with optional diagnostic source directory.

    Returns:
        Resolved source root.

    Raises:
        ValueError: Required source or exact authenticated checkout is missing.

    Usage::

        _shared_path(args)
    """
    path = ROOT / "vendor" / "service"
    if args.service_test_root:
        # Diagnostic mode explicitly labels fetched source replay; not a verified checkout.
        path = args.service_test_root
    elif not (path / ".git").exists() or _revision(path) != SHARED_COMMIT:
        raise ValueError("initialize authenticated vendor/service at its pinned commit")
    if not (path / "service" / "interface" / "telemetry" / "model.py").is_file():
        raise ValueError("shared telemetry source unavailable")
    return path.resolve()


def _shared_provider(args: argparse.Namespace) -> Any:
    """Construct the selected shared provider only in the executable composition root.

    Args:
        args: Validated telemetry mode, level and optional collector endpoint.

    Returns:
        Shared provider implementing all telemetry facets.

    Raises:
        ImportError: Required optional source or SDK is unavailable.

    Usage::

        _shared_provider(args)
    """
    # pylint: disable=import-outside-toplevel,import-error
    # Private import availability depends on explicit authorized service checkout.
    from service.interface.telemetry.model import Level
    from service.provider.telemetry.stdlib_json.main import TelemetryServiceProviderStdlibJSON

    local = TelemetryServiceProviderStdlibJSON(
        stream=sys.stderr, minimum_level=Level(args.log_level),
    )
    if args.telemetry != "otlp":
        return local
    from service.provider.telemetry.opentelemetry.main import (
        LocalTelemetry,
        TelemetryServiceProviderOpenTelemetry,
    )
    from service.provider.telemetry.opentelemetry.otlp import create_otlp_transport

    transport = create_otlp_transport(
        args.otlp_endpoint, application=LOGGER_NAME, environment=args.environment,
    )
    return TelemetryServiceProviderOpenTelemetry(
        LocalTelemetry(local, local, local, local), enabled=True, transport=transport,
    )


@contextmanager
def _shared_handler(
    args: argparse.Namespace, run_id: str
) -> Iterator[logging.Handler]:
    """Bind logging and metrics to one explicit shared run span.

    Args:
        args: Parsed telemetry configuration.
        run_id: Unique run correlation identifier.

    Returns:
        Context manager yielding a handler and closing the shared provider on exit.

    Raises:
        ValueError: Shared source or endpoint fails validation.

    Usage::

        with _shared_handler(args, run_id) as handler:
            logger.addHandler(handler)
    """
    path = _shared_path(args)
    sys.path.insert(0, str(path))
    try:
        # pylint: disable=import-outside-toplevel,import-error
        # Optional authorized private service is not imported for the public baseline.
        from service.interface.telemetry.model import ExecutionContext, Level, LogEvent, Status

        provider = _shared_provider(args)
        execution = ExecutionContext(
            run_id, args.initiator, LOGGER_NAME, "scanner", args.environment
        )
        try:
            with provider.span("scanner.run", context=execution) as span:
                def emit(record: logging.LogRecord) -> bool:
                    """Translate one operational log into shared telemetry and related measurements.

                    Args:
                        record: Allowlisted operational event emitted by the workflow.

                    Returns:
                        Whether the shared provider accepted the event.

                    Usage::

                        emit(record)
                    """
                    fields = tuple((key, getattr(record, key)) for key in OPERATIONS
                                   if hasattr(record, key))
                    fields += (("provider", args.provider),)
                    status = provider.log(LogEvent(
                        Level(record.levelname), record.name, record.getMessage(),
                        attributes=fields,
                    ), context=span.context)
                    delivered = status == Status.OK
                    operation = getattr(record, "operation", "unknown")
                    if hasattr(record, "count"):
                        metric, unit = counter_identity(operation)
                        count_status = provider.add_counter(
                            metric, record.count, unit=unit, attributes=(("operation", operation),)
                        )
                        delivered = delivered and count_status == Status.OK
                    if hasattr(record, "duration_ms"):
                        duration_status = provider.record_histogram(
                            "scanner.duration", record.duration_ms, unit="ms",
                            attributes=(("operation", operation),),
                        )
                        delivered = delivered and duration_status == Status.OK
                    return delivered
                yield SharedHandler(
                    LogContext(run_id, args.environment, args.provider, args.initiator),
                    emit_shared=emit,
                )
        finally:
            if provider.close(timeout_ms=1000) != Status.OK:
                fallback = LocalJsonHandler(
                    LogContext(run_id, args.environment, args.provider, args.initiator)
                )
                record = logging.LogRecord(
                    LOGGER_NAME, logging.WARNING, "", 0, "Shared telemetry close degraded", (), None
                )
                record.operation, record.outcome = "telemetry", "degraded"
                fallback.emit(record)
                fallback.close()
    finally:
        sys.path.remove(str(path))


@contextmanager
def _log_context(args: argparse.Namespace, run_id: str) -> Iterator[logging.Logger]:
    """Install the selected handler for exactly one run.

    Args:
        args: Parsed logging and telemetry configuration.
        run_id: Unique run correlation identifier.

    Returns:
        Context manager yielding the run logger.

    Raises:
        ValueError: Shared telemetry initialization fails.

    Usage::

        with _log_context(args, run_id) as logger:
            logger.info("Ready")
    """
    logger = logging.getLogger(LOGGER_NAME)
    logger.setLevel(args.log_level)
    logger.propagate = False
    if args.telemetry == "local":
        handler = LocalJsonHandler(
            LogContext(run_id, args.environment, args.provider, args.initiator)
        )
        logger.addHandler(handler)
        try:
            yield logger
        finally:
            logger.removeHandler(handler)
            handler.close()
    else:
        with _shared_handler(args, run_id) as handler:
            logger.addHandler(handler)
            try:
                yield logger
            finally:
                logger.removeHandler(handler)
                handler.close()


def _parse_instant(value: str) -> datetime:
    """Parse a timezone-aware cutoff into UTC to avoid ambiguous session boundaries.

    Args:
        value: ISO 8601 timestamp with timezone offset.

    Returns:
        UTC instant.

    Raises:
        argparse.ArgumentTypeError: Timestamp is invalid or has no timezone.

    Usage::

        _parse_instant("2026-01-01T00:00:00Z")
    """
    try:
        instant = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise argparse.ArgumentTypeError("expected ISO8601 timezone-aware instant") from error
    if instant.tzinfo is None:
        raise argparse.ArgumentTypeError("expected ISO8601 timezone-aware instant")
    return instant.astimezone(UTC)


def _parser() -> argparse.ArgumentParser:
    """Define the command-line contract and its mutually exclusive options.

    Args:
        None.

    Returns:
        Argument parser for a scan request.

    Usage::

        args = _parser().parse_args(argv)
    """
    parser = argparse.ArgumentParser(description=__doc__)
    universe = parser.add_mutually_exclusive_group()
    universe.add_argument("--symbols", help="comma-separated exchange identifiers")
    universe.add_argument("--universe", type=Path, help="newline-delimited symbol universe")
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--as-of", type=date.fromisoformat, required=True,
                        help="last completed exchange session date, never a live bar")
    parser.add_argument("--as-of-instant", type=_parse_instant)
    parser.add_argument("--provider", choices=("yahoo", "csv"), default="yahoo")
    parser.add_argument("--history-csv", type=Path)
    cache_mode = parser.add_mutually_exclusive_group()
    cache_mode.add_argument("--cache-only", action="store_true")
    cache_mode.add_argument("--refresh", action="store_true")
    parser.add_argument("--cache-dir", type=Path, default=Path("cache/market-history"))
    parser.add_argument("--financial-evidence", type=Path)
    parser.add_argument("--policy", type=Path, help="JSON overrides for documented thresholds")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--replay", default="", help="comma-separated symbols for replay")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--telemetry", choices=("local", "shared", "otlp"), default="local")
    parser.add_argument("--otlp-endpoint", help="explicit authorized HTTPS OTLP endpoint")
    parser.add_argument("--service-test-root", type=Path,
                        help="diagnostic shared source path; does not certify pinned gitlink")
    parser.add_argument("--environment", default="local")
    parser.add_argument("--initiator", choices=("user", "scheduler", "test"), default="user")
    parser.add_argument("--log-level", choices=("DEBUG", "INFO", "WARNING", "ERROR"),
                        default="INFO")
    return parser


def _symbols(args: argparse.Namespace) -> tuple[str, ...]:
    """Normalize the requested universe without silently changing its ordering.

    Args:
        args: Explicit symbols or universe path; default uses bundled scope.

    Returns:
        Ordered uppercase symbols, excluding blank and comment lines.

    Raises:
        OSError: Universe file cannot be read.

    Usage::

        symbols = _symbols(args)
    """
    if args.symbols is not None:
        return tuple(symbol.strip().upper() for symbol in args.symbols.split(",") if symbol.strip())
    path = args.universe or ROOT / "market_momentum" / "config" / "universe.txt"
    return tuple(line.strip().upper() for line in path.read_text(encoding="utf-8").splitlines()
                 if line.strip() and not line.lstrip().startswith("#"))


def _history_provider(args: argparse.Namespace, logger: logging.Logger) -> HistoryProvider:
    """Inject the market-data implementation selected at the CLI boundary.

    Args:
        args: History source and cache policy.
        logger: Run-correlated operational logger.

    Returns:
        HistoryProvider contract.

    Raises:
        ValueError: CSV provider lacks its required path.

    Usage::

        provider = _history_provider(args, logger)
    """
    if args.provider == "csv":
        if not args.history_csv:
            raise ValueError("--history-csv is required for CSV provider")
        return CsvHistoryProvider(args.history_csv, cache_dir=args.cache_dir, logger=logger)
    return YahooHistoryProvider(
        args.cache_dir, cache_only=args.cache_only, refresh=args.refresh, logger=logger,
    )


def _financial_input(args: argparse.Namespace) -> tuple[tuple[FinancialEvidence, ...], str | None]:
    """Fingerprint and retain financial input before assessment for reproducible lineage.

    Args:
        args: Optional evidence CSV and snapshot cache directory.

    Returns:
        Financial evidence and digest, or empty evidence with no digest.

    Raises:
        ValueError: Snapshot integrity fails
        OSError: Input or snapshot I/O fails.

    Usage::

        evidence, fingerprint = _financial_input(args)
    """
    if not args.financial_evidence:
        return (), None
    raw = args.financial_evidence.read_bytes()
    fingerprint = hashlib.sha256(raw).hexdigest()
    args.cache_dir.mkdir(parents=True, exist_ok=True)
    snapshot = args.cache_dir / f"{fingerprint}.financial.csv"
    preserve_input_snapshot(snapshot, raw)
    return load_evidence(snapshot, expected_sha256=fingerprint), fingerprint


def _code_hash() -> str:
    """Fingerprint the source inputs to the scanner for report lineage.

    Args:
        None.

    Returns:
        SHA-256 digest of package paths and content hashes.

    Raises:
        OSError: A source file cannot be read.

    Usage::

        code_sha256 = _code_hash()
    """
    files = tuple(sorted(
        path for package in ("market_momentum", "market_data")
        for path in (ROOT / package).rglob("*.py")
    ))
    return digest({str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest()
                   for path in files})


def _policy(args: argparse.Namespace) -> Policy:
    """Load the explicit threshold overrides or default policy.

    Args:
        args: Optional JSON policy path.

    Returns:
        Validated immutable Policy.

    Raises:
        ValueError: JSON is invalid or is not an object; TypeError: Invalid overrides.

    Usage::

        policy = _policy(args)
    """
    if not args.policy:
        return Policy()
    values = json.loads(args.policy.read_text(encoding="utf-8"))
    if not isinstance(values, dict):
        raise ValueError("policy configuration must be a JSON object")
    return Policy(**values)


def _execute_request(args: argparse.Namespace, logger: logging.Logger) -> int:
    """Build, run and serialize a research request without choosing signals in the CLI.

    Args:
        args: Validated options for this scan.
        logger: Run-scoped logger.

    Returns:
        Process status 0 for a successful scan or 2 for all unavailable/stale.

    Raises:
        ValueError: Invalid scope, replay, policy or nonempty output
        OSError: Input/output fails.

    Usage::

        status = _execute_request(args, logger)
    """
    provider = _history_provider(args, logger)
    evidence, fingerprint = _financial_input(args)
    symbols = _symbols(args)
    replay_symbols = tuple(symbol.strip().upper() for symbol in args.replay.split(",")
                           if symbol.strip())
    if not set(replay_symbols) <= set(symbols):
        raise ValueError("replay symbols must be in scan universe")
    request = ScanRequest(symbols, args.start, args.as_of, _policy(args), args.as_of_instant,
                          replay_symbols, args.workers, evidence)
    if args.output.exists() and any(args.output.iterdir()):
        raise ValueError("output directory must be new or empty")
    logger.info("Ready", extra={"operation": "readiness", "outcome": "ok"})
    provenance = ReportProvenance(args.provider, _revision(ROOT), _code_hash(), fingerprint)
    result = run(request, provider, logger)
    manifest = write_report(args.output, result, request, provenance)
    print(json.dumps({"stage_counts": manifest["stage_counts"],
                      "replay_count": manifest["replay_count"]}, sort_keys=True))
    unavailable = sum(manifest["stage_counts"].get(stage, 0) for stage in ("unavailable", "stale"))
    if unavailable == len(symbols):
        logger.error("All sources unavailable", extra={"operation": "run", "outcome": "error"})
        return 2
    return 0


def _execute(args: argparse.Namespace, logger: logging.Logger) -> int:
    """Translate a workflow outcome into process status and record its lifecycle.

    Args:
        args: Validated execution configuration.
        logger: Run-scoped operational logger.

    Returns:
        Status 0, 2 for failure or 130 for cancellation.

    Usage::

        status = _execute(args, logger)
    """
    start = monotonic()
    outcome = "error"
    logger.info("Startup", extra={"operation": "startup", "outcome": "start"})
    try:
        status = _execute_request(args, logger)
        outcome = "ok" if status == 0 else "error"
        return status
    except KeyboardInterrupt:
        outcome = "cancelled"
        logger.warning("Run cancelled", extra={"operation": "run", "outcome": "cancelled"})
        return 130
    except Exception as error:  # pylint: disable=broad-exception-caught
        # Top-level failure boundary: preserve structured category, not exception payload/URL.
        logger.error("Run failed", extra={"operation": "run", "outcome": "error",
                                         "reason_code": type(error).__name__})
        return 2
    finally:
        logger.info("Shutdown", extra={"operation": "shutdown", "outcome": outcome,
                                      "duration_ms": (monotonic() - start) * 1000})


class _RunFailed(Exception):
    """Propagate unsuccessful status through telemetry span without exposing payload."""

    def __init__(self, status: int) -> None:
        """Carry unsuccessful process status through the telemetry context.

        Args:
            status: Nonzero process outcome.

        Returns:
            None.

        Usage::

            failure = _RunFailed(2)
        """
        super().__init__("run did not complete successfully")
        self.status = status


def main(argv: list[str] | None = None) -> int:
    """Run the documented CLI without silently downgrading shared telemetry.

    Args:
        argv: Explicit CLI arguments, or None to read process arguments.

    Returns:
        Process exit status.

    Raises:
        SystemExit: Argument parser rejects invalid input.

    Usage::

        status = main(["--start", "2023-01-01",
                       "--as-of", "2026-12-25", "--output", "out"])
    """
    parser = _parser()
    args = parser.parse_args(argv)
    if args.telemetry == "otlp" and not args.otlp_endpoint:
        parser.error("--telemetry otlp requires --otlp-endpoint")
    if args.otlp_endpoint and args.telemetry != "otlp":
        parser.error("--otlp-endpoint requires --telemetry otlp")
    if args.service_test_root and args.telemetry == "local":
        parser.error("--service-test-root requires shared or otlp telemetry")
    run_id = uuid4().hex
    try:
        with _log_context(args, run_id) as logger:
            if args.service_test_root:
                logger.warning("Diagnostic shared source; gitlink not verified",
                               extra={"operation": "telemetry", "outcome": "diagnostic"})
            status = _execute(args, logger)
            if status:
                raise _RunFailed(status)
        return 0
    except _RunFailed as failure:
        return failure.status
    except (ImportError, ValueError, OSError) as error:
        handler = LocalJsonHandler(
            LogContext(run_id, args.environment, args.provider, args.initiator)
        )
        record = logging.LogRecord(LOGGER_NAME, logging.ERROR, "", 0,
                                   "Telemetry initialization failed", (), None)
        record.operation, record.outcome = "telemetry", "error"
        record.reason_code = type(error).__name__
        handler.emit(record)
        handler.close()
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
