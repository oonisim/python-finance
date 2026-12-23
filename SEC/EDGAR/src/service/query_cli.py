"""Operator entry point for expert trusted read-only SQL on configured databases.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| stdlib  | yes      | Argument parsing and result serialization |

Call Flow
---------
main -> parse_args -> create_query_service -> query -> close

The entry point owns operator I/O and configuration, not provider implementation."""

import argparse
import json
import logging
from time import monotonic
from uuid import uuid4

from src.service.database import create_query_service


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    """Parse and validate provider namespace information before construction."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider", choices=["duckdb", "athena"], required=True)
    parser.add_argument("--db", help="DuckDB database file")
    parser.add_argument("--sql", required=True, help="trusted single SELECT statement")
    args = parser.parse_args(argv)
    if args.provider == "duckdb" and not args.db:
        parser.error("--db required for DuckDB")
    if args.provider == "athena":
        parser.error("Athena requires an injected scoped client; use the Python factory")
    return args


def main(argv: list[str] | None = None) -> None:
    """Resolve one provider, query and close its adapter."""
    args = _parse_args(argv)
    service = create_query_service("duckdb", path=args.db, read_only=True)
    run_id = str(uuid4())
    started = monotonic()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        result = service.query(args.sql)
        print(json.dumps({"columns": result.columns, "rows": result.rows}))
        _record_query(run_id, started, "completed")
    except Exception as error:
        _record_query(run_id, started, "failed", type(error).__name__)
        raise
    finally:
        service.close()


def _record_query(
    run_id: str,
    started: float,
    outcome: str,
    category: str | None = None,
) -> None:
    """Emit one structured execution event, never SQL text or provider payload."""
    message = json.dumps(
        {
            "correlation_id": run_id,
            "component": "query_cli",
            "operation": "query",
            "outcome": outcome,
            "duration_seconds": monotonic() - started,
            "error_category": category,
        }
    )
    logger = logging.getLogger(__name__)
    logger.log(logging.ERROR if category else logging.INFO, message)


if __name__ == "__main__":
    main()
