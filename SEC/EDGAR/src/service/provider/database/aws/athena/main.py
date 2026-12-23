"""Athena read-query adapter owns polling, pagination and SDK response parsing.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| stdlib  | yes      | Protocol and injected polling runtime |
| boto3   | optional | Concrete client supplied by composition root |

Call Flow
---------
SELECT -> start -> wait (bounded) -> result pages -> text/null rows

classDiagram
    QueryService <|-- AthenaProvider
    AthenaProvider --> AthenaClient : injected
    AthenaProvider --> AthenaConfig : injected

There is deliberately no Athena implementation of local atomic snapshot storage."""

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol, TypeAlias

from src.service.interface.database.interface import (
    QueryError,
    QueryResult,
    QueryService,
    validate_select,
)

Response: TypeAlias = dict[str, Any]


class AthenaClient(Protocol):
    """Minimal injected SDK operations, bounded at the adapter boundary."""

    def start_query_execution(self, **kwargs: Any) -> Response:
        """Submit one query."""

    def get_query_execution(self, **kwargs: Any) -> Response:
        """Read execution state."""

    def stop_query_execution(self, **kwargs: Any) -> Response:
        """Request cancellation."""

    def get_query_results(self, **kwargs: Any) -> Response:
        """Read one result page."""


@dataclass(frozen=True)
class AthenaConfig:
    """Explicit Athena namespace and bounded polling dependencies."""

    database: str
    workgroup: str
    output_location: str | None = None
    timeout_seconds: float = 60
    poll_seconds: float = 0.5
    monotonic: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep

    def __post_init__(self) -> None:
        """Reject missing namespace or invalid polling settings."""
        if not self.database or not self.workgroup:
            raise ValueError("Database and workgroup required")
        if self.timeout_seconds <= 0 or self.poll_seconds < 0:
            raise ValueError("Positive timeout and nonnegative polling interval required")


class AthenaProvider(QueryService):
    """Read already-published relations using an injected Athena API client."""

    def __init__(self, *, client: AthenaClient, config: AthenaConfig) -> None:
        """Inject a caller-approved scoped client and explicit configuration."""
        self._client = client
        self._config = config

    def query(self, sql: str) -> QueryResult:
        """Submit, wait and collect, translating SDK failures without payload leaks."""
        statement = validate_select(sql)
        try:
            query_id = self._start(statement)
            self._wait(query_id)
            return self._results(query_id)
        except (QueryError, TimeoutError):
            raise
        # SDK exceptions are intentionally opaque at this injected-client boundary.
        except Exception:
            raise QueryError("Athena query failed") from None

    def _start(self, statement: str) -> str:
        """Submit query in the caller-supplied database/workgroup namespace."""
        request: Response = {
            "QueryString": statement,
            "QueryExecutionContext": {"Database": self._config.database},
            "WorkGroup": self._config.workgroup,
        }
        if self._config.output_location:
            request["ResultConfiguration"] = {"OutputLocation": self._config.output_location}
        return self._client.start_query_execution(**request)["QueryExecutionId"]

    def _wait(self, query_id: str) -> None:
        """Bound the polling interval and detect unexpected terminal states."""
        deadline = self._config.monotonic() + self._config.timeout_seconds
        while True:
            execution = self._client.get_query_execution(QueryExecutionId=query_id)
            state = execution["QueryExecution"]["Status"]["State"]
            if state == "SUCCEEDED":
                return
            if state in {"FAILED", "CANCELLED"}:
                raise QueryError(f"Athena query {state}")
            if state not in {"QUEUED", "RUNNING"}:
                raise QueryError("Athena returned unknown query state")
            remaining = deadline - self._config.monotonic()
            if remaining <= 0:
                self._cancel(query_id)
            self._config.sleep(min(self._config.poll_seconds, remaining))

    def _cancel(self, query_id: str) -> None:
        """Attempt cancellation while preserving timeout as the caller error."""
        try:
            self._client.stop_query_execution(QueryExecutionId=query_id)
        # Cancellation has arbitrary SDK failure modes; preserve the timeout contract.
        except Exception:
            raise TimeoutError("Athena query timed out; cancellation failed") from None
        raise TimeoutError("Athena query timed out; cancellation requested")

    def _results(self, query_id: str) -> QueryResult:
        """Collect paginated results, rejecting malformed or looping pagination."""
        columns: tuple[str, ...] = ()
        rows: list[tuple[str | None, ...]] = []
        seen_tokens: set[str] = set()
        token: str | None = None
        while True:
            params: Response = {"QueryExecutionId": query_id, "MaxResults": 1000}
            if token:
                params["NextToken"] = token
            page = self._client.get_query_results(**params)
            result = page["ResultSet"]
            names = tuple(c["Name"] for c in result["ResultSetMetadata"]["ColumnInfo"])
            if token is None:
                columns = names
            elif columns != names:
                raise QueryError("Athena result metadata changed during pagination")
            page_rows = result.get("Rows", [])
            rows.extend(_parse_rows(page_rows[1:] if token is None else page_rows, len(columns)))
            token = page.get("NextToken")
            if not token:
                return QueryResult(columns, tuple(rows))
            if token in seen_tokens:
                raise QueryError("Athena result pagination repeated a token")
            seen_tokens.add(token)

    def close(self) -> None:
        """Leave the caller-owned injected client open."""


def _parse_rows(page_rows: list[Response], width: int) -> list[tuple[str | None, ...]]:
    """Convert Athena's nullable cells to width-preserving text/null rows."""
    rows = []
    for row in page_rows:
        values = [cell.get("VarCharValue") for cell in row.get("Data", [])]
        if len(values) > width:
            raise QueryError("Athena row does not match result metadata")
        rows.append(tuple(values + [None] * (width - len(values))))
    return rows
