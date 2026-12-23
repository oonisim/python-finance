"""Optional Athena read-query adapter; no live AWS access in tests."""
from __future__ import annotations

import time
from services.interfaces.database import QueryResult, QueryService, validate_select


class AthenaProvider(QueryService):
    def __init__(self, *, client, database: str, workgroup: str,
                 output_location: str | None = None, timeout_seconds: float = 60,
                 poll_seconds: float = 0.5):
        if not database or not workgroup or timeout_seconds <= 0 or poll_seconds < 0:
            raise ValueError("database, workgroup and positive timeout required")
        self._client = client
        self._database = database
        self._workgroup = workgroup
        self._output_location = output_location
        self._timeout = timeout_seconds
        self._poll = poll_seconds

    def query(self, sql: str) -> QueryResult:
        request = {"QueryString": validate_select(sql),
                   "QueryExecutionContext": {"Database": self._database},
                   "WorkGroup": self._workgroup}
        if self._output_location:
            request["ResultConfiguration"] = {"OutputLocation": self._output_location}
        query_id = self._client.start_query_execution(**request)["QueryExecutionId"]
        deadline = time.monotonic() + self._timeout
        while True:
            status = self._client.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]["Status"]
            state = status["State"]
            if state == "SUCCEEDED":
                break
            if state in {"FAILED", "CANCELLED"}:
                raise RuntimeError(f"Athena query {state}: {status.get('StateChangeReason', '')}")
            if time.monotonic() >= deadline:
                try:
                    self._client.stop_query_execution(QueryExecutionId=query_id)
                except Exception as error:
                    raise TimeoutError("Athena query timed out; cancellation failed") from error
                raise TimeoutError("Athena query timed out; cancellation requested")
            time.sleep(min(self._poll, max(0, deadline - time.monotonic())))

        columns = ()
        rows = []
        token = None
        first = True
        while True:
            params = {"QueryExecutionId": query_id, "MaxResults": 1000}
            if token:
                params["NextToken"] = token
            page = self._client.get_query_results(**params)
            result = page["ResultSet"]
            if first:
                columns = tuple(c["Name"] for c in result["ResultSetMetadata"]["ColumnInfo"])
            page_rows = result.get("Rows", [])
            # Athena includes the header once, not once per result page.
            if first and page_rows:
                page_rows = page_rows[1:]
            for row in page_rows:
                values = [d.get("VarCharValue") for d in row.get("Data", [])]
                if len(values) > len(columns):
                    raise RuntimeError("Athena row does not match result metadata")
                rows.append(tuple(values + [None] * (len(columns) - len(values))))
            first = False
            token = page.get("NextToken")
            if not token:
                return QueryResult(columns, tuple(rows))

    def close(self) -> None:
        # Caller may share the injected client; this adapter does not own it.
        pass
