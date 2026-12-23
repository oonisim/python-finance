"""Contracts shared by query providers, and local atomic snapshot persistence."""

import unittest
from dataclasses import fields, replace
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from src.service.database import create_query_service, create_screen_store
from src.service.interface.database import QueryError, QueryResult
from src.service.interface.database.store import ScreenSnapshot, Table

Response = dict[str, Any]


class FakeAthena:
    """Deterministic fake client; no AWS connection or incurred costs."""

    def __init__(self, state: str = "SUCCEEDED", repeat_token: bool = False) -> None:
        self.state = state
        self.repeat_token = repeat_token
        self.requests: list[Response] = []
        self.cancelled = False

    def start_query_execution(self, **kwargs: Any) -> Response:
        self.requests.append(kwargs)
        return {"QueryExecutionId": "fake"}

    def get_query_execution(self, **kwargs: Any) -> Response:
        return {"QueryExecution": {"Status": {"State": self.state, "StateChangeReason": "private"}}}

    def stop_query_execution(self, **kwargs: Any) -> Response:
        self.cancelled = True
        return {}

    def get_query_results(self, **kwargs: Any) -> Response:
        columns = [{"Name": "cik"}, {"Name": "name"}]
        if "NextToken" not in kwargs:
            return {
                "ResultSet": {
                    "ResultSetMetadata": {"ColumnInfo": columns},
                    "Rows": [
                        {"Data": [{"VarCharValue": "cik"}, {"VarCharValue": "name"}]},
                        {"Data": [{"VarCharValue": "1"}, {}]},
                    ],
                },
                "NextToken": "more",
            }
        response = {
            "ResultSet": {
                "ResultSetMetadata": {"ColumnInfo": columns},
                "Rows": [{"Data": [{"VarCharValue": "2"}, {"VarCharValue": "ok"}]}],
            }
        }
        if self.repeat_token:
            response["NextToken"] = "more"
        return response


def fixture_snapshot() -> ScreenSnapshot:
    """Construct the minimal snapshot shape shared by adapter tests."""
    table = Table(("cik", "name"), ((1, None), (2, "ok")))
    return ScreenSnapshot(**{field.name: table for field in fields(ScreenSnapshot)})


class DatabaseTest(unittest.TestCase):
    """Provider switching, isolation and atomicity tests."""

    def setUp(self) -> None:
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "screen.duckdb"
        local = create_screen_store("duckdb", path=self.path)
        local.persist(fixture_snapshot())
        local.close()

    def test_switching_same_read_contract(self) -> None:
        sql = "SELECT cik, name FROM issuers ORDER BY cik"
        local = create_query_service("duckdb", path=self.path)
        remote = create_query_service(
            "athena",
            client=FakeAthena(),
            database="test",
            workgroup="primary",
            region_name="ap-southeast-2",
        )
        expected = QueryResult(("cik", "name"), (("1", None), ("2", "ok")))
        self.assertEqual(local.query(sql), expected)
        self.assertEqual(remote.query(sql), expected)
        local.close()
        remote.close()

    def test_query_shape_and_capability(self) -> None:
        with self.assertRaises(ValueError):
            create_screen_store("athena", path=self.path)
        with self.assertRaises(ValueError):
            create_query_service("unknown")
        with self.assertRaisesRegex(ValueError, "explicitly injected scoped client"):
            create_query_service("athena", database="test", workgroup="primary")
        service = create_query_service("duckdb", path=self.path)
        for sql in (
            "DROP TABLE issuers",
            "SELECT 1; SELECT 2",
            "WITH t AS (SELECT 1) SELECT * FROM t",
        ):
            with self.assertRaises(ValueError):
                service.query(sql)
        service.close()

    def test_external_file_access_blocked(self) -> None:
        """A trusted SELECT still must not open unrelated local files."""
        target = Path(self.directory.name) / "unrelated.csv"
        target.write_text("secret\nnot_for_database\n", encoding="utf-8")
        service = create_query_service("duckdb", path=self.path)
        with self.assertRaises(QueryError):
            service.query(f"SELECT * FROM read_csv('{target}')")
        service.close()

    def test_atomic_snapshot_rollback(self) -> None:
        local = create_screen_store("duckdb", path=self.path)
        changed = Table(("cik", "name"), ((3, "changed"),))
        invalid = Table(("unknown_field",), (("invalid",),))
        snapshot = replace(fixture_snapshot(), reports=changed, issuer_screen=invalid)
        with self.assertRaises(ValueError):
            local.persist(snapshot)
        local.close()
        service = create_query_service("duckdb", path=self.path)
        self.assertEqual(
            service.query("SELECT cik FROM reports ORDER BY cik").rows,
            (("1",), ("2",)),
        )
        service.close()

    def test_repeatable_persistence_and_empty_schema(self) -> None:
        local = create_screen_store("duckdb", path=self.path)
        empty = Table(("cik", "price_date", "price_usd"), ())
        snapshot = replace(fixture_snapshot(), verified_screen=empty)
        local.persist(snapshot)
        local.persist(snapshot)
        result = replace(
            snapshot, verified_screen=Table(empty.columns, ((1, date(2026, 1, 1), 2.5),))
        )
        local.persist(result)
        local.close()
        service = create_query_service("duckdb", path=self.path)
        value = service.query("SELECT price_date, price_usd FROM verified_screen")
        self.assertEqual(value.rows, (("2026-01-01", "2.5"),))
        service.close()

    def test_athena_failed_and_timeout(self) -> None:
        failed = create_query_service(
            "athena",
            client=FakeAthena("FAILED"),
            database="test",
            workgroup="primary",
        )
        with self.assertRaisesRegex(RuntimeError, "^Athena query FAILED$"):
            failed.query("SELECT 1")
        running = FakeAthena("RUNNING")
        times = iter([0.0, 0.0, 1.0])
        svc = create_query_service(
            "athena",
            client=running,
            database="test",
            workgroup="primary",
            timeout_seconds=0.5,
            poll_seconds=0.1,
            monotonic=lambda: next(times),
            sleep=lambda _: None,
        )
        with self.assertRaises(TimeoutError):
            svc.query("SELECT 1")
        self.assertTrue(running.cancelled)

    def test_athena_pagination_cycle_rejected(self) -> None:
        svc = create_query_service(
            "athena",
            client=FakeAthena(repeat_token=True),
            database="test",
            workgroup="primary",
        )
        with self.assertRaisesRegex(RuntimeError, "repeated a token"):
            svc.query("SELECT 1")

    def test_table_shape_and_unknown_identifier(self) -> None:
        """Malformed contract and invalid field names are rejected."""
        for columns, rows in (
            ((), ()),
            (("cik", "cik"), ()),
            (("cik",), ((1, 2),)),
        ):
            with self.assertRaises(ValueError):
                Table(columns, rows)
        store = create_screen_store("duckdb", path=self.path)
        unsafe = Table(("field;DROP TABLE reports",), ())
        with self.assertRaises(ValueError):
            store.persist(replace(fixture_snapshot(), reports=unsafe))
        store.close()

    def test_athena_config_and_namespace(self) -> None:
        """Explicit namespace, workgroup and result location reach SDK unchanged."""
        client = FakeAthena()
        for options in ({"database": ""}, {"poll_seconds": -1}, {"timeout_seconds": 0}):
            config = {"database": "test", "workgroup": "primary", **options}
            with self.assertRaises(ValueError):
                create_query_service("athena", client=client, **config)
        service = create_query_service(
            "athena",
            client=client,
            database="test",
            workgroup="scoped",
            output_location="s3://example/results/",
        )
        service.query("SELECT 1")
        self.assertEqual(client.requests[0]["QueryExecutionContext"], {"Database": "test"})
        self.assertEqual(client.requests[0]["WorkGroup"], "scoped")
        self.assertEqual(
            client.requests[0]["ResultConfiguration"],
            {"OutputLocation": "s3://example/results/"},
        )

    def test_duckdb_rejects_writable_query_and_missing_path(self) -> None:
        """Read service cannot silently widen its scope or create a database."""
        with self.assertRaises(ValueError):
            create_query_service("duckdb", path=self.path, read_only=False)
        with self.assertRaises(RuntimeError):
            create_query_service("duckdb", path=self.path.with_name("missing.duckdb"))

    def test_storage_conversion_rolls_back(self) -> None:
        """Invalid data fails with sanitized storage error, preserving previous state."""
        store = create_screen_store("duckdb", path=self.path)
        invalid = Table(("cik",), (("private_invalid_value",),))
        with self.assertRaisesRegex(RuntimeError, "^DuckDB snapshot replacement failed$"):
            store.persist(replace(fixture_snapshot(), issuer_symbols=invalid))
        store.close()
        service = create_query_service("duckdb", path=self.path)
        self.assertEqual(
            service.query("SELECT cik FROM issuers ORDER BY cik").rows,
            (("1",), ("2",)),
        )
        service.close()

    def test_athena_unexpected_state_and_sdk_failure(self) -> None:
        """Neither unexpected state nor private SDK error reaches caller raw."""

        class FailedClient(FakeAthena):
            def start_query_execution(self, **kwargs: Any) -> Response:
                raise RuntimeError("private_provider_payload")

        for client, error in (
            (FakeAthena("UNRECOGNIZED"), "Athena returned unknown query state"),
            (FailedClient(), "Athena query failed"),
        ):
            service = create_query_service(
                "athena",
                client=client,
                database="test",
                workgroup="scoped",
            )
            with self.assertRaisesRegex(QueryError, f"^{error}$"):
                service.query("SELECT 1")

    def test_athena_cancel_failure_preserves_timeout(self) -> None:
        """Cancellation exception is sanitized rather than masking query timeout."""

        class Uncancellable(FakeAthena):
            def stop_query_execution(self, **kwargs: Any) -> Response:
                raise RuntimeError("private_provider_payload")

        times = iter([0.0, 1.0])
        service = create_query_service(
            "athena",
            client=Uncancellable("RUNNING"),
            database="test",
            workgroup="scoped",
            timeout_seconds=0.1,
            monotonic=lambda: next(times),
        )
        with self.assertRaisesRegex(TimeoutError, "^Athena query timed out; cancellation failed$"):
            service.query("SELECT 1")

    def test_athena_bad_result_metadata_and_row_width(self) -> None:
        """Unexpected response shape cannot masquerade as valid rows."""

        class BadPage(FakeAthena):
            def __init__(self, wrong_width: bool) -> None:
                super().__init__()
                self.wrong_width = wrong_width

            def get_query_results(self, **kwargs: Any) -> Response:
                page = super().get_query_results(**kwargs)
                if "NextToken" in kwargs:
                    result = page["ResultSet"]
                    if self.wrong_width:
                        result["Rows"][0]["Data"].append({})
                    else:
                        result["ResultSetMetadata"]["ColumnInfo"][0]["Name"] = "unexpected"
                return page

        for wrong_width in (True, False):
            service = create_query_service(
                "athena",
                client=BadPage(wrong_width),
                database="test",
                workgroup="scoped",
            )
            with self.assertRaises(QueryError):
                service.query("SELECT 1")

    def test_query_cli_reads_and_rejects_unscoped_athena(self) -> None:
        """CLI is purposefully local-only; explicit injected client is Python API."""
        from contextlib import redirect_stdout
        from io import StringIO

        from src.service.query_cli import main

        output = StringIO()
        with redirect_stdout(output):
            main(["--provider", "duckdb", "--db", str(self.path), "--sql", "SELECT 1"])
        self.assertIn('"rows": [["1"]]', output.getvalue())
        for args in (
            ["--provider", "athena", "--sql", "SELECT 1"],
            ["--provider", "duckdb", "--sql", "SELECT 1"],
        ):
            with self.assertRaises(SystemExit):
                main(args)
        with self.assertRaises(QueryError):
            main(["--provider", "duckdb", "--db", str(self.path), "--sql", "SELECT unknown"])
