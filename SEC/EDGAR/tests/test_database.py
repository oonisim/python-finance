import unittest

from services.database import create_query_service, create_screen_store
from services.interfaces.database import QueryResult


class FakeAthena:
    def __init__(self, state="SUCCEEDED"):
        self.state = state
        self.requests = []
        self.cancelled = False

    def start_query_execution(self, **kwargs):
        self.requests.append(kwargs)
        return {"QueryExecutionId": "fake"}

    def get_query_execution(self, **kwargs):
        return {"QueryExecution": {"Status": {"State": self.state, "StateChangeReason": "fixture"}}}

    def stop_query_execution(self, **kwargs):
        self.cancelled = True

    def get_query_results(self, **kwargs):
        cols = [{"Name": "n"}, {"Name": "value"}]
        if "NextToken" not in kwargs:
            return {"ResultSet": {"ResultSetMetadata": {"ColumnInfo": cols},
                                 "Rows": [{"Data": [{"VarCharValue": "n"}, {"VarCharValue": "value"}]},
                                          {"Data": [{"VarCharValue": "1"}, {}]}]},
                    "NextToken": "more"}
        assert kwargs["NextToken"] == "more"
        return {"ResultSet": {"ResultSetMetadata": {"ColumnInfo": cols},
                              "Rows": [{"Data": [{"VarCharValue": "2"}, {"VarCharValue": "ok"}]}]}}


class DatabaseTest(unittest.TestCase):
    def test_switching_same_read_contract(self):
        sql = "SELECT n, value FROM example ORDER BY n"
        local = create_screen_store("duckdb", path=":memory:")
        local.replace_rows("example", "n INTEGER,value VARCHAR", [(1, None), (2, "ok")])
        remote = create_query_service("athena", client=FakeAthena(), database="test",
                                      workgroup="primary", region_name="ap-southeast-2")
        expected = QueryResult(("n", "value"), (("1", None), ("2", "ok")))
        self.assertEqual(local.query(sql), expected)
        self.assertEqual(remote.query(sql), expected)
        local.close()
        remote.close()

    def test_query_shape_and_capability(self):
        with self.assertRaises(ValueError):
            create_screen_store("athena")
        with self.assertRaises(ValueError):
            create_query_service("unknown")
        service = create_query_service("duckdb", path=":memory:")
        for sql in ("DROP TABLE a", "SELECT 1; SELECT 2", "WITH t AS (SELECT 1) SELECT * FROM t"):
            with self.assertRaises(ValueError):
                service.query(sql)
        service.close()

    def test_rollback(self):
        local = create_screen_store("duckdb", path=":memory:")
        local.replace_rows("example", "n INTEGER", [(1,)])
        with self.assertRaises(RuntimeError):
            with local.transaction():
                local.replace_rows("example", "n INTEGER", [(2,)])
                raise RuntimeError("rollback")
        self.assertEqual(local.query("SELECT n FROM example").rows, (("1",),))
        local.close()

    def test_athena_failed_and_timeout(self):
        failed = create_query_service("athena", client=FakeAthena("FAILED"),
                                      database="test", workgroup="primary")
        with self.assertRaisesRegex(RuntimeError, "FAILED"):
            failed.query("SELECT 1")
        running = FakeAthena("RUNNING")
        svc = create_query_service("athena", client=running, database="test",
                                   workgroup="primary", timeout_seconds=0.001, poll_seconds=0)
        with self.assertRaises(TimeoutError):
            svc.query("SELECT 1")
        self.assertTrue(running.cancelled)
