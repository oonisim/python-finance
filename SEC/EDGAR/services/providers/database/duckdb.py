"""DuckDB adapter owns connection, local transactions, typed staging and SQL."""
from contextlib import contextmanager
from pathlib import Path
import re

import duckdb
from services.interfaces.database import QueryResult, ScreenStore, validate_select

_IDENTIFIER = re.compile(r"[a-z][a-z0-9_]*\Z")


def identifier(name: str) -> str:
    if not _IDENTIFIER.fullmatch(name):
        raise ValueError(f"invalid table identifier: {name}")
    return name


class DuckDBProvider(ScreenStore):
    def __init__(self, path: str | Path, *, read_only: bool = False):
        self._connection = duckdb.connect(str(path), read_only=read_only)
        self._connection.execute("SET threads=4")
        self._connection.execute("SET memory_limit='2GB'")
        self._connection.execute("SET TimeZone='UTC'")

    def query(self, sql: str) -> QueryResult:
        sql = validate_select(sql)
        statements = self._connection.extract_statements(sql)
        if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
            raise ValueError("not a single SELECT")
        cursor = self._connection.execute(sql)
        return QueryResult(tuple(d[0] for d in cursor.description),
                           tuple(tuple(None if v is None else str(v) for v in row)
                                 for row in cursor.fetchall()))

    @contextmanager
    def transaction(self):
        self._connection.execute("BEGIN TRANSACTION")
        try:
            yield
            self._connection.execute("COMMIT")
        except BaseException:
            self._connection.execute("ROLLBACK")
            raise

    def replace_rows(self, table, schema, rows):
        table = identifier(table)
        self._connection.execute(f"CREATE OR REPLACE TABLE {table}({schema})")
        sql = None
        batch = []
        for row in rows:
            if sql is None:
                sql = f"INSERT INTO {table} VALUES ({','.join('?' for _ in row)})"
            batch.append(row)
            if len(batch) >= 1000:
                self._connection.executemany(sql, batch)
                batch.clear()
        if batch:
            self._connection.executemany(sql, batch)

    def build_screen_views(self):
        sql = Path(__file__).with_name("duckdb_screen.sql").read_text(encoding="utf-8")
        self._connection.execute(sql)

    def export_table(self, table, path):
        table = identifier(table)
        self._connection.execute(
            f"COPY (SELECT * FROM {table} ORDER BY ALL) TO ? (HEADER, DELIMITER ',')", [str(path)])

    def close(self):
        self._connection.close()
