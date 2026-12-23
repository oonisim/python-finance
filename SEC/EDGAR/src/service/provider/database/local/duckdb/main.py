"""Local DuckDB adapters; storage and trusted query are separate capabilities.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| stdlib  | yes      | Paths, snapshot field traversal |
| duckdb  | yes      | Embedded relational storage and read access |

Call Flow
---------
ScreenSnapshot -> DuckDBScreenStore.persist -> transaction -> physical tables
trusted SELECT -> DuckDBProvider.query -> parse -> text/null result

classDiagram
    QueryService <|-- DuckDBProvider
    ScreenStore <|-- DuckDBScreenStore

The provider knows neither evidence policy nor screen qualification criteria."""

from dataclasses import fields
from pathlib import Path

import duckdb

from src.service.interface.database.interface import (
    QueryError,
    QueryResult,
    QueryService,
    validate_select,
)
from src.service.interface.database.store import (
    ScreenSnapshot,
    ScreenStore,
    StorageError,
    Table,
)
from src.service.provider.database.local.duckdb.schema import identifier, schema

_BATCH_SIZE: int = 1000


def _connect(path: str | Path, *, read_only: bool) -> duckdb.DuckDBPyConnection:
    """Open a scoped database, with engine external access and extensions disabled."""
    try:
        connection = duckdb.connect(
            str(path),
            read_only=read_only,
            config={
                "threads": "4",
                "memory_limit": "2GB",
                "enable_external_access": "false",
                "allow_unsigned_extensions": "false",
            },
        )
    except duckdb.Error:
        raise StorageError("DuckDB connection failed") from None
    try:
        connection.execute("SET TimeZone='UTC'")
        connection.execute("SET lock_configuration=true")
    except duckdb.Error:
        connection.close()
        raise StorageError("DuckDB security configuration failed") from None
    return connection


class DuckDBProvider(QueryService):
    """Execute a trusted SELECT against a scoped read-only local database."""

    def __init__(self, path: str | Path, *, read_only: bool = True) -> None:
        """Inject database path; prohibit writable query connections."""
        if not read_only:
            raise ValueError("Query adapter requires read-only connection")
        self._connection = _connect(path, read_only=True)

    def query(self, sql: str) -> QueryResult:
        """Validate statement shape, execute and normalize returned rows."""
        statement = validate_select(sql)
        try:
            statements = self._connection.extract_statements(statement)
            if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
                raise ValueError("Query must be a single SELECT statement")
            cursor = self._connection.execute(statement)
            columns = tuple(column[0] for column in cursor.description)
            rows = tuple(
                tuple(None if value is None else str(value) for value in row)
                for row in cursor.fetchall()
            )
            return QueryResult(columns, rows)
        except duckdb.Error:
            raise QueryError("DuckDB query failed") from None

    def close(self) -> None:
        """Close the adapter-owned connection."""
        self._connection.close()


class DuckDBScreenStore(ScreenStore):
    """Atomically replace evaluated snapshot tables; no policy or query interface."""

    def __init__(self, path: str | Path) -> None:
        """Open one scoped writable database."""
        self._connection = _connect(path, read_only=False)

    def persist(self, snapshot: ScreenSnapshot) -> None:
        """Commit all named results, or restore the prior state on failure."""
        try:
            self._connection.execute("BEGIN TRANSACTION")
        except duckdb.Error:
            raise StorageError("DuckDB transaction could not start") from None
        try:
            for field in fields(snapshot):
                self._replace_table(field.name, getattr(snapshot, field.name))
            self._connection.execute("COMMIT")
        except BaseException as error:
            try:
                self._connection.execute("ROLLBACK")
            except duckdb.Error:
                raise StorageError("DuckDB rollback failed; database state unconfirmed") from None
            if isinstance(error, duckdb.Error):
                raise StorageError("DuckDB snapshot replacement failed") from None
            raise

    def _replace_table(self, table_name: str, table: Table) -> None:
        """Create provider-owned schema; bind values in bounded batches."""
        name = identifier(table_name)
        self._connection.execute(f"CREATE OR REPLACE TABLE {name}({schema(table.columns)})")
        markers = ",".join("?" for _ in table.columns)
        statement = f"INSERT INTO {name} VALUES ({markers})"
        for start in range(0, len(table.rows), _BATCH_SIZE):
            self._connection.executemany(statement, table.rows[start : start + _BATCH_SIZE])

    def close(self) -> None:
        """Close the adapter-owned connection."""
        self._connection.close()
