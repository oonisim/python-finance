"""Small read-query contract; separate local materialization capability."""
from __future__ import annotations

from abc import ABC, abstractmethod
from contextlib import AbstractContextManager
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable


@dataclass(frozen=True)
class QueryResult:
    columns: tuple[str, ...]
    # Native DuckDB scalar values vs Athena's wire strings are normalized to
    # text for this small portable contract; databases may format values differently.
    rows: tuple[tuple[str | None, ...], ...]


class QueryService(ABC):
    @abstractmethod
    def query(self, sql: str) -> QueryResult:
        """Execute a trusted single SELECT; no mutation or cross-dialect SQL promise."""

    @abstractmethod
    def close(self) -> None:
        pass


class ScreenStore(QueryService):
    """Capability for local typed staging and materialized screening views.

    Athena does not implement this capability; it may query already published
    relational tables but is not a transactional local staging database.
    """
    @abstractmethod
    def transaction(self) -> AbstractContextManager:
        pass

    @abstractmethod
    def replace_rows(self, table: str, schema: str, rows: Iterable[tuple]) -> None:
        """Internal application-defined table/schema, parameter-bound row values."""

    @abstractmethod
    def build_screen_views(self) -> None:
        pass

    @abstractmethod
    def export_table(self, table: str, path: Path) -> None:
        pass


def validate_select(sql: str) -> str:
    """Conservative shape check, not a security sandbox or full SQL parser.

    This contract accepts single SELECT only (no leading comments or WITH),
    supplied by the caller as trusted SQL. Use database permissions for isolation.
    """
    sql = sql.strip().removesuffix(";").rstrip()
    if not sql or sql.split(None, 1)[0].upper() != "SELECT" or ";" in sql:
        raise ValueError("query service accepts a trusted single SELECT statement only")
    return sql
