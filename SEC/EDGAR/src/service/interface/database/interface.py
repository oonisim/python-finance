"""Read-query port: accepts trusted SELECT and returns ordered text/null rows.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| stdlib  | yes      | Port and immutable result |

Call Flow
---------
Caller -> QueryService.query -> QueryResult
       -> QueryService.close

classDiagram
    QueryService --> QueryResult : returns

Callers depend on this standard-library contract. Provider SDKs, SQL dialect
translation, connection discovery and materialization belong outside it."""

from abc import ABC, abstractmethod
from dataclasses import dataclass


@dataclass(frozen=True)
class QueryResult:
    """Ordered columns and rows; providers may format scalar values differently."""

    columns: tuple[str, ...]
    rows: tuple[tuple[str | None, ...], ...]


class QueryError(RuntimeError):
    """Sanitized provider query failure, without provider payload or SQL text."""


class QueryService(ABC):
    """Read trusted SQL without promising dialect or transactional equivalence."""

    @abstractmethod
    def query(self, sql: str) -> QueryResult:
        """Execute a single trusted SELECT and return its result."""

    @abstractmethod
    def close(self) -> None:
        """Release resources owned by this adapter."""


def validate_select(sql: str) -> str:
    """Enforce a conservative trusted SELECT shape, not a security sandbox."""
    statement = sql.strip().removesuffix(";").rstrip()
    if not statement or statement.split(None, 1)[0].upper() != "SELECT" or ";" in statement:
        raise ValueError("Query must be a single trusted SELECT statement")
    return statement
