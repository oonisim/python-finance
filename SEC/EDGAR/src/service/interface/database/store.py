"""Screen snapshot persistence port, independent of SQL and provider SDKs.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| stdlib  | yes      | Immutable snapshot and storage port |

Call Flow
---------
Workflow -> ScreenSnapshot -> ScreenStore.persist -> provider

classDiagram
    ScreenSnapshot *-- Table : nine named tables
    ScreenStore --> ScreenSnapshot : persists

No generic CRUD, schema strings, query engine, or CSV ownership crosses this boundary."""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import date, datetime
from typing import TypeAlias

Scalar: TypeAlias = str | int | float | bool | date | datetime | None


@dataclass(frozen=True)
class Table:
    """Ordered field names and immutable scalar rows of one screening artifact."""

    columns: tuple[str, ...]
    rows: tuple[tuple[Scalar, ...], ...]

    def __post_init__(self) -> None:
        """Reject field ambiguity or structurally malformed rows."""
        if not self.columns or len(set(self.columns)) != len(self.columns):
            raise ValueError("Table fields must be nonempty and unique")
        if any(len(row) != len(self.columns) for row in self.rows):
            raise ValueError("Table row does not match field count")


@dataclass(frozen=True)
class ScreenSnapshot:  # pylint: disable=too-many-instance-attributes
    # Named artifact boundary; nine fixed relations are intentionally explicit.
    """One complete screening result; all named tables persist atomically."""

    reports: Table
    issuer_screen: Table
    verified_screen: Table
    consensus_matches: Table
    growth_candidates: Table
    operating_candidates: Table
    history_quarters: Table
    issuers: Table
    issuer_symbols: Table


class StorageError(RuntimeError):
    """Sanitized snapshot storage failure."""


class ScreenStore(ABC):
    """Persist evaluated snapshots, never compute or own screening policy."""

    @abstractmethod
    def persist(self, snapshot: ScreenSnapshot) -> None:
        """Replace all snapshot artifacts atomically or leave the prior state intact."""

    @abstractmethod
    def close(self) -> None:
        """Release resources owned by this adapter."""
