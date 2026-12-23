"""Composition root; only this module selects concrete database adapters.

Dependencies
------------
| Package | Required | Purpose |
|---------|----------|---------|
| duckdb  | optional | Local store and local query selection |
| boto3   | optional | Caller-owned scoped client (not constructed here) |

Call Flow
---------
create_query_service -> DuckDBProvider OR AthenaProvider
create_screen_store -> DuckDBScreenStore

QueryService and ScreenStore are distinct capabilities. Factory selection is
explicit; Athena is a read engine and cannot impersonate local atomic storage."""

from pathlib import Path
from typing import Any

from src.service.interface.database import QueryService
from src.service.interface.database.store import ScreenStore
from src.service.provider.database.aws.athena import AthenaConfig, AthenaProvider
from src.service.provider.database.local.duckdb import DuckDBProvider, DuckDBScreenStore


def create_query_service(provider: str, **config: Any) -> QueryService:
    """Select the read adapter using explicit provider configuration."""
    if provider == "duckdb":
        return DuckDBProvider(**config)
    if provider == "athena":
        # A caller-approved principal is mandatory; no ambient SDK credentials.
        client = config.pop("client", None)
        if client is None:
            raise ValueError("Athena requires an explicitly injected scoped client")
        config.pop("region_name", None)  # Region belongs to the injected client.
        return AthenaProvider(client=client, config=AthenaConfig(**config))
    raise ValueError("Unsupported query provider")


def create_screen_store(provider: str, *, path: str | Path) -> ScreenStore:
    """Select an adapter capable of atomic replacement of a local snapshot."""
    if provider != "duckdb":
        raise ValueError("Provider does not support local snapshot persistence")
    return DuckDBScreenStore(path)
