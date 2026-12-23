"""Composition root: select an available database provider from configuration."""
from __future__ import annotations

from services.interfaces.database import QueryService, ScreenStore


def create_query_service(provider: str, **config) -> QueryService:
    if provider == "duckdb":
        from services.providers.database.duckdb import DuckDBProvider
        return DuckDBProvider(**config)
    if provider == "athena":
        from services.providers.database.athena import AthenaProvider
        region = config.pop("region_name", None)
        if "client" not in config:
            # Optional dependency; merely importing or using DuckDB needs no AWS SDK.
            import boto3
            config["client"] = boto3.client("athena", region_name=region)
        return AthenaProvider(**config)
    raise ValueError(f"unsupported database provider: {provider}")


def create_screen_store(provider: str, **config) -> ScreenStore:
    if provider != "duckdb":
        raise ValueError(f"{provider} does not provide local screening materialization")
    return create_query_service(provider, **config)
