"""Public Athena adapter and explicit configuration."""

from src.service.provider.database.aws.athena.main import AthenaConfig, AthenaProvider

__all__ = ["AthenaConfig", "AthenaProvider"]
