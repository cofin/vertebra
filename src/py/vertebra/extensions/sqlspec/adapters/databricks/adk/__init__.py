"""Databricks SQL ADK session, memory, and artifact stores."""

from typing import TYPE_CHECKING, NotRequired

from sqlspec.config import ADKConfig

from vertebra.extensions.sqlspec.adapters.databricks.adk.artifact import (
    DatabricksAsyncADKArtifactStore,
    DatabricksSyncADKArtifactStore,
)
from vertebra.extensions.sqlspec.adapters.databricks.adk.memory import (
    DatabricksAsyncADKMemoryStore,
    DatabricksSyncADKMemoryStore,
)
from vertebra.extensions.sqlspec.adapters.databricks.adk.session import (
    DatabricksAsyncADKStore,
    DatabricksSyncADKStore,
)
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "DatabricksADKConfig",
    "DatabricksAsyncADKArtifactStore",
    "DatabricksAsyncADKMemoryStore",
    "DatabricksAsyncADKStore",
    "DatabricksSyncADKArtifactStore",
    "DatabricksSyncADKMemoryStore",
    "DatabricksSyncADKStore",
)

if not TYPE_CHECKING:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")


class DatabricksADKConfig(ADKConfig, total=False):
    """Typed extension configuration for Databricks ADK stores."""

    artifact_storage_uri: NotRequired[str]
    """Object storage URI used for ADK artifact payloads."""
    memory_retention_days: NotRequired[int]
    """Retention window in days for Databricks ADK memory entries."""
