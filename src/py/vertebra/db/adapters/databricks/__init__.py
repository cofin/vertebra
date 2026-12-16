"""Pure-Rust Databricks SQL sync and async drivers, token providers, and zero-copy Arrow cursors."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.db.adapters.databricks.auth import DatabricksTokenProvider
    from vertebra.db.adapters.databricks.config import DATABRICKS_DIALECT_TAG, DatabricksConfig
    from vertebra.db.adapters.databricks.core import DatabricksCore
    from vertebra.db.adapters.databricks.driver import AsyncDatabricksDriver, SyncDatabricksDriver
    from vertebra.db.adapters.databricks.pipeline import AsyncDatabricksPipeline, SyncDatabricksPipeline

__all__ = (
    "DATABRICKS_DIALECT_TAG",
    "AsyncDatabricksDriver",
    "AsyncDatabricksPipeline",
    "DatabricksConfig",
    "DatabricksCore",
    "DatabricksTokenProvider",
    "SyncDatabricksDriver",
    "SyncDatabricksPipeline",
)

__lazy_modules__ = [
    "vertebra.db.adapters.databricks.auth",
    "vertebra.db.adapters.databricks.config",
    "vertebra.db.adapters.databricks.core",
    "vertebra.db.adapters.databricks.driver",
    "vertebra.db.adapters.databricks.pipeline",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "DATABRICKS_DIALECT_TAG": ("vertebra.db.adapters.databricks.config", "DATABRICKS_DIALECT_TAG"),
    "AsyncDatabricksDriver": ("vertebra.db.adapters.databricks.driver", "AsyncDatabricksDriver"),
    "AsyncDatabricksPipeline": ("vertebra.db.adapters.databricks.pipeline", "AsyncDatabricksPipeline"),
    "DatabricksConfig": ("vertebra.db.adapters.databricks.config", "DatabricksConfig"),
    "DatabricksCore": ("vertebra.db.adapters.databricks.core", "DatabricksCore"),
    "DatabricksTokenProvider": ("vertebra.db.adapters.databricks.auth", "DatabricksTokenProvider"),
    "SyncDatabricksDriver": ("vertebra.db.adapters.databricks.driver", "SyncDatabricksDriver"),
    "SyncDatabricksPipeline": ("vertebra.db.adapters.databricks.pipeline", "SyncDatabricksPipeline"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
