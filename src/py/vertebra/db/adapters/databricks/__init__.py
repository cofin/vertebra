"""Pure-Rust Databricks SQL sync and async drivers, token providers, and zero-copy Arrow cursors."""

from __future__ import annotations

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.db.adapters.databricks.auth import DatabricksTokenProvider
    from vertebra.db.adapters.databricks.config import DATABRICKS_DIALECT_TAG, DatabricksConfig
    from vertebra.db.adapters.databricks.core import DatabricksCore
    from vertebra.db.adapters.databricks.driver import AsyncDatabricksDriver, SyncDatabricksDriver

__all__ = (
    "DATABRICKS_DIALECT_TAG",
    "AsyncDatabricksDriver",
    "DatabricksConfig",
    "DatabricksCore",
    "DatabricksTokenProvider",
    "SyncDatabricksDriver",
)

__lazy_modules__ = [
    "vertebra.db.adapters.databricks.auth",
    "vertebra.db.adapters.databricks.config",
    "vertebra.db.adapters.databricks.core",
    "vertebra.db.adapters.databricks.driver",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "DATABRICKS_DIALECT_TAG": ("vertebra.db.adapters.databricks.config", "DATABRICKS_DIALECT_TAG"),
    "AsyncDatabricksDriver": ("vertebra.db.adapters.databricks.driver", "AsyncDatabricksDriver"),
    "DatabricksConfig": ("vertebra.db.adapters.databricks.config", "DatabricksConfig"),
    "DatabricksCore": ("vertebra.db.adapters.databricks.core", "DatabricksCore"),
    "DatabricksTokenProvider": ("vertebra.db.adapters.databricks.auth", "DatabricksTokenProvider"),
    "SyncDatabricksDriver": ("vertebra.db.adapters.databricks.driver", "SyncDatabricksDriver"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
