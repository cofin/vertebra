"""Vertebra Databricks SQL SQLSpec adapter package with PEP 562 lazy attribute loading."""

from typing import TYPE_CHECKING

from vertebra.extensions.sqlspec.adapters import lazy_exports_from_submodules

if TYPE_CHECKING:
    from vertebra.db.adapters.databricks.auth import DatabricksTokenProvider
    from vertebra.extensions.sqlspec.adapters.databricks._typing import (
        DatabricksAsyncConnectionContext,
        DatabricksAsyncSessionContext,
        DatabricksConnectionParams,
        DatabricksDriverFeatures,
        DatabricksPoolParams,
        DatabricksSyncConnectionContext,
        DatabricksSyncSessionContext,
    )
    from vertebra.extensions.sqlspec.adapters.databricks.config import DatabricksAsyncConfig, DatabricksSyncConfig
    from vertebra.extensions.sqlspec.adapters.databricks.core import (
        build_connection_config,
        build_statement_config,
        databricks_ensure_utc,
        databricks_row_value,
        default_statement_config,
        driver_profile,
        is_databricks_table_missing,
        map_databricks_exception,
        qualify_databricks_table,
        quote_databricks_identifier,
        split_databricks_table_name,
    )
    from vertebra.extensions.sqlspec.adapters.databricks.data_dictionary import (
        DatabricksAsyncDataDictionary,
        DatabricksSyncDataDictionary,
    )
    from vertebra.extensions.sqlspec.adapters.databricks.driver import DatabricksAsyncDriver, DatabricksSyncDriver
    from vertebra.extensions.sqlspec.adapters.databricks.events import DatabricksEventQueueStore
    from vertebra.extensions.sqlspec.adapters.databricks.litestar import DatabricksLitestarStore

__all__ = (
    "DatabricksAsyncConfig",
    "DatabricksAsyncConnectionContext",
    "DatabricksAsyncDataDictionary",
    "DatabricksAsyncDriver",
    "DatabricksAsyncSessionContext",
    "DatabricksConnectionParams",
    "DatabricksDriverFeatures",
    "DatabricksEventQueueStore",
    "DatabricksLitestarStore",
    "DatabricksPoolParams",
    "DatabricksSyncConfig",
    "DatabricksSyncConnectionContext",
    "DatabricksSyncDataDictionary",
    "DatabricksSyncDriver",
    "DatabricksSyncSessionContext",
    "DatabricksTokenProvider",
    "build_connection_config",
    "build_statement_config",
    "databricks_ensure_utc",
    "databricks_row_value",
    "default_statement_config",
    "driver_profile",
    "is_databricks_table_missing",
    "map_databricks_exception",
    "qualify_databricks_table",
    "quote_databricks_identifier",
    "split_databricks_table_name",
)

__getattr__, __dir__ = lazy_exports_from_submodules(
    __name__,
    __all__,
    {
        "vertebra.db.adapters.databricks.auth": ("DatabricksTokenProvider",),
        "._typing": (
            "DatabricksAsyncConnectionContext",
            "DatabricksAsyncSessionContext",
            "DatabricksConnectionParams",
            "DatabricksDriverFeatures",
            "DatabricksPoolParams",
            "DatabricksSyncConnectionContext",
            "DatabricksSyncSessionContext",
        ),
        ".config": ("DatabricksAsyncConfig", "DatabricksSyncConfig"),
        ".core": (
            "build_connection_config",
            "build_statement_config",
            "databricks_ensure_utc",
            "databricks_row_value",
            "default_statement_config",
            "driver_profile",
            "is_databricks_table_missing",
            "map_databricks_exception",
            "qualify_databricks_table",
            "quote_databricks_identifier",
            "split_databricks_table_name",
        ),
        ".data_dictionary": ("DatabricksAsyncDataDictionary", "DatabricksSyncDataDictionary"),
        ".driver": ("DatabricksAsyncDriver", "DatabricksSyncDriver"),
        ".events": ("DatabricksEventQueueStore",),
        ".litestar": ("DatabricksLitestarStore",),
    },
)
