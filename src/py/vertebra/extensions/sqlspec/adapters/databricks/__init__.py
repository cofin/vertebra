"""Vertebra Databricks SQL SQLSpec adapter package with PEP 562 lazy attribute loading."""

from typing import TYPE_CHECKING, Final

from vertebra.utils.module_loader import lazy_exports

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
    from vertebra.extensions.sqlspec.adapters.databricks.adk import (
        DatabricksADKConfig,
        DatabricksAsyncADKArtifactStore,
        DatabricksAsyncADKMemoryStore,
        DatabricksAsyncADKStore,
        DatabricksSyncADKArtifactStore,
        DatabricksSyncADKMemoryStore,
        DatabricksSyncADKStore,
    )
    from vertebra.extensions.sqlspec.adapters.databricks.config import DatabricksAsyncConfig, DatabricksSyncConfig
    from vertebra.extensions.sqlspec.adapters.databricks.core import (
        build_connection_config,
        build_statement_config,
        databricks_ensure_utc,
        databricks_json_dict,
        databricks_row_value,
        default_statement_config,
        driver_profile,
        is_databricks_table_missing,
        map_databricks_exception,
        qualify_databricks_table,
        quote_databricks_identifier,
        resolve_storage_backend,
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
    "DatabricksADKConfig",
    "DatabricksAsyncADKArtifactStore",
    "DatabricksAsyncADKMemoryStore",
    "DatabricksAsyncADKStore",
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
    "DatabricksSyncADKArtifactStore",
    "DatabricksSyncADKMemoryStore",
    "DatabricksSyncADKStore",
    "DatabricksSyncConfig",
    "DatabricksSyncConnectionContext",
    "DatabricksSyncDataDictionary",
    "DatabricksSyncDriver",
    "DatabricksSyncSessionContext",
    "DatabricksTokenProvider",
    "build_connection_config",
    "build_statement_config",
    "databricks_ensure_utc",
    "databricks_json_dict",
    "databricks_row_value",
    "default_statement_config",
    "driver_profile",
    "is_databricks_table_missing",
    "map_databricks_exception",
    "qualify_databricks_table",
    "quote_databricks_identifier",
    "resolve_storage_backend",
    "split_databricks_table_name",
)

_EXPORT_MAP: Final[dict[str, tuple[str, str]]] = {
    "DatabricksADKConfig": ("vertebra.extensions.sqlspec.adapters.databricks.adk", "DatabricksADKConfig"),
    "DatabricksAsyncADKArtifactStore": (
        "vertebra.extensions.sqlspec.adapters.databricks.adk",
        "DatabricksAsyncADKArtifactStore",
    ),
    "DatabricksAsyncADKMemoryStore": (
        "vertebra.extensions.sqlspec.adapters.databricks.adk",
        "DatabricksAsyncADKMemoryStore",
    ),
    "DatabricksAsyncADKStore": ("vertebra.extensions.sqlspec.adapters.databricks.adk", "DatabricksAsyncADKStore"),
    "DatabricksAsyncConfig": ("vertebra.extensions.sqlspec.adapters.databricks.config", "DatabricksAsyncConfig"),
    "DatabricksAsyncConnectionContext": (
        "vertebra.extensions.sqlspec.adapters.databricks._typing",
        "DatabricksAsyncConnectionContext",
    ),
    "DatabricksAsyncDataDictionary": (
        "vertebra.extensions.sqlspec.adapters.databricks.data_dictionary",
        "DatabricksAsyncDataDictionary",
    ),
    "DatabricksAsyncDriver": ("vertebra.extensions.sqlspec.adapters.databricks.driver", "DatabricksAsyncDriver"),
    "DatabricksAsyncSessionContext": (
        "vertebra.extensions.sqlspec.adapters.databricks._typing",
        "DatabricksAsyncSessionContext",
    ),
    "DatabricksConnectionParams": (
        "vertebra.extensions.sqlspec.adapters.databricks._typing",
        "DatabricksConnectionParams",
    ),
    "DatabricksDriverFeatures": (
        "vertebra.extensions.sqlspec.adapters.databricks._typing",
        "DatabricksDriverFeatures",
    ),
    "DatabricksEventQueueStore": (
        "vertebra.extensions.sqlspec.adapters.databricks.events",
        "DatabricksEventQueueStore",
    ),
    "DatabricksLitestarStore": (
        "vertebra.extensions.sqlspec.adapters.databricks.litestar",
        "DatabricksLitestarStore",
    ),
    "DatabricksPoolParams": ("vertebra.extensions.sqlspec.adapters.databricks._typing", "DatabricksPoolParams"),
    "DatabricksSyncADKArtifactStore": (
        "vertebra.extensions.sqlspec.adapters.databricks.adk",
        "DatabricksSyncADKArtifactStore",
    ),
    "DatabricksSyncADKMemoryStore": (
        "vertebra.extensions.sqlspec.adapters.databricks.adk",
        "DatabricksSyncADKMemoryStore",
    ),
    "DatabricksSyncADKStore": ("vertebra.extensions.sqlspec.adapters.databricks.adk", "DatabricksSyncADKStore"),
    "DatabricksSyncConfig": ("vertebra.extensions.sqlspec.adapters.databricks.config", "DatabricksSyncConfig"),
    "DatabricksSyncConnectionContext": (
        "vertebra.extensions.sqlspec.adapters.databricks._typing",
        "DatabricksSyncConnectionContext",
    ),
    "DatabricksSyncDataDictionary": (
        "vertebra.extensions.sqlspec.adapters.databricks.data_dictionary",
        "DatabricksSyncDataDictionary",
    ),
    "DatabricksSyncDriver": ("vertebra.extensions.sqlspec.adapters.databricks.driver", "DatabricksSyncDriver"),
    "DatabricksSyncSessionContext": (
        "vertebra.extensions.sqlspec.adapters.databricks._typing",
        "DatabricksSyncSessionContext",
    ),
    "DatabricksTokenProvider": ("vertebra.db.adapters.databricks.auth", "DatabricksTokenProvider"),
    "build_connection_config": ("vertebra.extensions.sqlspec.adapters.databricks.core", "build_connection_config"),
    "build_statement_config": ("vertebra.extensions.sqlspec.adapters.databricks.core", "build_statement_config"),
    "databricks_ensure_utc": ("vertebra.extensions.sqlspec.adapters.databricks.core", "databricks_ensure_utc"),
    "databricks_json_dict": ("vertebra.extensions.sqlspec.adapters.databricks.core", "databricks_json_dict"),
    "databricks_row_value": ("vertebra.extensions.sqlspec.adapters.databricks.core", "databricks_row_value"),
    "default_statement_config": ("vertebra.extensions.sqlspec.adapters.databricks.core", "default_statement_config"),
    "driver_profile": ("vertebra.extensions.sqlspec.adapters.databricks.core", "driver_profile"),
    "is_databricks_table_missing": (
        "vertebra.extensions.sqlspec.adapters.databricks.core",
        "is_databricks_table_missing",
    ),
    "map_databricks_exception": ("vertebra.extensions.sqlspec.adapters.databricks.core", "map_databricks_exception"),
    "qualify_databricks_table": ("vertebra.extensions.sqlspec.adapters.databricks.core", "qualify_databricks_table"),
    "quote_databricks_identifier": (
        "vertebra.extensions.sqlspec.adapters.databricks.core",
        "quote_databricks_identifier",
    ),
    "resolve_storage_backend": ("vertebra.extensions.sqlspec.adapters.databricks.core", "resolve_storage_backend"),
    "split_databricks_table_name": (
        "vertebra.extensions.sqlspec.adapters.databricks.core",
        "split_databricks_table_name",
    ),
}


__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
