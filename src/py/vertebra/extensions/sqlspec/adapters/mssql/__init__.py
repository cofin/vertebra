"""Vertebra SQL Server (MSSQL) SQLSpec adapter package with PEP 562 lazy attribute loading."""

from typing import TYPE_CHECKING

from vertebra.extensions.sqlspec.adapters import lazy_exports_from_submodules

if TYPE_CHECKING:
    from vertebra.db.cloud import AzureEntraTokenProvider
    from vertebra.extensions.sqlspec.adapters.mssql._typing import (
        MSSQLAsyncConnectionContext,
        MSSQLAsyncSessionContext,
        MSSQLConnectionParams,
        MSSQLDriverFeatures,
        MSSQLPoolParams,
        MSSQLSyncConnectionContext,
        MSSQLSyncSessionContext,
    )
    from vertebra.extensions.sqlspec.adapters.mssql.config import MSSQLAsyncConfig, MSSQLSyncConfig
    from vertebra.extensions.sqlspec.adapters.mssql.core import (
        build_connection_config,
        build_statement_config,
        default_statement_config,
        driver_profile,
        map_mssql_exception,
        rewrite_mssql_placeholders,
    )
    from vertebra.extensions.sqlspec.adapters.mssql.data_dictionary import (
        MSSQLAsyncDataDictionary,
        MSSQLSyncDataDictionary,
    )
    from vertebra.extensions.sqlspec.adapters.mssql.driver import MSSQLAsyncDriver, MSSQLSyncDriver
    from vertebra.extensions.sqlspec.adapters.mssql.events import MSSQLEventQueueStore
    from vertebra.extensions.sqlspec.adapters.mssql.litestar import MSSQLLitestarStore

__all__ = (
    "AzureEntraTokenProvider",
    "MSSQLAsyncConfig",
    "MSSQLAsyncConnectionContext",
    "MSSQLAsyncDataDictionary",
    "MSSQLAsyncDriver",
    "MSSQLAsyncSessionContext",
    "MSSQLConnectionParams",
    "MSSQLDriverFeatures",
    "MSSQLEventQueueStore",
    "MSSQLLitestarStore",
    "MSSQLPoolParams",
    "MSSQLSyncConfig",
    "MSSQLSyncConnectionContext",
    "MSSQLSyncDataDictionary",
    "MSSQLSyncDriver",
    "MSSQLSyncSessionContext",
    "build_connection_config",
    "build_statement_config",
    "default_statement_config",
    "driver_profile",
    "map_mssql_exception",
    "rewrite_mssql_placeholders",
)

__getattr__, __dir__ = lazy_exports_from_submodules(
    __name__,
    __all__,
    {
        "vertebra.db.cloud": ("AzureEntraTokenProvider",),
        "._typing": (
            "MSSQLAsyncConnectionContext",
            "MSSQLAsyncSessionContext",
            "MSSQLConnectionParams",
            "MSSQLDriverFeatures",
            "MSSQLPoolParams",
            "MSSQLSyncConnectionContext",
            "MSSQLSyncSessionContext",
        ),
        ".config": ("MSSQLAsyncConfig", "MSSQLSyncConfig"),
        ".core": (
            "build_connection_config",
            "build_statement_config",
            "default_statement_config",
            "driver_profile",
            "map_mssql_exception",
            "rewrite_mssql_placeholders",
        ),
        ".data_dictionary": ("MSSQLAsyncDataDictionary", "MSSQLSyncDataDictionary"),
        ".driver": ("MSSQLAsyncDriver", "MSSQLSyncDriver"),
        ".events": ("MSSQLEventQueueStore",),
        ".litestar": ("MSSQLLitestarStore",),
    },
)
