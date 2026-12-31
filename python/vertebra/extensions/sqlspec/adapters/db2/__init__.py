"""Vertebra IBM Db2 LUW SQLSpec adapter package with PEP 562 lazy attribute loading."""

from typing import TYPE_CHECKING

from vertebra.extensions.sqlspec.adapters import lazy_exports_from_submodules

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.db2.config import (
        DB2AsyncConfig,
        DB2AsyncConnectionContext,
        DB2AsyncSessionContext,
        DB2ConnectionParams,
        DB2DriverFeatures,
        DB2PoolParams,
        DB2SyncConfig,
        DB2SyncConnectionContext,
        DB2SyncSessionContext,
    )
    from vertebra.extensions.sqlspec.adapters.db2.core import (
        build_connection_config,
        build_statement_config,
        default_statement_config,
        driver_profile,
        map_db2_exception,
        quote_db2_identifier,
        split_db2_table_name,
    )
    from vertebra.extensions.sqlspec.adapters.db2.driver import (
        DB2AsyncDataDictionary,
        DB2AsyncDriver,
        DB2SyncDataDictionary,
        DB2SyncDriver,
        Db2VersionInfo,
    )
    from vertebra.extensions.sqlspec.adapters.db2.events import DB2EventQueueStore
    from vertebra.extensions.sqlspec.adapters.db2.litestar import DB2LitestarStore

__all__ = (
    "DB2AsyncConfig",
    "DB2AsyncConnectionContext",
    "DB2AsyncDataDictionary",
    "DB2AsyncDriver",
    "DB2AsyncSessionContext",
    "DB2ConnectionParams",
    "DB2DriverFeatures",
    "DB2EventQueueStore",
    "DB2LitestarStore",
    "DB2PoolParams",
    "DB2SyncConfig",
    "DB2SyncConnectionContext",
    "DB2SyncDataDictionary",
    "DB2SyncDriver",
    "DB2SyncSessionContext",
    "Db2VersionInfo",
    "build_connection_config",
    "build_statement_config",
    "default_statement_config",
    "driver_profile",
    "map_db2_exception",
    "quote_db2_identifier",
    "split_db2_table_name",
)

__getattr__, __dir__ = lazy_exports_from_submodules(
    __name__,
    __all__,
    {
        ".config": (
            "DB2AsyncConfig",
            "DB2AsyncConnectionContext",
            "DB2AsyncSessionContext",
            "DB2ConnectionParams",
            "DB2DriverFeatures",
            "DB2PoolParams",
            "DB2SyncConfig",
            "DB2SyncConnectionContext",
            "DB2SyncSessionContext",
        ),
        ".core": (
            "build_connection_config",
            "build_statement_config",
            "default_statement_config",
            "driver_profile",
            "map_db2_exception",
            "quote_db2_identifier",
            "split_db2_table_name",
        ),
        ".driver": (
            "DB2AsyncDataDictionary",
            "DB2AsyncDriver",
            "DB2SyncDataDictionary",
            "DB2SyncDriver",
            "Db2VersionInfo",
        ),
        ".events": ("DB2EventQueueStore",),
        ".litestar": ("DB2LitestarStore",),
    },
)
