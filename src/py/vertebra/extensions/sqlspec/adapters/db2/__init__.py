"""Vertebra IBM Db2 LUW SQLSpec adapter package with PEP 562 lazy attribute loading."""

from typing import TYPE_CHECKING, Final

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.db2._typing import (
        DB2AsyncConnectionContext,
        DB2AsyncSessionContext,
        DB2ConnectionParams,
        DB2DriverFeatures,
        DB2PoolParams,
        DB2SyncConnectionContext,
        DB2SyncSessionContext,
    )
    from vertebra.extensions.sqlspec.adapters.db2.adk import (
        DB2ADKConfig,
        DB2AsyncADKArtifactStore,
        DB2AsyncADKMemoryStore,
        DB2AsyncADKStore,
        DB2SyncADKArtifactStore,
        DB2SyncADKMemoryStore,
        DB2SyncADKStore,
    )
    from vertebra.extensions.sqlspec.adapters.db2.config import DB2AsyncConfig, DB2SyncConfig
    from vertebra.extensions.sqlspec.adapters.db2.core import (
        build_connection_config,
        build_statement_config,
        default_statement_config,
        driver_profile,
        map_db2_exception,
        quote_db2_identifier,
        split_db2_table_name,
    )
    from vertebra.extensions.sqlspec.adapters.db2.data_dictionary import (
        DB2AsyncDataDictionary,
        DB2SyncDataDictionary,
        Db2VersionInfo,
    )
    from vertebra.extensions.sqlspec.adapters.db2.driver import DB2AsyncDriver, DB2SyncDriver
    from vertebra.extensions.sqlspec.adapters.db2.events import DB2EventQueueStore
    from vertebra.extensions.sqlspec.adapters.db2.litestar import DB2LitestarStore

__all__ = (
    "DB2ADKConfig",
    "DB2AsyncADKArtifactStore",
    "DB2AsyncADKMemoryStore",
    "DB2AsyncADKStore",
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
    "DB2SyncADKArtifactStore",
    "DB2SyncADKMemoryStore",
    "DB2SyncADKStore",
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

_EXPORT_MAP: Final[dict[str, tuple[str, str]]] = {
    "DB2ADKConfig": ("vertebra.extensions.sqlspec.adapters.db2.adk", "DB2ADKConfig"),
    "DB2AsyncADKArtifactStore": ("vertebra.extensions.sqlspec.adapters.db2.adk", "DB2AsyncADKArtifactStore"),
    "DB2AsyncADKMemoryStore": ("vertebra.extensions.sqlspec.adapters.db2.adk", "DB2AsyncADKMemoryStore"),
    "DB2AsyncADKStore": ("vertebra.extensions.sqlspec.adapters.db2.adk", "DB2AsyncADKStore"),
    "DB2AsyncConfig": ("vertebra.extensions.sqlspec.adapters.db2.config", "DB2AsyncConfig"),
    "DB2AsyncConnectionContext": (
        "vertebra.extensions.sqlspec.adapters.db2._typing",
        "DB2AsyncConnectionContext",
    ),
    "DB2AsyncDataDictionary": (
        "vertebra.extensions.sqlspec.adapters.db2.data_dictionary",
        "DB2AsyncDataDictionary",
    ),
    "DB2AsyncDriver": ("vertebra.extensions.sqlspec.adapters.db2.driver", "DB2AsyncDriver"),
    "DB2AsyncSessionContext": (
        "vertebra.extensions.sqlspec.adapters.db2._typing",
        "DB2AsyncSessionContext",
    ),
    "DB2ConnectionParams": ("vertebra.extensions.sqlspec.adapters.db2._typing", "DB2ConnectionParams"),
    "DB2DriverFeatures": ("vertebra.extensions.sqlspec.adapters.db2._typing", "DB2DriverFeatures"),
    "DB2EventQueueStore": ("vertebra.extensions.sqlspec.adapters.db2.events", "DB2EventQueueStore"),
    "DB2LitestarStore": ("vertebra.extensions.sqlspec.adapters.db2.litestar", "DB2LitestarStore"),
    "DB2PoolParams": ("vertebra.extensions.sqlspec.adapters.db2._typing", "DB2PoolParams"),
    "DB2SyncADKArtifactStore": ("vertebra.extensions.sqlspec.adapters.db2.adk", "DB2SyncADKArtifactStore"),
    "DB2SyncADKMemoryStore": ("vertebra.extensions.sqlspec.adapters.db2.adk", "DB2SyncADKMemoryStore"),
    "DB2SyncADKStore": ("vertebra.extensions.sqlspec.adapters.db2.adk", "DB2SyncADKStore"),
    "DB2SyncConfig": ("vertebra.extensions.sqlspec.adapters.db2.config", "DB2SyncConfig"),
    "DB2SyncConnectionContext": (
        "vertebra.extensions.sqlspec.adapters.db2._typing",
        "DB2SyncConnectionContext",
    ),
    "DB2SyncDataDictionary": (
        "vertebra.extensions.sqlspec.adapters.db2.data_dictionary",
        "DB2SyncDataDictionary",
    ),
    "DB2SyncDriver": ("vertebra.extensions.sqlspec.adapters.db2.driver", "DB2SyncDriver"),
    "DB2SyncSessionContext": (
        "vertebra.extensions.sqlspec.adapters.db2._typing",
        "DB2SyncSessionContext",
    ),
    "Db2VersionInfo": ("vertebra.extensions.sqlspec.adapters.db2.data_dictionary", "Db2VersionInfo"),
    "build_connection_config": ("vertebra.extensions.sqlspec.adapters.db2.core", "build_connection_config"),
    "build_statement_config": ("vertebra.extensions.sqlspec.adapters.db2.core", "build_statement_config"),
    "default_statement_config": ("vertebra.extensions.sqlspec.adapters.db2.core", "default_statement_config"),
    "driver_profile": ("vertebra.extensions.sqlspec.adapters.db2.core", "driver_profile"),
    "map_db2_exception": ("vertebra.extensions.sqlspec.adapters.db2.core", "map_db2_exception"),
    "quote_db2_identifier": ("vertebra.extensions.sqlspec.adapters.db2.core", "quote_db2_identifier"),
    "split_db2_table_name": ("vertebra.extensions.sqlspec.adapters.db2.core", "split_db2_table_name"),
}


__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
