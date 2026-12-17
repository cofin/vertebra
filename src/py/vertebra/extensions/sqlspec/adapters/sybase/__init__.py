"""Vertebra SAP ASE / Sybase SQLSpec adapter package with PEP 562 lazy attribute loading."""

from typing import TYPE_CHECKING, Final

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.sybase._typing import (
        SybaseAsyncConnectionContext,
        SybaseAsyncSessionContext,
        SybaseConnectionParams,
        SybaseDriverFeatures,
        SybasePoolParams,
        SybaseSyncConnectionContext,
        SybaseSyncSessionContext,
    )
    from vertebra.extensions.sqlspec.adapters.sybase.adk import (
        SybaseADKConfig,
        SybaseAsyncADKArtifactStore,
        SybaseAsyncADKMemoryStore,
        SybaseAsyncADKStore,
        SybaseSyncADKArtifactStore,
        SybaseSyncADKMemoryStore,
        SybaseSyncADKStore,
    )
    from vertebra.extensions.sqlspec.adapters.sybase.config import SybaseAsyncConfig, SybaseSyncConfig
    from vertebra.extensions.sqlspec.adapters.sybase.core import (
        build_connection_config,
        build_statement_config,
        default_statement_config,
        driver_profile,
        map_sybase_exception,
        quote_bracket_identifier,
        rewrite_sybase_placeholders,
        split_schema_and_table,
    )
    from vertebra.extensions.sqlspec.adapters.sybase.data_dictionary import (
        SybaseAsyncDataDictionary,
        SybaseSyncDataDictionary,
        SybaseVersionInfo,
    )
    from vertebra.extensions.sqlspec.adapters.sybase.driver import SybaseAsyncDriver, SybaseSyncDriver
    from vertebra.extensions.sqlspec.adapters.sybase.events import SybaseEventQueueStore
    from vertebra.extensions.sqlspec.adapters.sybase.litestar import SybaseLitestarStore

__all__ = (
    "SybaseADKConfig",
    "SybaseAsyncADKArtifactStore",
    "SybaseAsyncADKMemoryStore",
    "SybaseAsyncADKStore",
    "SybaseAsyncConfig",
    "SybaseAsyncConnectionContext",
    "SybaseAsyncDataDictionary",
    "SybaseAsyncDriver",
    "SybaseAsyncSessionContext",
    "SybaseConnectionParams",
    "SybaseDriverFeatures",
    "SybaseEventQueueStore",
    "SybaseLitestarStore",
    "SybasePoolParams",
    "SybaseSyncADKArtifactStore",
    "SybaseSyncADKMemoryStore",
    "SybaseSyncADKStore",
    "SybaseSyncConfig",
    "SybaseSyncConnectionContext",
    "SybaseSyncDataDictionary",
    "SybaseSyncDriver",
    "SybaseSyncSessionContext",
    "SybaseVersionInfo",
    "build_connection_config",
    "build_statement_config",
    "default_statement_config",
    "driver_profile",
    "map_sybase_exception",
    "quote_bracket_identifier",
    "rewrite_sybase_placeholders",
    "split_schema_and_table",
)

_EXPORT_MAP: Final[dict[str, tuple[str, str]]] = {
    "SybaseADKConfig": ("vertebra.extensions.sqlspec.adapters.sybase.adk", "SybaseADKConfig"),
    "SybaseAsyncADKArtifactStore": ("vertebra.extensions.sqlspec.adapters.sybase.adk", "SybaseAsyncADKArtifactStore"),
    "SybaseAsyncADKMemoryStore": ("vertebra.extensions.sqlspec.adapters.sybase.adk", "SybaseAsyncADKMemoryStore"),
    "SybaseAsyncADKStore": ("vertebra.extensions.sqlspec.adapters.sybase.adk", "SybaseAsyncADKStore"),
    "SybaseAsyncConfig": ("vertebra.extensions.sqlspec.adapters.sybase.config", "SybaseAsyncConfig"),
    "SybaseAsyncConnectionContext": (
        "vertebra.extensions.sqlspec.adapters.sybase._typing",
        "SybaseAsyncConnectionContext",
    ),
    "SybaseAsyncDataDictionary": (
        "vertebra.extensions.sqlspec.adapters.sybase.data_dictionary",
        "SybaseAsyncDataDictionary",
    ),
    "SybaseAsyncDriver": ("vertebra.extensions.sqlspec.adapters.sybase.driver", "SybaseAsyncDriver"),
    "SybaseAsyncSessionContext": (
        "vertebra.extensions.sqlspec.adapters.sybase._typing",
        "SybaseAsyncSessionContext",
    ),
    "SybaseConnectionParams": ("vertebra.extensions.sqlspec.adapters.sybase._typing", "SybaseConnectionParams"),
    "SybaseDriverFeatures": ("vertebra.extensions.sqlspec.adapters.sybase._typing", "SybaseDriverFeatures"),
    "SybaseEventQueueStore": ("vertebra.extensions.sqlspec.adapters.sybase.events", "SybaseEventQueueStore"),
    "SybaseLitestarStore": ("vertebra.extensions.sqlspec.adapters.sybase.litestar", "SybaseLitestarStore"),
    "SybasePoolParams": ("vertebra.extensions.sqlspec.adapters.sybase._typing", "SybasePoolParams"),
    "SybaseSyncADKArtifactStore": ("vertebra.extensions.sqlspec.adapters.sybase.adk", "SybaseSyncADKArtifactStore"),
    "SybaseSyncADKMemoryStore": ("vertebra.extensions.sqlspec.adapters.sybase.adk", "SybaseSyncADKMemoryStore"),
    "SybaseSyncADKStore": ("vertebra.extensions.sqlspec.adapters.sybase.adk", "SybaseSyncADKStore"),
    "SybaseSyncConfig": ("vertebra.extensions.sqlspec.adapters.sybase.config", "SybaseSyncConfig"),
    "SybaseSyncConnectionContext": (
        "vertebra.extensions.sqlspec.adapters.sybase._typing",
        "SybaseSyncConnectionContext",
    ),
    "SybaseSyncDataDictionary": (
        "vertebra.extensions.sqlspec.adapters.sybase.data_dictionary",
        "SybaseSyncDataDictionary",
    ),
    "SybaseSyncDriver": ("vertebra.extensions.sqlspec.adapters.sybase.driver", "SybaseSyncDriver"),
    "SybaseSyncSessionContext": (
        "vertebra.extensions.sqlspec.adapters.sybase._typing",
        "SybaseSyncSessionContext",
    ),
    "SybaseVersionInfo": ("vertebra.extensions.sqlspec.adapters.sybase.data_dictionary", "SybaseVersionInfo"),
    "build_connection_config": ("vertebra.extensions.sqlspec.adapters.sybase.core", "build_connection_config"),
    "build_statement_config": ("vertebra.extensions.sqlspec.adapters.sybase.core", "build_statement_config"),
    "default_statement_config": ("vertebra.extensions.sqlspec.adapters.sybase.core", "default_statement_config"),
    "driver_profile": ("vertebra.extensions.sqlspec.adapters.sybase.core", "driver_profile"),
    "map_sybase_exception": ("vertebra.extensions.sqlspec.adapters.sybase.core", "map_sybase_exception"),
    "quote_bracket_identifier": ("vertebra.extensions.sqlspec.adapters.sybase.core", "quote_bracket_identifier"),
    "rewrite_sybase_placeholders": ("vertebra.extensions.sqlspec.adapters.sybase.core", "rewrite_sybase_placeholders"),
    "split_schema_and_table": ("vertebra.extensions.sqlspec.adapters.sybase.core", "split_schema_and_table"),
}


__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
