"""Vertebra SAP ASE / Sybase SQLSpec adapter package with PEP 562 lazy attribute loading."""

from typing import TYPE_CHECKING

from vertebra.extensions.sqlspec.adapters import lazy_exports_from_submodules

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

__getattr__, __dir__ = lazy_exports_from_submodules(
    __name__,
    __all__,
    {
        "._typing": (
            "SybaseAsyncConnectionContext",
            "SybaseAsyncSessionContext",
            "SybaseConnectionParams",
            "SybaseDriverFeatures",
            "SybasePoolParams",
            "SybaseSyncConnectionContext",
            "SybaseSyncSessionContext",
        ),
        ".config": ("SybaseAsyncConfig", "SybaseSyncConfig"),
        ".core": (
            "build_connection_config",
            "build_statement_config",
            "default_statement_config",
            "driver_profile",
            "map_sybase_exception",
            "quote_bracket_identifier",
            "rewrite_sybase_placeholders",
            "split_schema_and_table",
        ),
        ".data_dictionary": ("SybaseAsyncDataDictionary", "SybaseSyncDataDictionary", "SybaseVersionInfo"),
        ".driver": ("SybaseAsyncDriver", "SybaseSyncDriver"),
        ".events": ("SybaseEventQueueStore",),
        ".litestar": ("SybaseLitestarStore",),
    },
)
