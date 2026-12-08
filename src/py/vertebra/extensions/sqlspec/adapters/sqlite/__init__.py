"""Vertebra SQLite SQLSpec adapter package with PEP 562 lazy attribute loading."""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.sqlite._typing import (
        SQLiteAsyncConnectionContext,
        SQLiteAsyncSessionContext,
        SQLiteConnectionParams,
        SQLiteDriverFeatures,
        SQLitePoolParams,
        SQLiteSyncConnectionContext,
        SQLiteSyncSessionContext,
    )
    from vertebra.extensions.sqlspec.adapters.sqlite.adk import (
        SQLiteADKConfig,
        SQLiteAsyncADKArtifactStore,
        SQLiteAsyncADKMemoryStore,
        SQLiteAsyncADKStore,
        SQLiteSyncADKArtifactStore,
        SQLiteSyncADKMemoryStore,
        SQLiteSyncADKStore,
    )
    from vertebra.extensions.sqlspec.adapters.sqlite.config import SQLiteAsyncConfig, SQLiteSyncConfig
    from vertebra.extensions.sqlspec.adapters.sqlite.core import (
        build_connection_config,
        datetime_to_julian,
        default_statement_config,
        driver_profile,
        julian_to_datetime,
    )
    from vertebra.extensions.sqlspec.adapters.sqlite.data_dictionary import (
        SQLiteAsyncDataDictionary,
        SQLiteSyncDataDictionary,
    )
    from vertebra.extensions.sqlspec.adapters.sqlite.driver import SQLiteAsyncDriver, SQLiteSyncDriver
    from vertebra.extensions.sqlspec.adapters.sqlite.events import SQLiteEventQueueStore, SQLiteEventsConfig
    from vertebra.extensions.sqlspec.adapters.sqlite.litestar import SQLiteLitestarConfig, SQLiteLitestarStore

__all__ = (
    "SQLiteADKConfig",
    "SQLiteAsyncADKArtifactStore",
    "SQLiteAsyncADKMemoryStore",
    "SQLiteAsyncADKStore",
    "SQLiteAsyncConfig",
    "SQLiteAsyncConnectionContext",
    "SQLiteAsyncDataDictionary",
    "SQLiteAsyncDriver",
    "SQLiteAsyncSessionContext",
    "SQLiteConnectionParams",
    "SQLiteDriverFeatures",
    "SQLiteEventQueueStore",
    "SQLiteEventsConfig",
    "SQLiteLitestarConfig",
    "SQLiteLitestarStore",
    "SQLitePoolParams",
    "SQLiteSyncADKArtifactStore",
    "SQLiteSyncADKMemoryStore",
    "SQLiteSyncADKStore",
    "SQLiteSyncConfig",
    "SQLiteSyncConnectionContext",
    "SQLiteSyncDataDictionary",
    "SQLiteSyncDriver",
    "SQLiteSyncSessionContext",
    "build_connection_config",
    "datetime_to_julian",
    "default_statement_config",
    "driver_profile",
    "julian_to_datetime",
)

_EXPORT_MAP: Final[dict[str, tuple[str, str]]] = {
    "SQLiteADKConfig": ("vertebra.extensions.sqlspec.adapters.sqlite.adk", "SQLiteADKConfig"),
    "SQLiteAsyncADKArtifactStore": ("vertebra.extensions.sqlspec.adapters.sqlite.adk", "SQLiteAsyncADKArtifactStore"),
    "SQLiteAsyncADKMemoryStore": ("vertebra.extensions.sqlspec.adapters.sqlite.adk", "SQLiteAsyncADKMemoryStore"),
    "SQLiteAsyncADKStore": ("vertebra.extensions.sqlspec.adapters.sqlite.adk", "SQLiteAsyncADKStore"),
    "SQLiteAsyncConfig": ("vertebra.extensions.sqlspec.adapters.sqlite.config", "SQLiteAsyncConfig"),
    "SQLiteAsyncConnectionContext": (
        "vertebra.extensions.sqlspec.adapters.sqlite._typing",
        "SQLiteAsyncConnectionContext",
    ),
    "SQLiteAsyncDataDictionary": (
        "vertebra.extensions.sqlspec.adapters.sqlite.data_dictionary",
        "SQLiteAsyncDataDictionary",
    ),
    "SQLiteAsyncDriver": ("vertebra.extensions.sqlspec.adapters.sqlite.driver", "SQLiteAsyncDriver"),
    "SQLiteAsyncSessionContext": (
        "vertebra.extensions.sqlspec.adapters.sqlite._typing",
        "SQLiteAsyncSessionContext",
    ),
    "SQLiteConnectionParams": ("vertebra.extensions.sqlspec.adapters.sqlite._typing", "SQLiteConnectionParams"),
    "SQLiteDriverFeatures": ("vertebra.extensions.sqlspec.adapters.sqlite._typing", "SQLiteDriverFeatures"),
    "SQLiteEventQueueStore": ("vertebra.extensions.sqlspec.adapters.sqlite.events", "SQLiteEventQueueStore"),
    "SQLiteEventsConfig": ("vertebra.extensions.sqlspec.adapters.sqlite.events", "SQLiteEventsConfig"),
    "SQLiteLitestarConfig": ("vertebra.extensions.sqlspec.adapters.sqlite.litestar", "SQLiteLitestarConfig"),
    "SQLiteLitestarStore": ("vertebra.extensions.sqlspec.adapters.sqlite.litestar", "SQLiteLitestarStore"),
    "SQLitePoolParams": ("vertebra.extensions.sqlspec.adapters.sqlite._typing", "SQLitePoolParams"),
    "SQLiteSyncADKArtifactStore": ("vertebra.extensions.sqlspec.adapters.sqlite.adk", "SQLiteSyncADKArtifactStore"),
    "SQLiteSyncADKMemoryStore": ("vertebra.extensions.sqlspec.adapters.sqlite.adk", "SQLiteSyncADKMemoryStore"),
    "SQLiteSyncADKStore": ("vertebra.extensions.sqlspec.adapters.sqlite.adk", "SQLiteSyncADKStore"),
    "SQLiteSyncConfig": ("vertebra.extensions.sqlspec.adapters.sqlite.config", "SQLiteSyncConfig"),
    "SQLiteSyncConnectionContext": (
        "vertebra.extensions.sqlspec.adapters.sqlite._typing",
        "SQLiteSyncConnectionContext",
    ),
    "SQLiteSyncDataDictionary": (
        "vertebra.extensions.sqlspec.adapters.sqlite.data_dictionary",
        "SQLiteSyncDataDictionary",
    ),
    "SQLiteSyncDriver": ("vertebra.extensions.sqlspec.adapters.sqlite.driver", "SQLiteSyncDriver"),
    "SQLiteSyncSessionContext": (
        "vertebra.extensions.sqlspec.adapters.sqlite._typing",
        "SQLiteSyncSessionContext",
    ),
    "build_connection_config": ("vertebra.extensions.sqlspec.adapters.sqlite.core", "build_connection_config"),
    "datetime_to_julian": ("vertebra.extensions.sqlspec.adapters.sqlite.core", "datetime_to_julian"),
    "default_statement_config": ("vertebra.extensions.sqlspec.adapters.sqlite.core", "default_statement_config"),
    "driver_profile": ("vertebra.extensions.sqlspec.adapters.sqlite.core", "driver_profile"),
    "julian_to_datetime": ("vertebra.extensions.sqlspec.adapters.sqlite.core", "julian_to_datetime"),
}


__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
