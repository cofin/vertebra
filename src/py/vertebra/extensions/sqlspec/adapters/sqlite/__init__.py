"""Vertebra SQLite SQLSpec adapter package with PEP 562 lazy attribute loading."""

from typing import TYPE_CHECKING

from vertebra.extensions.sqlspec.adapters import lazy_exports_from_submodules

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.sqlite.config import (
        SQLiteAsyncConfig,
        SQLiteAsyncConnectionContext,
        SQLiteAsyncSessionContext,
        SQLiteConnectionParams,
        SQLiteDriverFeatures,
        SQLitePoolParams,
        SQLiteSyncConfig,
        SQLiteSyncConnectionContext,
        SQLiteSyncSessionContext,
    )
    from vertebra.extensions.sqlspec.adapters.sqlite.core import (
        build_connection_config,
        datetime_to_julian,
        default_statement_config,
        driver_profile,
        julian_to_datetime,
    )
    from vertebra.extensions.sqlspec.adapters.sqlite.driver import (
        SQLiteAsyncDataDictionary,
        SQLiteAsyncDriver,
        SQLiteSyncDataDictionary,
        SQLiteSyncDriver,
    )
    from vertebra.extensions.sqlspec.adapters.sqlite.events import SQLiteEventQueueStore, SQLiteEventsConfig
    from vertebra.extensions.sqlspec.adapters.sqlite.litestar import SQLiteLitestarConfig, SQLiteLitestarStore

__all__ = (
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

__getattr__, __dir__ = lazy_exports_from_submodules(
    __name__,
    __all__,
    {
        ".config": (
            "SQLiteAsyncConfig",
            "SQLiteAsyncConnectionContext",
            "SQLiteAsyncSessionContext",
            "SQLiteConnectionParams",
            "SQLiteDriverFeatures",
            "SQLitePoolParams",
            "SQLiteSyncConfig",
            "SQLiteSyncConnectionContext",
            "SQLiteSyncSessionContext",
        ),
        ".core": (
            "build_connection_config",
            "datetime_to_julian",
            "default_statement_config",
            "driver_profile",
            "julian_to_datetime",
        ),
        ".driver": (
            "SQLiteAsyncDataDictionary",
            "SQLiteAsyncDriver",
            "SQLiteSyncDataDictionary",
            "SQLiteSyncDriver",
        ),
        ".events": ("SQLiteEventQueueStore", "SQLiteEventsConfig"),
        ".litestar": ("SQLiteLitestarConfig", "SQLiteLitestarStore"),
    },
)
