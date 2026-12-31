"""Vertebra MySQL/MariaDB SQLSpec adapter package with PEP 562 lazy attribute loading."""

from typing import TYPE_CHECKING

from vertebra.extensions.sqlspec.adapters import lazy_exports_from_submodules

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.mysql.config import (
        MySQLAsyncConfig,
        MySQLAsyncConnectionContext,
        MySQLAsyncSessionContext,
        MySQLConnectionParams,
        MySQLDriverFeatures,
        MySQLPoolParams,
        MySQLSyncConfig,
        MySQLSyncConnectionContext,
        MySQLSyncSessionContext,
    )
    from vertebra.extensions.sqlspec.adapters.mysql.core import (
        build_connection_config,
        build_statement_config,
        default_statement_config,
        driver_profile,
        map_mysql_exception,
    )
    from vertebra.extensions.sqlspec.adapters.mysql.driver import (
        MySQLAsyncDataDictionary,
        MySQLAsyncDriver,
        MySQLSyncDataDictionary,
        MySQLSyncDriver,
    )
    from vertebra.extensions.sqlspec.adapters.mysql.events import MySQLEventQueueStore, MySQLEventsConfig
    from vertebra.extensions.sqlspec.adapters.mysql.litestar import MySQLLitestarConfig, MySQLLitestarStore

__all__ = (
    "MySQLAsyncConfig",
    "MySQLAsyncConnectionContext",
    "MySQLAsyncDataDictionary",
    "MySQLAsyncDriver",
    "MySQLAsyncSessionContext",
    "MySQLConnectionParams",
    "MySQLDriverFeatures",
    "MySQLEventQueueStore",
    "MySQLEventsConfig",
    "MySQLLitestarConfig",
    "MySQLLitestarStore",
    "MySQLPoolParams",
    "MySQLSyncConfig",
    "MySQLSyncConnectionContext",
    "MySQLSyncDataDictionary",
    "MySQLSyncDriver",
    "MySQLSyncSessionContext",
    "build_connection_config",
    "build_statement_config",
    "default_statement_config",
    "driver_profile",
    "map_mysql_exception",
)

__getattr__, __dir__ = lazy_exports_from_submodules(
    __name__,
    __all__,
    {
        ".config": (
            "MySQLAsyncConfig",
            "MySQLAsyncConnectionContext",
            "MySQLAsyncSessionContext",
            "MySQLConnectionParams",
            "MySQLDriverFeatures",
            "MySQLPoolParams",
            "MySQLSyncConfig",
            "MySQLSyncConnectionContext",
            "MySQLSyncSessionContext",
        ),
        ".core": (
            "build_connection_config",
            "build_statement_config",
            "default_statement_config",
            "driver_profile",
            "map_mysql_exception",
        ),
        ".driver": (
            "MySQLAsyncDataDictionary",
            "MySQLAsyncDriver",
            "MySQLSyncDataDictionary",
            "MySQLSyncDriver",
        ),
        ".events": ("MySQLEventQueueStore", "MySQLEventsConfig"),
        ".litestar": ("MySQLLitestarConfig", "MySQLLitestarStore"),
    },
)
