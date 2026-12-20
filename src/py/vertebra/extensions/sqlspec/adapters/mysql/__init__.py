"""Vertebra MySQL/MariaDB SQLSpec adapter package with PEP 562 lazy attribute loading."""

from typing import TYPE_CHECKING

from vertebra.extensions.sqlspec.adapters import lazy_exports_from_submodules

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.mysql._typing import (
        MySQLAsyncConnectionContext,
        MySQLAsyncSessionContext,
        MySQLConnectionParams,
        MySQLDriverFeatures,
        MySQLPoolParams,
        MySQLSyncConnectionContext,
        MySQLSyncSessionContext,
    )
    from vertebra.extensions.sqlspec.adapters.mysql.config import MySQLAsyncConfig, MySQLSyncConfig
    from vertebra.extensions.sqlspec.adapters.mysql.core import (
        build_connection_config,
        build_statement_config,
        default_statement_config,
        driver_profile,
        map_mysql_exception,
    )
    from vertebra.extensions.sqlspec.adapters.mysql.data_dictionary import (
        MySQLAsyncDataDictionary,
        MySQLSyncDataDictionary,
    )
    from vertebra.extensions.sqlspec.adapters.mysql.driver import MySQLAsyncDriver, MySQLSyncDriver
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
        "._typing": (
            "MySQLAsyncConnectionContext",
            "MySQLAsyncSessionContext",
            "MySQLConnectionParams",
            "MySQLDriverFeatures",
            "MySQLPoolParams",
            "MySQLSyncConnectionContext",
            "MySQLSyncSessionContext",
        ),
        ".config": ("MySQLAsyncConfig", "MySQLSyncConfig"),
        ".core": (
            "build_connection_config",
            "build_statement_config",
            "default_statement_config",
            "driver_profile",
            "map_mysql_exception",
        ),
        ".data_dictionary": ("MySQLAsyncDataDictionary", "MySQLSyncDataDictionary"),
        ".driver": ("MySQLAsyncDriver", "MySQLSyncDriver"),
        ".events": ("MySQLEventQueueStore", "MySQLEventsConfig"),
        ".litestar": ("MySQLLitestarConfig", "MySQLLitestarStore"),
    },
)
