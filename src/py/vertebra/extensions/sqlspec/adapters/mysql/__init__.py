"""Vertebra MySQL/MariaDB SQLSpec adapter package with PEP 562 lazy attribute loading."""

from typing import TYPE_CHECKING, Final

from vertebra.utils.module_loader import lazy_exports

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

_EXPORT_MAP: Final[dict[str, tuple[str, str]]] = {
    "MySQLAsyncConfig": ("vertebra.extensions.sqlspec.adapters.mysql.config", "MySQLAsyncConfig"),
    "MySQLAsyncConnectionContext": (
        "vertebra.extensions.sqlspec.adapters.mysql._typing",
        "MySQLAsyncConnectionContext",
    ),
    "MySQLAsyncDataDictionary": (
        "vertebra.extensions.sqlspec.adapters.mysql.data_dictionary",
        "MySQLAsyncDataDictionary",
    ),
    "MySQLAsyncDriver": ("vertebra.extensions.sqlspec.adapters.mysql.driver", "MySQLAsyncDriver"),
    "MySQLAsyncSessionContext": (
        "vertebra.extensions.sqlspec.adapters.mysql._typing",
        "MySQLAsyncSessionContext",
    ),
    "MySQLConnectionParams": ("vertebra.extensions.sqlspec.adapters.mysql._typing", "MySQLConnectionParams"),
    "MySQLDriverFeatures": ("vertebra.extensions.sqlspec.adapters.mysql._typing", "MySQLDriverFeatures"),
    "MySQLEventQueueStore": ("vertebra.extensions.sqlspec.adapters.mysql.events", "MySQLEventQueueStore"),
    "MySQLEventsConfig": ("vertebra.extensions.sqlspec.adapters.mysql.events", "MySQLEventsConfig"),
    "MySQLLitestarConfig": ("vertebra.extensions.sqlspec.adapters.mysql.litestar", "MySQLLitestarConfig"),
    "MySQLLitestarStore": ("vertebra.extensions.sqlspec.adapters.mysql.litestar", "MySQLLitestarStore"),
    "MySQLPoolParams": ("vertebra.extensions.sqlspec.adapters.mysql._typing", "MySQLPoolParams"),
    "MySQLSyncConfig": ("vertebra.extensions.sqlspec.adapters.mysql.config", "MySQLSyncConfig"),
    "MySQLSyncConnectionContext": (
        "vertebra.extensions.sqlspec.adapters.mysql._typing",
        "MySQLSyncConnectionContext",
    ),
    "MySQLSyncDataDictionary": (
        "vertebra.extensions.sqlspec.adapters.mysql.data_dictionary",
        "MySQLSyncDataDictionary",
    ),
    "MySQLSyncDriver": ("vertebra.extensions.sqlspec.adapters.mysql.driver", "MySQLSyncDriver"),
    "MySQLSyncSessionContext": (
        "vertebra.extensions.sqlspec.adapters.mysql._typing",
        "MySQLSyncSessionContext",
    ),
    "build_connection_config": ("vertebra.extensions.sqlspec.adapters.mysql.core", "build_connection_config"),
    "build_statement_config": ("vertebra.extensions.sqlspec.adapters.mysql.core", "build_statement_config"),
    "default_statement_config": ("vertebra.extensions.sqlspec.adapters.mysql.core", "default_statement_config"),
    "driver_profile": ("vertebra.extensions.sqlspec.adapters.mysql.core", "driver_profile"),
    "map_mysql_exception": ("vertebra.extensions.sqlspec.adapters.mysql.core", "map_mysql_exception"),
}


__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
