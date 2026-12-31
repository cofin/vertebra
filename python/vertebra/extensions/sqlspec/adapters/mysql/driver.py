"""MySQL and MariaDB synchronous and asynchronous SQLSpec drivers and data dictionaries."""

from typing import TYPE_CHECKING, Any, ClassVar

from sqlspec.core import ParameterStyle, StatementConfig
from sqlspec.data_dictionary.dialects.mysql.dictionary import (
    MySQLAsyncDataDictionary as _UpstreamMySQLAsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.mysql.dictionary import (
    MySQLSyncDataDictionary as _UpstreamMySQLSyncDataDictionary,
)

from vertebra.extensions.sqlspec.adapters.mysql.core import (
    default_statement_config,
    map_mysql_exception,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver

if TYPE_CHECKING:
    from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase

__all__ = (
    "MySQLAsyncDataDictionary",
    "MySQLAsyncDriver",
    "MySQLSyncDataDictionary",
    "MySQLSyncDriver",
)


class MySQLSyncDataDictionary(_UpstreamMySQLSyncDataDictionary):
    """Synchronous MySQL and MariaDB data dictionary supporting MySQL 8/9 and MariaDB catalog metadata."""

    __slots__ = ()

    dialect: ClassVar[str] = "mysql"

    def get_feature_flag(self, driver: "SyncDriverAdapterBase", feature: str) -> bool:
        """Return whether the connected MySQL or MariaDB version supports `feature`."""
        if feature == "supports_vector":
            engine_version = self._get_engine_version(driver)
            if engine_version is None:
                return False
            if engine_version.engine_family == "mariadb":
                return (engine_version.version.major, engine_version.version.minor) >= (11, 7)
            return engine_version.version.major >= 9
        return super().get_feature_flag(driver, feature)


class MySQLAsyncDataDictionary(_UpstreamMySQLAsyncDataDictionary):
    """Asynchronous MySQL and MariaDB data dictionary supporting MySQL 8/9 and MariaDB catalog metadata."""

    __slots__ = ()

    dialect: ClassVar[str] = "mysql"

    async def get_feature_flag(self, driver: "AsyncDriverAdapterBase", feature: str) -> bool:
        """Return whether the connected MySQL or MariaDB version supports `feature`."""
        if feature == "supports_vector":
            engine_version = await self._get_engine_version(driver)
            if engine_version is None:
                return False
            if engine_version.engine_family == "mariadb":
                return (engine_version.version.major, engine_version.version.minor) >= (11, 7)
            return engine_version.version.major >= 9
        return await super().get_feature_flag(driver, feature)


class _MySQLDriverMixin:
    """Shared dialect hooks inherited by synchronous and asynchronous MySQL drivers."""

    __slots__ = ()

    dialect: Any = "mysql"
    _enable_raw_select_executor: ClassVar[bool] = True
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.QMARK

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default MySQL `StatementConfig` targeting `ParameterStyle.QMARK` `?` placeholders."""
        return default_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_mysql_exception(exc)


class MySQLSyncDriver(_MySQLDriverMixin, BaseSyncDriver):
    """Synchronous MySQL/MariaDB SQLSpec driver backed by Vertebra `SyncMySQLDriver`."""

    __slots__ = ()

    _data_dictionary_cls = MySQLSyncDataDictionary


class MySQLAsyncDriver(_MySQLDriverMixin, BaseAsyncDriver):
    """Asynchronous MySQL/MariaDB SQLSpec driver backed by Vertebra `AsyncMySQLDriver`."""

    __slots__ = ()

    _data_dictionary_cls = MySQLAsyncDataDictionary
