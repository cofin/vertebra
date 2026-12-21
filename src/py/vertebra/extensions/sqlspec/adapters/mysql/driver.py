"""MySQL synchronous and asynchronous SQLSpec driver adapters over Vertebra `vertebra.db.adapters.mysql._native`."""

from typing import Any, ClassVar

from sqlspec.core import ParameterStyle, StatementConfig

from vertebra.extensions.sqlspec.adapters.mysql.core import (
    default_statement_config,
    map_mysql_exception,
)
from vertebra.extensions.sqlspec.adapters.mysql.data_dictionary import (
    MySQLAsyncDataDictionary,
    MySQLSyncDataDictionary,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver

__all__ = ("MySQLAsyncDriver", "MySQLSyncDriver")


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
