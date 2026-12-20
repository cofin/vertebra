"""SQLite synchronous and asynchronous SQLSpec driver adapters."""

from collections.abc import Callable
from typing import TYPE_CHECKING, Any, ClassVar

from sqlspec.core import ParameterStyle, StatementConfig

from vertebra.extensions.sqlspec.adapters.sqlite.core import (
    default_statement_config,
    map_sqlite_exception,
)
from vertebra.extensions.sqlspec.adapters.sqlite.data_dictionary import (
    SQLiteAsyncDataDictionary,
    SQLiteSyncDataDictionary,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver

__all__ = ("SQLiteAsyncDriver", "SQLiteSyncDriver")


class _SQLiteDriverMixin:
    """Shared dialect hooks inherited by synchronous and asynchronous SQLite drivers."""

    __slots__ = ()

    dialect: Any = "sqlite"
    _cache_hit_supports_list_names: ClassVar[bool] = True
    _enable_raw_select_executor: ClassVar[bool] = True
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.QMARK

    if TYPE_CHECKING:
        connection: Any

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default SQLite `StatementConfig` supporting `?` and `:name` parameters."""
        return default_statement_config()

    def _cache_hit_callables(self) -> tuple[Callable[..., Any], Callable[..., Any]] | None:
        """Return the client-bound callables the native driver holds, or `None` to register no executor."""
        return BaseSyncDriver._single_call_pair(self.connection, "_fetch_rows", "_run_dml")

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_sqlite_exception(exc)


class SQLiteSyncDriver(_SQLiteDriverMixin, BaseSyncDriver):
    """Synchronous SQLite SQLSpec driver over Vertebra `SyncSQLiteDriver`."""

    __slots__ = ()

    _data_dictionary_cls = SQLiteSyncDataDictionary


class SQLiteAsyncDriver(_SQLiteDriverMixin, BaseAsyncDriver):
    """Asynchronous SQLite SQLSpec driver over Vertebra `AsyncSQLiteDriver`."""

    __slots__ = ()

    _data_dictionary_cls = SQLiteAsyncDataDictionary
