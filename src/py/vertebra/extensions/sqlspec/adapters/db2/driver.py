"""IBM Db2 LUW synchronous and asynchronous SQLSpec drivers over Vertebra DRDA."""

from typing import Any, ClassVar, cast

from sqlspec.core import ParameterStyle, StatementConfig
from sqlspec.driver import validate_savepoint_name

from vertebra.extensions.sqlspec.adapters.db2.core import (
    default_statement_config,
    map_db2_exception,
)
from vertebra.extensions.sqlspec.adapters.db2.data_dictionary import (
    DB2AsyncDataDictionary,
    DB2SyncDataDictionary,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver

__all__ = ("DB2AsyncDriver", "DB2SyncDriver")


class _DB2DriverMixin:
    """Shared dialect hooks inherited by synchronous and asynchronous IBM Db2 drivers."""

    __slots__ = ()

    dialect: Any = "db2"
    _cache_hit_supports_list_names: ClassVar[bool] = True
    _enable_raw_select_executor: ClassVar[bool] = True
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.QMARK
    _SAVEPOINT_SQL: ClassVar[tuple[str, str, str]] = (
        "SAVEPOINT {name} ON ROLLBACK RETAIN CURSORS",
        "RELEASE SAVEPOINT {name}",
        "ROLLBACK TO SAVEPOINT {name}",
    )

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default IBM Db2 ``StatementConfig`` targeting ``db2`` and ``ParameterStyle.QMARK``."""
        return default_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_db2_exception(exc)


class DB2SyncDriver(_DB2DriverMixin, BaseSyncDriver):
    """Synchronous IBM Db2 SQLSpec driver backed by Vertebra ``SyncDB2Driver``."""

    __slots__ = ()

    _data_dictionary_cls = DB2SyncDataDictionary

    def create_savepoint(self, name: str) -> None:
        """Create a Db2 savepoint via native hook or ``SAVEPOINT <name> ON ROLLBACK RETAIN CURSORS``."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "savepoint", None)
        if callable(fn):
            fn(valid)
            return
        self.connection.execute(f"SAVEPOINT {valid} ON ROLLBACK RETAIN CURSORS")


class DB2AsyncDriver(_DB2DriverMixin, BaseAsyncDriver):
    """Asynchronous IBM Db2 SQLSpec driver backed by Vertebra ``AsyncDB2Driver``."""

    __slots__ = ()

    _data_dictionary_cls = DB2AsyncDataDictionary

    async def create_savepoint(self, name: str) -> None:
        """Create a Db2 savepoint asynchronously via native hook or ``SAVEPOINT`` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "savepoint", None)
        if callable(fn):
            await cast("Any", fn)(valid)
            return
        await self.connection.execute(f"SAVEPOINT {valid} ON ROLLBACK RETAIN CURSORS")
