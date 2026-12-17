"""IBM Db2 LUW synchronous and asynchronous SQLSpec drivers over Vertebra DRDA."""

from typing import TYPE_CHECKING, Any, cast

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

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.db2._typing import DB2DriverFeatures

__all__ = ("DB2AsyncDriver", "DB2SyncDriver")


class DB2SyncDriver(BaseSyncDriver):
    """Synchronous IBM Db2 SQLSpec driver backed by Vertebra ``SyncDB2Driver``."""

    __slots__ = ("_data_dictionary",)

    dialect: str = "db2"
    _execution_parameter_style = ParameterStyle.QMARK

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: "DB2DriverFeatures | dict[str, Any] | None" = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize the synchronous IBM Db2 SQLSpec driver."""
        super().__init__(
            connection,
            statement_config=statement_config,
            driver_features=cast("dict[str, Any] | None", driver_features),
            observability=observability,
            shared_pool=shared_pool,
        )
        self._data_dictionary: DB2SyncDataDictionary | None = None

    @property
    def data_dictionary(self) -> DB2SyncDataDictionary:
        """Return lazily instantiated synchronous IBM Db2 data dictionary."""
        if self._data_dictionary is None:
            self._data_dictionary = DB2SyncDataDictionary()
        return self._data_dictionary

    def create_savepoint(self, name: str) -> None:
        """Create a Db2 savepoint via native hook or ``SAVEPOINT <name> ON ROLLBACK RETAIN CURSORS``."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "savepoint", None)
        if callable(fn):
            fn(valid)
            return
        self.connection.execute(f"SAVEPOINT {valid} ON ROLLBACK RETAIN CURSORS")

    def release_savepoint(self, name: str) -> None:
        """Release a Db2 savepoint via native hook or ``RELEASE SAVEPOINT <name>``."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "release_savepoint", None)
        if callable(fn):
            fn(valid)
            return
        self.connection.execute(f"RELEASE SAVEPOINT {valid}")

    def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a Db2 savepoint via native hook or ``ROLLBACK TO SAVEPOINT <name>``."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "rollback_to_savepoint", None)
        if callable(fn):
            fn(valid)
            return
        self.connection.execute(f"ROLLBACK TO SAVEPOINT {valid}")

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default IBM Db2 ``StatementConfig`` targeting ``db2`` and ``ParameterStyle.QMARK``."""
        return default_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_db2_exception(exc)


class DB2AsyncDriver(BaseAsyncDriver):
    """Asynchronous IBM Db2 SQLSpec driver backed by Vertebra ``AsyncDB2Driver``."""

    __slots__ = ("_data_dictionary",)

    dialect: str = "db2"
    _execution_parameter_style = ParameterStyle.QMARK

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: "DB2DriverFeatures | dict[str, Any] | None" = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize the asynchronous IBM Db2 SQLSpec driver."""
        super().__init__(
            connection,
            statement_config=statement_config,
            driver_features=cast("dict[str, Any] | None", driver_features),
            observability=observability,
            shared_pool=shared_pool,
        )
        self._data_dictionary: DB2AsyncDataDictionary | None = None

    @property
    def data_dictionary(self) -> DB2AsyncDataDictionary:
        """Return lazily instantiated asynchronous IBM Db2 data dictionary."""
        if self._data_dictionary is None:
            self._data_dictionary = DB2AsyncDataDictionary()
        return self._data_dictionary

    async def create_savepoint(self, name: str) -> None:
        """Create a Db2 savepoint asynchronously via native hook or ``SAVEPOINT`` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "savepoint", None)
        if callable(fn):
            await cast("Any", fn)(valid)
            return
        await self.connection.execute(f"SAVEPOINT {valid} ON ROLLBACK RETAIN CURSORS")

    async def release_savepoint(self, name: str) -> None:
        """Release a Db2 savepoint asynchronously via native hook or ``RELEASE SAVEPOINT`` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "release_savepoint", None)
        if callable(fn):
            await cast("Any", fn)(valid)
            return
        await self.connection.execute(f"RELEASE SAVEPOINT {valid}")

    async def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a Db2 savepoint asynchronously via native hook or ``ROLLBACK TO SAVEPOINT`` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "rollback_to_savepoint", None)
        if callable(fn):
            await cast("Any", fn)(valid)
            return
        await self.connection.execute(f"ROLLBACK TO SAVEPOINT {valid}")

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default IBM Db2 ``StatementConfig`` targeting ``db2`` and ``ParameterStyle.QMARK``."""
        return default_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_db2_exception(exc)
