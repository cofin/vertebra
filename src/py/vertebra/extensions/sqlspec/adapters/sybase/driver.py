"""SAP ASE / Sybase synchronous and asynchronous SQLSpec drivers over Vertebra TDS 5.0."""

from typing import TYPE_CHECKING, Any, cast

from sqlspec.core import ParameterStyle, StatementConfig
from sqlspec.driver import validate_savepoint_name

from vertebra.extensions.sqlspec.adapters.sybase.core import (
    default_statement_config,
    map_sybase_exception,
)
from vertebra.extensions.sqlspec.adapters.sybase.data_dictionary import (
    SybaseAsyncDataDictionary,
    SybaseSyncDataDictionary,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.sybase._typing import SybaseDriverFeatures

__all__ = ("SybaseAsyncDriver", "SybaseSyncDriver")


class SybaseSyncDriver(BaseSyncDriver):
    """Synchronous SAP ASE / Sybase SQLSpec driver backed by Vertebra ``SyncSybaseDriver``."""

    __slots__ = ("_data_dictionary",)

    dialect: str = "sybase"
    _execution_parameter_style = ParameterStyle.QMARK

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: "SybaseDriverFeatures | dict[str, Any] | None" = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize the synchronous Sybase SQLSpec driver targeting ``ParameterStyle.QMARK``."""
        super().__init__(
            connection,
            statement_config=statement_config,
            driver_features=cast("dict[str, Any] | None", driver_features),
            observability=observability,
            shared_pool=shared_pool,
        )
        self._data_dictionary: SybaseSyncDataDictionary | None = None

    @property
    def data_dictionary(self) -> SybaseSyncDataDictionary:
        """Return lazily instantiated synchronous SAP ASE / Sybase data dictionary."""
        if self._data_dictionary is None:
            self._data_dictionary = SybaseSyncDataDictionary()
        return self._data_dictionary

    def create_savepoint(self, name: str) -> None:
        """Create a Sybase ASE savepoint via ``SAVE TRANSACTION <name>``."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "savepoint", None)
        if callable(fn):
            fn(valid)
            return
        self.connection.execute(f"SAVE TRANSACTION {valid}")

    def release_savepoint(self, name: str) -> None:
        """Validate a savepoint name (Sybase ASE has no ``RELEASE SAVEPOINT`` statement)."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "release_savepoint", None)
        if callable(fn):
            fn(valid)

    def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a Sybase ASE savepoint via ``ROLLBACK TRANSACTION <name>``."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "rollback_to_savepoint", None)
        if callable(fn):
            fn(valid)
            return
        self.connection.execute(f"ROLLBACK TRANSACTION {valid}")

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default SAP ASE / Sybase ``StatementConfig`` targeting ``ParameterStyle.QMARK``."""
        return default_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_sybase_exception(exc)


class SybaseAsyncDriver(BaseAsyncDriver):
    """Asynchronous SAP ASE / Sybase SQLSpec driver backed by Vertebra ``AsyncSybaseDriver``."""

    __slots__ = ("_data_dictionary",)

    dialect: str = "sybase"
    _execution_parameter_style = ParameterStyle.QMARK

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: "SybaseDriverFeatures | dict[str, Any] | None" = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize the asynchronous Sybase SQLSpec driver targeting ``ParameterStyle.QMARK``."""
        super().__init__(
            connection,
            statement_config=statement_config,
            driver_features=cast("dict[str, Any] | None", driver_features),
            observability=observability,
            shared_pool=shared_pool,
        )
        self._data_dictionary: SybaseAsyncDataDictionary | None = None

    @property
    def data_dictionary(self) -> SybaseAsyncDataDictionary:
        """Return lazily instantiated asynchronous SAP ASE / Sybase data dictionary."""
        if self._data_dictionary is None:
            self._data_dictionary = SybaseAsyncDataDictionary()
        return self._data_dictionary

    async def create_savepoint(self, name: str) -> None:
        """Create a Sybase ASE savepoint asynchronously via ``SAVE TRANSACTION <name>``."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "savepoint", None)
        if callable(fn):
            await cast("Any", fn)(valid)
            return
        await self.connection.execute(f"SAVE TRANSACTION {valid}")

    async def release_savepoint(self, name: str) -> None:
        """Validate a savepoint name asynchronously (Sybase ASE has no release statement)."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "release_savepoint", None)
        if callable(fn):
            await cast("Any", fn)(valid)

    async def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a Sybase ASE savepoint asynchronously via ``ROLLBACK TRANSACTION <name>``."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "rollback_to_savepoint", None)
        if callable(fn):
            await cast("Any", fn)(valid)
            return
        await self.connection.execute(f"ROLLBACK TRANSACTION {valid}")

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default SAP ASE / Sybase ``StatementConfig`` targeting ``ParameterStyle.QMARK``."""
        return default_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_sybase_exception(exc)
