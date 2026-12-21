"""SAP ASE / Sybase synchronous and asynchronous SQLSpec drivers over Vertebra TDS 5.0."""

from typing import Any, ClassVar, cast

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

__all__ = ("SybaseAsyncDriver", "SybaseSyncDriver")


class _SybaseDriverMixin:
    """Shared dialect hooks inherited by synchronous and asynchronous Sybase drivers."""

    __slots__ = ()

    dialect: Any = "sybase"
    _cache_hit_supports_list_names: ClassVar[bool] = True
    _enable_raw_select_executor: ClassVar[bool] = True
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.QMARK
    _SAVEPOINT_SQL: ClassVar[tuple[str, str, str]] = (
        "SAVE TRANSACTION {name}",
        "",
        "ROLLBACK TRANSACTION {name}",
    )

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default SAP ASE / Sybase ``StatementConfig`` targeting ``ParameterStyle.QMARK``."""
        return default_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_sybase_exception(exc)


class SybaseSyncDriver(_SybaseDriverMixin, BaseSyncDriver):
    """Synchronous SAP ASE / Sybase SQLSpec driver backed by Vertebra ``SyncSybaseDriver``."""

    __slots__ = ()

    _data_dictionary_cls = SybaseSyncDataDictionary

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


class SybaseAsyncDriver(_SybaseDriverMixin, BaseAsyncDriver):
    """Asynchronous SAP ASE / Sybase SQLSpec driver backed by Vertebra ``AsyncSybaseDriver``."""

    __slots__ = ()

    _data_dictionary_cls = SybaseAsyncDataDictionary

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
