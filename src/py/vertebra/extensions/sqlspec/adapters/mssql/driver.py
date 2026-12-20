"""SQL Server (MSSQL) synchronous and asynchronous SQLSpec drivers over Vertebra TDS 7.4."""

from typing import Any, ClassVar, cast

from sqlspec.core import ParameterStyle, StatementConfig
from sqlspec.driver import validate_savepoint_name

from vertebra.db.rls import TenantPredicate
from vertebra.extensions.sqlspec.adapters.mssql.core import (
    build_session_context_sql,
    build_tenant_predicate_sql,
    default_statement_config,
    map_mssql_exception,
)
from vertebra.extensions.sqlspec.adapters.mssql.data_dictionary import (
    MSSQLAsyncDataDictionary,
    MSSQLSyncDataDictionary,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver

__all__ = ("MSSQLAsyncDriver", "MSSQLSyncDriver")


class _MSSQLDriverMixin:
    """Shared dialect hooks inherited by synchronous and asynchronous SQL Server drivers."""

    __slots__ = ()

    dialect: Any = "tsql"
    _enable_raw_select_executor: ClassVar[bool] = True
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.QMARK
    _SAVEPOINT_SQL: ClassVar[tuple[str, str, str]] = (
        "SAVE TRANSACTION {name}",
        "",
        "ROLLBACK TRANSACTION {name}",
    )

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default SQL Server `StatementConfig` targeting `tsql` and `ParameterStyle.QMARK`."""
        return default_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_mssql_exception(exc)


class MSSQLSyncDriver(_MSSQLDriverMixin, BaseSyncDriver):
    """Synchronous SQL Server SQLSpec driver backed by Vertebra `SyncMSSQLDriver` (`tsql`)."""

    __slots__ = ()

    _data_dictionary_cls = MSSQLSyncDataDictionary

    def create_savepoint(self, name: str) -> None:
        """Create a T-SQL savepoint via `SAVE TRANSACTION <name>`."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "savepoint", None)
        if callable(fn):
            fn(valid)
            return
        self.connection.execute(f"SAVE TRANSACTION {valid}")

    def release_savepoint(self, name: str) -> None:
        """Validate a savepoint name (releasing a savepoint is a no-op on T-SQL)."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "release_savepoint", None)
        if callable(fn):
            fn(valid)

    def apply_tenant_predicate(self, predicate: TenantPredicate) -> str:
        """Bind SQL Server session context via ``sp_set_session_context`` and return predicate SQL."""
        sql, parameters = build_session_context_sql(str(predicate.tenant_value), predicate.config)
        self.connection.execute(sql, parameters)
        return build_tenant_predicate_sql(predicate)


class MSSQLAsyncDriver(_MSSQLDriverMixin, BaseAsyncDriver):
    """Asynchronous SQL Server SQLSpec driver backed by Vertebra `AsyncMSSQLDriver` (`tsql`)."""

    __slots__ = ()

    _data_dictionary_cls = MSSQLAsyncDataDictionary

    async def create_savepoint(self, name: str) -> None:
        """Create a T-SQL savepoint asynchronously via `SAVE TRANSACTION <name>`."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "savepoint", None)
        if callable(fn):
            await cast("Any", fn)(valid)
            return
        await self.connection.execute(f"SAVE TRANSACTION {valid}")

    async def release_savepoint(self, name: str) -> None:
        """Validate a savepoint name asynchronously (releasing a savepoint is a no-op on T-SQL)."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "release_savepoint", None)
        if callable(fn):
            await cast("Any", fn)(valid)

    async def apply_tenant_predicate(self, predicate: TenantPredicate) -> str:
        """Asynchronously bind SQL Server session context via ``sp_set_session_context`` and return predicate SQL."""
        sql, parameters = build_session_context_sql(str(predicate.tenant_value), predicate.config)
        await self.connection.execute(sql, parameters)
        return build_tenant_predicate_sql(predicate)
