"""SQL Server (MSSQL) synchronous and asynchronous SQLSpec drivers and data dictionaries."""

from typing import Any, ClassVar

from sqlspec.core import ParameterStyle, StatementConfig
from sqlspec.data_dictionary.dialects.mssql import MssqlVersionInfo
from sqlspec.data_dictionary.dialects.mssql.dictionary import (
    MssqlAsyncDataDictionary as _UpstreamMssqlAsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.mssql.dictionary import (
    MssqlSyncDataDictionary as _UpstreamMssqlSyncDataDictionary,
)

from vertebra.db.rls import TenantPredicate
from vertebra.extensions.sqlspec.adapters.mssql.core import (
    build_session_context_sql,
    build_tenant_predicate_sql,
    default_statement_config,
    map_mssql_exception,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver

__all__ = (
    "MSSQLAsyncDataDictionary",
    "MSSQLAsyncDriver",
    "MSSQLSyncDataDictionary",
    "MSSQLSyncDriver",
    "MssqlVersionInfo",
)


class MSSQLSyncDataDictionary(_UpstreamMssqlSyncDataDictionary):
    """Synchronous SQL Server data dictionary backed by SQLSpec's shared dialect base."""

    __slots__ = ()

    dialect: ClassVar[str] = "mssql"


class MSSQLAsyncDataDictionary(_UpstreamMssqlAsyncDataDictionary):
    """Asynchronous SQL Server data dictionary backed by SQLSpec's shared dialect base."""

    __slots__ = ()

    dialect: ClassVar[str] = "mssql"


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

    def apply_tenant_predicate(self, predicate: TenantPredicate) -> str:
        """Bind SQL Server session context via ``sp_set_session_context`` and return predicate SQL."""
        sql, parameters = build_session_context_sql(str(predicate.tenant_value), predicate.config)
        self.connection.execute(sql, parameters)
        return build_tenant_predicate_sql(predicate)


class MSSQLAsyncDriver(_MSSQLDriverMixin, BaseAsyncDriver):
    """Asynchronous SQL Server SQLSpec driver backed by Vertebra `AsyncMSSQLDriver` (`tsql`)."""

    __slots__ = ()

    _data_dictionary_cls = MSSQLAsyncDataDictionary

    async def apply_tenant_predicate(self, predicate: TenantPredicate) -> str:
        """Asynchronously bind SQL Server session context via ``sp_set_session_context`` and return predicate SQL."""
        sql, parameters = build_session_context_sql(str(predicate.tenant_value), predicate.config)
        await self.connection.execute(sql, parameters)
        return build_tenant_predicate_sql(predicate)
