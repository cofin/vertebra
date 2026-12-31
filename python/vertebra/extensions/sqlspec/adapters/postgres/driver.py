"""PostgreSQL synchronous and asynchronous SQLSpec drivers over Vertebra native Postgres."""

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, cast

from sqlspec.core import ParameterStyle, StatementConfig
from sqlspec.data_dictionary.dialects.postgres import resolve_postgres_json_type
from sqlspec.data_dictionary.dialects.postgres.dictionary import (
    PostgresAsyncDataDictionary as _UpstreamPostgresAsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.postgres.dictionary import (
    PostgresSyncDataDictionary as _UpstreamPostgresSyncDataDictionary,
)
from sqlspec.driver import validate_savepoint_name
from sqlspec.storage import StorageBridgeJob

if TYPE_CHECKING:
    from sqlspec.core import SQL
    from sqlspec.data_dictionary import IndexMetadata
    from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase

from vertebra.db.adapters.postgres.core import PostgreSQLCore
from vertebra.db.rls import TenantPredicate
from vertebra.extensions.sqlspec.adapters.postgres.core import (
    build_postgres_statement_config,
    coerce_postgres_json_casts,
    compile_postgres_numeric_transport,
    map_postgres_exception,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver
from vertebra.utils.serializers import decode_json

__all__ = (
    "PostgresAsyncDataDictionary",
    "PostgresAsyncDriver",
    "PostgresSyncDataDictionary",
    "PostgresSyncDriver",
)


class PostgresSyncDataDictionary(_UpstreamPostgresSyncDataDictionary):
    """Synchronous PostgreSQL data dictionary backed by SQLSpec's shared dialect base."""

    __slots__ = ()

    dialect: ClassVar[str] = "postgres"

    def get_optimal_type(self, driver: "SyncDriverAdapterBase", type_category: str) -> str:
        """Return the optimal PostgreSQL SQL type for `type_category`."""
        if type_category == "jsonb":
            return resolve_postgres_json_type(self.get_version(driver))
        return super().get_optimal_type(driver, type_category)

    def get_indexes(
        self,
        driver: "SyncDriverAdapterBase",
        table: str | None = None,
        schema: str | None = None,
    ) -> "list[IndexMetadata]":
        """Return PostgreSQL index definitions for a table or schema."""
        return _decode_index_columns(super().get_indexes(driver, table=table, schema=schema))


class PostgresAsyncDataDictionary(_UpstreamPostgresAsyncDataDictionary):
    """Asynchronous PostgreSQL data dictionary backed by SQLSpec's shared dialect base."""

    __slots__ = ()

    dialect: ClassVar[str] = "postgres"

    async def get_optimal_type(self, driver: "AsyncDriverAdapterBase", type_category: str) -> str:
        """Return the optimal PostgreSQL SQL type for `type_category`."""
        if type_category == "jsonb":
            return resolve_postgres_json_type(await self.get_version(driver))
        return await super().get_optimal_type(driver, type_category)

    async def get_indexes(
        self,
        driver: "AsyncDriverAdapterBase",
        table: str | None = None,
        schema: str | None = None,
    ) -> "list[IndexMetadata]":
        """Return PostgreSQL index definitions asynchronously."""
        return _decode_index_columns(await super().get_indexes(driver, table=table, schema=schema))


def _decode_index_columns(rows: "list[IndexMetadata]") -> "list[IndexMetadata]":
    """Decode JSON-encoded `columns` entries returned as text or buffers by native drivers."""
    normalized: list[IndexMetadata] = []
    for row in rows:
        raw_cols = row.get("columns")
        if isinstance(raw_cols, (str, bytes, bytearray, memoryview)):
            try:
                decoded = decode_json(raw_cols)
            except (TypeError, ValueError):
                decoded = raw_cols
            updated: dict[str, Any] = dict(row)
            updated["columns"] = decoded
            normalized.append(cast("IndexMetadata", updated))
        else:
            normalized.append(row)
    return normalized


class _PostgresDriverMixin:
    """Shared pure-Python PostgreSQL driver hooks, numeric transport, and exception mapping."""

    __slots__ = ()

    dialect: Any = "postgres"
    _cache_hit_supports_list_names: ClassVar[bool] = True
    _enable_raw_select_executor: ClassVar[bool] = True
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.NUMERIC

    def compile_numeric_transport(
        self,
        statement: Any,
        parameters: tuple[Any, ...] | list[Any] = (),
        statement_config: StatementConfig | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> tuple[Any, str, Any]:
        """Prepare and compile a statement to `$N` numeric binds preserving transformers and filters."""
        return compile_postgres_numeric_transport(
            cast("Any", self),
            statement,
            parameters,
            statement_config=statement_config,
            kwargs=kwargs,
        )

    def _compiled_sql(
        self,
        statement: "SQL",
        statement_config: StatementConfig,
        flatten_single_parameters: bool = False,
    ) -> tuple[str, Any]:
        """Compile SQL and wrap positional values targeted by inline ``::json``/``::jsonb`` casts."""
        sql, params = cast("Any", super())._compiled_sql(
            statement,
            statement_config,
            flatten_single_parameters=flatten_single_parameters,
        )
        processed_state = (
            statement.get_processed_state() if callable(getattr(statement, "get_processed_state", None)) else None
        )
        parameter_casts = getattr(processed_state, "parameter_casts", None)
        if parameter_casts and params:
            params = coerce_postgres_json_casts(
                params,
                parameter_casts,
                is_many=bool(getattr(statement, "is_many", False)),
            )
        return sql, params

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default PostgreSQL `StatementConfig` targeting `postgres` `$1..$N` binds."""
        return build_postgres_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_postgres_exception(exc)

    def _build_arrow_load_job(self, table: str, rows_processed: int, telemetry: Any) -> StorageBridgeJob:
        return cast(
            "StorageBridgeJob",
            cast("Any", self)._storage_job(
                {"destination": table, "rows_processed": rows_processed, "format": "arrow"},
                telemetry,
                status="completed",
            ),
        )


class PostgresSyncDriver(_PostgresDriverMixin, BaseSyncDriver):
    """Synchronous PostgreSQL SQLSpec driver emitting native `$1..$N` binds and Arrow COPY streams."""

    __slots__ = ("_savepoint_tokens",)

    _data_dictionary_cls = PostgresSyncDataDictionary

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: dict[str, Any] | None = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize the synchronous PostgreSQL SQLSpec driver."""
        super().__init__(
            connection,
            statement_config=statement_config,
            driver_features=driver_features,
            observability=observability,
            shared_pool=shared_pool,
        )
        self._savepoint_tokens: dict[str, int] = {}

    def load_from_arrow(
        self,
        table: str,
        source: Any,
        *,
        partitioner: dict[str, object] | None = None,
        overwrite: bool = False,
        telemetry: Any | None = None,
        stage_table: bool | str | None = None,
        conflict_keys: Sequence[str] | None = None,
        on_conflict: str = "update",
        exclude_update_columns: Sequence[str] | None = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: Mapping[str, str] | None = None,
        columns: Sequence[str] | None = None,
        schema_name: str | None = None,
        **kwargs: Any,
    ) -> StorageBridgeJob:
        """Bulk-load an Arrow Table, RecordBatch, or IPC stream via PostgreSQL `COPY BINARY`."""
        rows_processed = 0
        with self.handle_database_exceptions() as exc_handler:
            rows_processed = int(
                self.connection.load_from_arrow(
                    table,
                    source,
                    columns=columns,
                    schema_name=schema_name,
                    **kwargs,
                )
            )
        self._check_pending_exception(exc_handler)
        return self._build_arrow_load_job(table, rows_processed, telemetry)

    def create_savepoint(self, name: str) -> None:
        """Create a PostgreSQL transaction savepoint using native savepoint tokens or SQL."""
        valid = validate_savepoint_name(name)
        savepoint_fn = getattr(self.connection, "savepoint", None)
        if callable(savepoint_fn):
            token = savepoint_fn()
            if isinstance(token, int):
                self._savepoint_tokens[valid] = token
            return
        self.connection.execute(f"SAVEPOINT {valid}")

    def release_savepoint(self, name: str) -> None:
        """Release a PostgreSQL savepoint created via `create_savepoint`."""
        valid = validate_savepoint_name(name)
        token = self._savepoint_tokens.pop(valid, None)
        release_fn = getattr(self.connection, "release_savepoint", None)
        if token is not None and callable(release_fn):
            release_fn(token)
            return
        self.connection.execute(f"RELEASE SAVEPOINT {valid}")

    def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a PostgreSQL savepoint created via `create_savepoint`."""
        valid = validate_savepoint_name(name)
        token = self._savepoint_tokens.get(valid)
        rollback_fn = getattr(self.connection, "rollback_to_savepoint", None)
        if token is not None and callable(rollback_fn):
            rollback_fn(token)
            return
        self.connection.execute(f"ROLLBACK TO SAVEPOINT {valid}")

    def apply_tenant_predicate(self, predicate: TenantPredicate) -> str:
        """Bind PostgreSQL session tenant GUC via `set_config($1, $2, $3)` and return predicate SQL."""
        sql, parameters = PostgreSQLCore.build_session_guc_sql(str(predicate.tenant_value), predicate.config)
        self.connection.execute(sql, parameters)
        return PostgreSQLCore.build_tenant_predicate_sql(predicate, param_index=1)


class PostgresAsyncDriver(_PostgresDriverMixin, BaseAsyncDriver):
    """Asynchronous PostgreSQL SQLSpec driver emitting native `$1..$N` binds and Arrow COPY streams."""

    __slots__ = ("_savepoint_tokens",)

    _data_dictionary_cls = PostgresAsyncDataDictionary

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: dict[str, Any] | None = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize the asynchronous PostgreSQL SQLSpec driver."""
        super().__init__(
            connection,
            statement_config=statement_config,
            driver_features=driver_features,
            observability=observability,
            shared_pool=shared_pool,
        )
        self._savepoint_tokens: dict[str, int] = {}

    async def load_from_arrow(
        self,
        table: str,
        source: Any,
        *,
        partitioner: dict[str, object] | None = None,
        overwrite: bool = False,
        telemetry: Any | None = None,
        stage_table: bool | str | None = None,
        conflict_keys: Sequence[str] | None = None,
        on_conflict: str = "update",
        exclude_update_columns: Sequence[str] | None = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: Mapping[str, str] | None = None,
        columns: Sequence[str] | None = None,
        schema_name: str | None = None,
        **kwargs: Any,
    ) -> StorageBridgeJob:
        """Asynchronously bulk-load an Arrow payload via PostgreSQL `COPY BINARY`."""
        rows_processed = 0
        async with self.handle_database_exceptions() as exc_handler:
            rows_processed = int(
                await self.connection.load_from_arrow(
                    table,
                    source,
                    columns=columns,
                    schema_name=schema_name,
                    **kwargs,
                )
            )
        self._check_pending_exception(exc_handler)
        return self._build_arrow_load_job(table, rows_processed, telemetry)

    async def create_savepoint(self, name: str) -> None:
        """Create an asynchronous PostgreSQL savepoint using native tokens or SQL."""
        valid = validate_savepoint_name(name)
        savepoint_fn = getattr(self.connection, "savepoint", None)
        if callable(savepoint_fn):
            token = await cast("Any", savepoint_fn)()
            if isinstance(token, int):
                self._savepoint_tokens[valid] = token
            return
        await self.connection.execute(f"SAVEPOINT {valid}")

    async def release_savepoint(self, name: str) -> None:
        """Release an asynchronous PostgreSQL savepoint created via `create_savepoint`."""
        valid = validate_savepoint_name(name)
        token = self._savepoint_tokens.pop(valid, None)
        release_fn = getattr(self.connection, "release_savepoint", None)
        if token is not None and callable(release_fn):
            await cast("Any", release_fn)(token)
            return
        await self.connection.execute(f"RELEASE SAVEPOINT {valid}")

    async def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to an asynchronous PostgreSQL savepoint created via `create_savepoint`."""
        valid = validate_savepoint_name(name)
        token = self._savepoint_tokens.get(valid)
        rollback_fn = getattr(self.connection, "rollback_to_savepoint", None)
        if token is not None and callable(rollback_fn):
            await cast("Any", rollback_fn)(token)
            return
        await self.connection.execute(f"ROLLBACK TO SAVEPOINT {valid}")

    async def apply_tenant_predicate(self, predicate: TenantPredicate) -> str:
        """Asynchronously bind PostgreSQL session tenant GUC via `set_config` and return predicate SQL."""
        sql, parameters = PostgreSQLCore.build_session_guc_sql(str(predicate.tenant_value), predicate.config)
        await self.connection.execute(sql, parameters)
        return PostgreSQLCore.build_tenant_predicate_sql(predicate, param_index=1)
