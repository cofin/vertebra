"""Template-method SQLSpec sync and async driver dispatch bases over Vertebra drivers."""

import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Iterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from types import GenericAlias
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

import msgspec

from vertebra._vertebra import (
    NotSupportedError,
    RawJsonResponse,
    RawMsgPackResponse,
)
from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver.capabilities import AsyncPipelineCapable, SyncPipelineCapable
from vertebra.db.rls import TenantPredicate
from vertebra.extensions.sqlspec.driver._helpers import (
    callable_accepts_param,
    is_google_api_exception,
    map_native_database_exception,
)
from vertebra.extensions.sqlspec.driver.config import AsyncAdapterConfig, SyncAdapterConfig
from vertebra.extensions.sqlspec.driver.contexts import _DriverAsyncCursorContext, _DriverSyncCursorContext
from vertebra.extensions.sqlspec.statement import native_statement_config
from vertebra.typing import MissingDependencyError
from vertebra.utils._weak_cache import WeakIdentityCache
from vertebra.utils.module_loader import ensure_module, ensure_pyarrow, import_optional
from vertebra.utils.serializers import TypeCodecRegistry, decode_json
from vertebra.utils.type_guards import is_typed_dict

try:
    from sqlspec import SQLResult, StackResult, StatementStack
    from sqlspec.core import SQL, ParameterStyle, StatementConfig
    from sqlspec.core.result import ArrowResult, DMLResult, create_arrow_result
    from sqlspec.driver import (
        AsyncDriverAdapterBase,
        AsyncRowStream,
        BaseAsyncExceptionHandler,
        BaseSyncExceptionHandler,
        ExecutionResult,
        SyncDriverAdapterBase,
        SyncRowStream,
        validate_savepoint_name,
    )
    from sqlspec.driver._common import _CLOSED_CONNECTION
    from sqlspec.driver._stream import _CLOSED_CONNECTION_MESSAGE
    from sqlspec.exceptions import (
        ImproperConfigurationError,
        NotFoundError,
        SQLSpecError,
    )
except ImportError as exc:
    raise MissingDependencyError("sqlspec", install_package="sqlspec") from exc

if TYPE_CHECKING:
    import weakref

    from sqlspec.builder import QueryBuilder
    from sqlspec.core import StatementFilter
    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.statement import Statement
    from sqlspec.storage import StorageBridgeJob, StorageDestination, StorageFormat, StorageTelemetry
    from sqlspec.storage.pipeline import AsyncStoragePipeline, SyncStoragePipeline
    from sqlspec.typing import StatementParameters

from vertebra.extensions.sqlspec.driver.projection import (
    AsyncProjection,
    JsonMode,
    SyncProjection,
    WireFormat,
    checked_status,
    hydrate_result,
    lookup_projection_cache_hit,
    projection_config,
    raw_json_response,
    raw_result,
    response_status,
    single_row,
    validate_projection,
    wire_response,
)

__all__ = (
    "BaseAsyncDriver",
    "BaseSyncDriver",
    "_arrow_cursor_to_pyarrow",
)

type ExceptionMapper = Callable[[BaseException], Exception | None]


_WIRE_METHODS = {
    None: "fetch_raw_json_value",
    "json_bytes": "fetch_json_bytes",
    "msgpack_bytes": "fetch_msgpack_bytes",
}

_CONNECTION_CAP_CACHE: WeakIdentityCache[str, tuple[bool, bool, bool, bool, bool]] = WeakIdentityCache()


def _connection_capabilities(connection: Any) -> tuple[bool, bool, bool, bool, bool]:
    """Return cached ``(execute_many, fetch_structs, fetch_json_bytes, fetch_msgpack_bytes, fetch_raw_json_value)`` flags."""
    conn_cls = type(connection)
    inst_dict = getattr(connection, "__dict__", None)
    if (
        inst_dict
        or getattr(conn_cls, "__getattr__", None) is not None
        or getattr(conn_cls, "__getattribute__", None) is not object.__getattribute__
    ):
        return (
            callable(getattr(connection, "execute_many", None)),
            getattr(connection, "fetch_structs", None) is not None,
            getattr(connection, "fetch_json_bytes", None) is not None,
            getattr(connection, "fetch_msgpack_bytes", None) is not None,
            getattr(connection, "fetch_raw_json_value", None) is not None,
        )
    cached = _CONNECTION_CAP_CACHE.get(conn_cls, "")
    if cached is not None:
        return cached
    caps = (
        callable(getattr(connection, "execute_many", None)),
        getattr(connection, "fetch_structs", None) is not None,
        getattr(connection, "fetch_json_bytes", None) is not None,
        getattr(connection, "fetch_msgpack_bytes", None) is not None,
        getattr(connection, "fetch_raw_json_value", None) is not None,
    )
    _CONNECTION_CAP_CACHE.set(conn_cls, "", caps)
    return caps


class _WireProjection(msgspec.Struct, frozen=True):
    """Encode on the active connection within SQLSpec's transaction and observer lifecycle."""

    format: WireFormat | None
    status: int

    def prepare(
        self,
        driver: "BaseSyncDriver | BaseAsyncDriver",
        statement: "Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        config: StatementConfig | None,
        kwargs: dict[str, Any],
    ) -> SQL:
        """Attach the projection to this statement only, including pre-built SQL objects."""
        prepared = driver.prepare_statement(statement, parameters, statement_config=config, kwargs=kwargs)
        effective = prepared.statement_config
        if effective.enable_parsing and not prepared.returns_rows():
            return prepared
        options = {**(effective.execution_args or {}), "vertebra_wire": self}
        return prepared.copy(statement_config=effective.replace(execution_args=options))

    def fetch(self, connection: Any, sql: str, params: Any) -> Any:
        """Return a native response or the corresponding asynchronous operation."""
        fetch = getattr(connection, _WIRE_METHODS[self.format])
        return fetch(sql, params, status=self.status)

    def result(
        self,
        driver: "BaseSyncDriver | BaseAsyncDriver",
        cursor: Any,
        response: RawJsonResponse | RawMsgPackResponse | None,
    ) -> ExecutionResult:
        """Report the native row count to SQLSpec without interpreting column values."""
        count = response._row_count if response is not None else 0
        return driver.create_execution_result(
            cursor, is_select_result=True, data_row_count=count, special_data={"vertebra_wire": response}
        )


def _json_column_config(
    driver: "BaseSyncDriver | BaseAsyncDriver", config: StatementConfig | None, *, raw: bool
) -> StatementConfig | None:
    """Request typed JSON cells while preserving SQLSpec observers and transaction hooks."""
    if not callable(getattr(driver.connection, "fetch_raw_json_value", None)):
        return None
    return projection_config(config or driver.statement_config, raw=raw)


def _project_json_rows(
    driver: "BaseSyncDriver | BaseAsyncDriver", cursor: Any, rows: list[Any], names: tuple[str, ...], mode: str
) -> ExecutionResult:
    """Decode only cells the engine identified as JSON, leaving TEXT intact."""
    if mode == "decode":
        for index, row in enumerate(rows):
            rows[index] = tuple(
                decode_json(memoryview(cell)) if isinstance(cell, msgspec.Raw) else cell for cell in row
            )
    return driver.create_execution_result(
        cursor,
        selected_data=rows,
        column_names=list(names),
        data_row_count=len(rows),
        is_select_result=True,
        row_format="tuple",
    )


def _projection_query(
    driver: "BaseSyncDriver | BaseAsyncDriver",
    statement: Any,
    parameters: tuple[Any, ...],
    config: StatementConfig | None,
    kwargs: dict[str, Any],
) -> tuple[SQL, str, Any]:
    prepared = driver.prepare_statement(
        statement, parameters, statement_config=config or driver.statement_config, kwargs=kwargs
    )
    if not prepared.is_processed:
        prepared.compile()
    sql, binds = driver._compiled_sql(prepared, prepared.statement_config)
    if driver._stmt_cache_enabled and type(statement) is str and not kwargs:
        driver._cache_statement(prepared)
    return prepared, sql, binds


def _class_uses_standard_dispatch(cls: type[Any], owner: type[Any]) -> bool:
    """Return whether ``cls`` preserves every cache-hit hook identity of ``owner``."""
    return (
        cls.build_statement_result is owner.build_statement_result
        and cls.create_execution_result is owner.create_execution_result
        and cls.dispatch_statement_execution is owner.dispatch_statement_execution
        and cls.dispatch_special_handling is owner.dispatch_special_handling
        and cls.dispatch_execute is owner.dispatch_execute
        and cls.execute is owner.execute
    )


def _uses_standard_dispatch(driver: "BaseSyncDriver | BaseAsyncDriver") -> bool:
    """SQLSpec's cache hook guard omits custom dispatch and result builders."""
    cls = type(driver)
    cached = cls._standard_dispatch
    if cached is not None:
        return cached
    result = _class_uses_standard_dispatch(cls, driver._cache_hit_owner())
    cls._standard_dispatch = result
    return result


def _native_projection(
    driver: "BaseSyncDriver | BaseAsyncDriver",
    name: str,
    bound: Callable[..., Any] | None = None,
) -> Callable[..., Any] | None:
    if driver.connection is _CLOSED_CONNECTION:
        raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
    if not driver._native_projections_enabled or driver._auto_begin_on_write or not driver.observability.is_idle:
        return None
    if driver.connection is driver._bound_connection:
        return bound if bound is not None else getattr(driver.connection, name, None)
    return getattr(driver.connection, name, None)


def _wire_projection(
    driver: "BaseSyncDriver | BaseAsyncDriver",
    format: WireFormat | None,
    status: int,
) -> Callable[..., Any] | _WireProjection | None:
    """Use native encoding directly or within SQLSpec dispatch when its lifecycle is active."""
    if driver.connection is _CLOSED_CONNECTION:
        raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
    if not driver._native_projections_enabled:
        return None
    if driver.connection is driver._bound_connection:
        if format is None:
            fetch: Callable[..., Any] | None = driver._fetch_raw_json_value_fn
        elif format == "json_bytes":
            fetch = driver._fetch_json_bytes_fn
        else:
            fetch = driver._fetch_msgpack_bytes_fn
    else:
        fetch = getattr(driver.connection, _WIRE_METHODS[format], None)
    if fetch is not None and (driver._auto_begin_on_write or not driver.observability.is_idle):
        return _WireProjection(format, checked_status(status))
    return fetch


def _map_cached_error(exc: Exception, custom_mapper: ExceptionMapper) -> Exception | None:
    """Map native exceptions from cached executors while preserving existing SQLSpecError values."""
    if isinstance(exc, SQLSpecError):
        return None
    return custom_mapper(exc) or map_native_database_exception(exc)


class BaseSyncDriver(SyncProjection):
    """Base synchronous SQLSpec adapter implementing template-method execution over Vertebra drivers."""

    __slots__ = (
        "__weakref__",
        "_bound_connection",
        "_data_dictionary",
        "_driver_closed",
        "_driver_finalizer",
        "_exception_handler",
        "_fetch_json_bytes_fn",
        "_fetch_msgpack_bytes_fn",
        "_fetch_raw_json_value_fn",
        "_fetch_structs_fn",
        "_native_projections_enabled",
        "_shared_pool",
    )

    dialect: Any = "generic"
    _cache_hit_supports_list_names: ClassVar[bool] = False
    _data_dictionary_cls: ClassVar[type[Any] | None] = None
    _enable_raw_select_executor: ClassVar[bool] = False
    _execution_parameter_style: ClassVar[ParameterStyle | None] = None
    _standard_dispatch: ClassVar[bool | None] = True
    _SAVEPOINT_SQL: ClassVar[tuple[str, str, str]] = (
        "SAVEPOINT {name}",
        "RELEASE SAVEPOINT {name}",
        "ROLLBACK TO SAVEPOINT {name}",
    )
    _arrow_execution_options: ClassVar[tuple[str, ...]] = (
        "return_format",
        "native_only",
        "batch_size",
        "arrow_schema",
    )

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        if cls._cache_hit_owner is BaseSyncDriver._cache_hit_owner:
            cls._standard_dispatch = _class_uses_standard_dispatch(cls, BaseSyncDriver)
        else:
            cls._standard_dispatch = None

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: dict[str, Any] | None = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize adapter over a native Vertebra driver preserving explicit statement configs."""
        resolved_cfg = statement_config if statement_config is not None else self._default_statement_config()
        super().__init__(connection, resolved_cfg, driver_features, observability)
        self._shared_pool: bool = shared_pool
        self._driver_closed: bool = False
        self._driver_finalizer: weakref.finalize[Any, Any] | None = None
        self._data_dictionary: Any = None
        self._exception_handler: _DeferredSyncExceptionHandler | None = None
        self._bound_connection: Any = connection
        self._fetch_structs_fn: Callable[..., Any] | None = None
        self._fetch_json_bytes_fn: Callable[..., Any] | None = None
        self._fetch_msgpack_bytes_fn: Callable[..., Any] | None = None
        self._fetch_raw_json_value_fn: Callable[..., Any] | None = None
        callables = self._cache_hit_callables()
        standard_dispatch = _uses_standard_dispatch(self)
        execute_many_fn: Callable[..., Any] | None = None
        has_exec_many, has_structs, has_json_bytes, has_msgpack_bytes, has_raw_json = _connection_capabilities(
            connection
        )
        if callables is not None and standard_dispatch:
            if type(self).dispatch_execute_many is BaseSyncDriver.dispatch_execute_many and has_exec_many:
                candidate_many = getattr(connection, "execute_many", None)
                if callable(candidate_many):
                    execute_many_fn = candidate_many
            cache_state: _CacheHitState = (
                callables[0],
                callables[1],
                self._map_exception,
                self._cache_hit_supports_list_names,
                execute_many_fn,
                connection,
            )
            self._native_projections_enabled = self.set_cached_statement_executor(
                BaseSyncDriver._run_cached_statement,
                state=cache_state,
                owner=self._cache_hit_owner(),
            )
        else:
            self._native_projections_enabled = False
        if self._native_projections_enabled:
            self._fetch_structs_fn = connection.fetch_structs if has_structs else None
            self._fetch_json_bytes_fn = connection.fetch_json_bytes if has_json_bytes else None
            self._fetch_msgpack_bytes_fn = connection.fetch_msgpack_bytes if has_msgpack_bytes else None
            self._fetch_raw_json_value_fn = connection.fetch_raw_json_value if has_raw_json else None
            if self._enable_raw_select_executor:
                self._raw_select_executor = BaseSyncDriver._run_raw_select
            if execute_many_fn is not None:
                self._execute_many_hit_executor = BaseSyncDriver._run_cached_execute_many

    @property
    def native_driver(self) -> Any:
        """Follow SQLSpec's connection lease, including its closed-session sentinel."""
        return self.connection

    @property
    def data_dictionary(self) -> Any:
        """Return adapter metadata dictionary or `None` when generic."""
        cls = self._data_dictionary_cls
        if cls is None:
            return None
        cached = self._data_dictionary
        if cached is None:
            cached = cls()
            self._data_dictionary = cached
        return cached

    def handle_database_exceptions(self) -> "_DeferredSyncExceptionHandler":
        """Return synchronous deferred exception handler compatible with SQLSpec's dispatcher."""
        handler = self._exception_handler
        if handler is None:
            handler = _DeferredSyncExceptionHandler(self._map_exception)
            self._exception_handler = handler
        else:
            handler.pending_exception = None
        return handler

    def with_cursor(self, connection: Any) -> AbstractContextManager[Any]:
        """Return a native cursor context opening one cursor on `connection`."""
        return _DriverSyncCursorContext(connection)

    def dispatch_execute(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a single compiled statement against the Vertebra native cursor."""
        sql, params = self._compiled_sql(statement, statement.statement_config)
        options = statement.statement_config.execution_args
        if options and isinstance(wire := options.get("vertebra_wire"), _WireProjection):
            response = wire.fetch(self.connection, sql, params)
            return wire.result(self, cursor, response)
        if options and (mode := options.get("vertebra_json")) and statement.returns_rows():
            rows, names = self.connection.execute_with_description(sql, params, json_decode_mode="raw")
            return _project_json_rows(self, cursor, rows, names, mode)
        cursor.execute(sql, params or ())
        description = cursor.description
        if description is not None:
            rows = cursor.fetchall()
            return self.create_execution_result(
                cursor,
                selected_data=rows,
                column_names=[column[0] for column in description],
                data_row_count=len(rows),
                is_select_result=True,
                row_format="tuple",
                last_inserted_id=BaseSyncDriver._normalize_last_inserted_id(cursor.lastrowid),
            )
        return self.create_execution_result(
            cursor,
            rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount),
            last_inserted_id=BaseSyncDriver._normalize_last_inserted_id(cursor.lastrowid),
        )

    def dispatch_execute_many(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a single statement across multiple compiled parameter sets."""
        sql, prepared = self._compiled_sql(statement, statement.statement_config)
        if not prepared:
            return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)
        cursor.executemany(sql, prepared)
        return self.create_execution_result(
            cursor,
            rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount),
            is_many_result=True,
        )

    def dispatch_select_stream(self, statement: SQL, chunk_size: int) -> SyncRowStream[dict[str, Any]] | None:
        """Return a native chunked `SyncRowStream` when the underlying driver provides `stream_arrow_batches`."""
        if not callable(getattr(self.connection, "stream_arrow_batches", None)):
            return None
        sql, params = self._compiled_sql(statement, statement.statement_config)
        return SyncRowStream(_DriverSyncRowSource(self.connection, sql, params or None, chunk_size))

    def select_raw_json_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: StatementConfig | None = None,
        response_status: int = 200,
        **kwargs: Any,
    ) -> RawJsonResponse:
        """Return one JSON document verbatim, distinguishing SQL NULL from no rows."""
        fetch = _wire_projection(self, None, response_status)
        if isinstance(fetch, _WireProjection):
            prepared = fetch.prepare(self, statement, parameters, statement_config, kwargs)
            result = self.dispatch_statement_execution(prepared, self.connection)
            encoded: RawJsonResponse | None = result.metadata.get("vertebra_wire")
            return encoded if encoded is not None else raw_json_response(result, response_status)
        if fetch is None:
            return super().select_raw_json_value(
                statement, *parameters, statement_config=statement_config, response_status=response_status, **kwargs
            )
        hit = lookup_projection_cache_hit(
            self, statement, parameters, statement_config, kwargs, require_returns_rows=True
        )
        if hit is not None:
            sql, seq_params, _ = hit
            params: Any = seq_params or None
        else:
            _, sql, params = _projection_query(self, statement, parameters, statement_config, kwargs)
        try:
            response: RawJsonResponse | None = fetch(sql, params, status=response_status)
        except Exception as exc:
            mapped = _map_cached_error(exc, self._map_exception)
            if mapped is None:
                raise
            raise mapped from exc
        if response is None:
            msg = "No rows found"
            raise NotFoundError(msg)
        return response

    def execute_many(
        self,
        statement: Any,
        /,
        parameters: Sequence[Any],
        *filters: Any,
        statement_config: StatementConfig | None = None,
        **kwargs: Any,
    ) -> SQLResult:
        """Execute a batched statement preserving filters attached alongside prebuilt `SQL` objects."""
        if isinstance(statement, SQL) and filters:
            config = statement_config or self.statement_config
            base_statement = self.prepare_statement(statement, filters, statement_config=config, kwargs=kwargs)
            declared = getattr(base_statement, "declared_parameters", None)
            sql_kwargs: dict[str, Any] = {"statement_config": config}
            if declared:
                sql_kwargs["declared_parameters"] = declared
            filtered_statement = SQL(
                base_statement.raw_expression or base_statement.raw_sql,
                **sql_kwargs,
            )
            return super().execute_many(
                filtered_statement,
                parameters,
                statement_config=config,
                **kwargs,
            )
        return super().execute_many(
            statement,
            parameters,
            *filters,
            statement_config=statement_config,
            **kwargs,
        )

    def select_to_arrow(
        self,
        statement: Any,
        /,
        *parameters: Any,
        statement_config: StatementConfig | None = None,
        return_format: Literal["table", "reader", "batch", "batches"] = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any | None = None,
        **kwargs: Any,
    ) -> ArrowResult:
        """Execute a query returning zero-copy `ArrowCursor` / PyArrow structures wrapped in `ArrowResult`."""
        if self.connection is _CLOSED_CONNECTION:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        arrow_fn = getattr(self.connection, "select_to_arrow", None)
        if callable(arrow_fn):
            hit = lookup_projection_cache_hit(
                self, statement, parameters, statement_config, kwargs, require_returns_rows=True
            )
            if hit is not None:
                sql, seq_params, cached = hit
                params: Any = seq_params or None
                sql_statement = self._build_cached_statement(
                    cast("str", statement),
                    seq_params,
                    cached,
                    seq_params,
                    params_are_simple=True,
                    compiled_sql=sql,
                )
            else:
                sql_statement = self.prepare_statement(
                    statement,
                    parameters,
                    statement_config=statement_config or self.statement_config,
                    kwargs=kwargs,
                )
                if not sql_statement.is_processed:
                    sql_statement.compile()
                sql, compiled_params = self._compiled_sql(sql_statement, sql_statement.statement_config)
                if self._stmt_cache_enabled and type(statement) is str and not kwargs:
                    self._cache_statement(sql_statement)
                params = compiled_params or None
            arrow_options = self._arrow_call_options(arrow_fn, batch_size)
            raw = arrow_fn(sql, params, **arrow_options) if params is not None else arrow_fn(sql, **arrow_options)
            arrow_data: Any = None
            try:
                arrow_data, table_rows = self._coerce_arrow_payload(
                    raw,
                    return_format=return_format,
                    batch_size=batch_size,
                    arrow_schema=arrow_schema,
                )
                rows_affected = raw.row_count if isinstance(raw, ArrowCursor) else table_rows
            finally:
                if raw is not arrow_data:
                    release_fn = getattr(raw, "release", None)
                    if callable(release_fn):
                        with contextlib.suppress(OSError):
                            release_fn()
            return create_arrow_result(
                statement=sql_statement,
                data=arrow_data,
                rows_affected=rows_affected,
            )
        if native_only:
            msg = f"Adapter '{type(self).__name__}' does not support native Arrow results"
            raise ImproperConfigurationError(msg)
        return super().select_to_arrow(
            statement,
            *parameters,
            statement_config=statement_config,
            return_format=return_format,
            native_only=False,
            batch_size=batch_size,
            arrow_schema=arrow_schema,
            **kwargs,
        )

    def select_to_storage(
        self,
        statement: SQL | str,
        destination: "StorageDestination",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: StatementConfig | None = None,
        partitioner: dict[str, object] | None = None,
        format_hint: "StorageFormat | None" = None,
        telemetry: "StorageTelemetry | None" = None,
        **kwargs: Any,
    ) -> "StorageBridgeJob":
        """Stream a SELECT query directly into object storage via `_select_for_storage` and `_write_storage_result`."""
        arrow_result = self._select_for_storage(statement, *parameters, statement_config=statement_config, **kwargs)
        sync_pipeline = self._storage_pipeline()
        telemetry_payload = self._write_storage_result(
            arrow_result,
            destination,
            format_hint=format_hint,
            pipeline=sync_pipeline,
        )
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    def stream_arrow_batches(
        self,
        statement: Any,
        /,
        *parameters: Any,
        statement_config: StatementConfig | None = None,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> Iterator[Any]:
        """Yield Arrow record batches or dict chunks from the wrapped synchronous Vertebra driver."""
        if self.connection is _CLOSED_CONNECTION:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        stream_fn = getattr(self.connection, "stream_arrow_batches", None)
        if callable(stream_fn):
            hit = lookup_projection_cache_hit(
                self, statement, parameters, statement_config, kwargs, require_returns_rows=True
            )
            if hit is not None:
                sql, seq_params, _ = hit
                yield from cast("Iterator[Any]", stream_fn(sql, seq_params or None, batch_size=batch_size))
                return
            sql_statement = self.prepare_statement(
                statement,
                parameters,
                statement_config=statement_config or self.statement_config,
                kwargs=kwargs,
            )
            sql, compiled_params = self._compiled_sql(sql_statement, sql_statement.statement_config)
            if self._stmt_cache_enabled and type(statement) is str and not kwargs:
                self._cache_statement(sql_statement)
            yield from cast("Iterator[Any]", stream_fn(sql, compiled_params or None, batch_size=batch_size))
            return
        sql_statement = self.prepare_statement(
            statement,
            parameters,
            statement_config=statement_config or self.statement_config,
            kwargs=kwargs,
        )
        arrow_res = self.select_to_arrow(sql_statement, statement_config=sql_statement.statement_config)
        data = arrow_res.data
        if hasattr(data, "to_batches"):
            yield from data.to_batches(max_chunksize=batch_size)
        elif data:
            yield data

    def execute_stack(
        self,
        stack: StatementStack,
        *,
        continue_on_error: bool = False,
    ) -> tuple[StackResult, ...]:
        """Execute a `StatementStack` using native pipelining when eligible, else `SyncDriverAdapterBase` fallback."""
        raw_stack: Any = stack
        if not isinstance(raw_stack, StatementStack):
            raise TypeError("execute_stack expects a StatementStack instance")
        if not stack:
            raise ValueError("Cannot execute an empty StatementStack")
        operations = stack.operations
        if (
            isinstance(self.connection, SyncPipelineCapable)
            and not continue_on_error
            and len(operations) > 1
            and all(op.method == "execute" for op in operations)
        ):
            prepared: list[tuple[SQL, str, Any]] = []
            for op in operations:
                op_kwargs = dict(op.keyword_arguments or {})
                stmt_cfg = op_kwargs.pop("statement_config", None)
                prepared_stmt = self.prepare_statement(
                    op.statement,
                    op.arguments,
                    statement_config=stmt_cfg or self.statement_config,
                    kwargs=op_kwargs,
                )
                sql, compiled_params = self._compiled_sql(prepared_stmt, prepared_stmt.statement_config)
                prepared.append((prepared_stmt, sql, compiled_params or None))
            exc_handler = self.handle_database_exceptions()
            with exc_handler, self.connection.pipeline() as pipe:
                for prepared_stmt, sql, params in prepared:
                    if prepared_stmt.returns_rows():
                        pipe.select(sql, params)
                    else:
                        pipe.execute(sql, params)
                raw_results = pipe.results()
                return tuple(
                    StackResult.from_sql_result(
                        SQLResult(
                            statement=prepared_stmt,
                            data=result,
                            rows_affected=len(result),
                            operation_type=prepared_stmt.operation_type,
                        )
                    )
                    if isinstance(result, list)
                    else StackResult(rows_affected=int(result))
                    for (prepared_stmt, _, _), result in zip(prepared, raw_results, strict=True)
                )
            self._check_pending_exception(exc_handler)
        return super().execute_stack(stack, continue_on_error=continue_on_error)

    def apply_tenant_predicate(self, predicate: TenantPredicate) -> str:
        """Refuse session-level RLS predicates unless implemented by the owning engine adapter."""
        msg = f"Tenant session enforcement is unsupported for {self.dialect}"
        raise NotSupportedError(msg)

    def begin(self) -> None:
        """Begin a transaction on the native Vertebra driver."""
        begin_fn = getattr(self.connection, "begin", None)
        if callable(begin_fn):
            begin_fn()

    def commit(self) -> None:
        """Commit the active transaction on the native Vertebra driver."""
        commit_fn = getattr(self.connection, "commit", None)
        if callable(commit_fn):
            commit_fn()

    def rollback(self) -> None:
        """Roll back the active transaction on the native Vertebra driver."""
        rollback_fn = getattr(self.connection, "rollback", None)
        if callable(rollback_fn):
            rollback_fn()

    def create_savepoint(self, name: str) -> None:
        """Create a named savepoint via the native driver or configured savepoint SQL."""
        valid = validate_savepoint_name(name)
        for attr in ("create_savepoint", "savepoint"):
            fn = getattr(self.connection, attr, None)
            if callable(fn):
                fn(valid)
                return
        sql = self._SAVEPOINT_SQL[0]
        if sql:
            self.connection.execute(sql.format(name=valid))

    def release_savepoint(self, name: str) -> None:
        """Release a named savepoint via the native driver or configured savepoint SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "release_savepoint", None)
        if callable(fn):
            fn(valid)
            return
        sql = self._SAVEPOINT_SQL[1]
        if sql:
            self.connection.execute(sql.format(name=valid))

    def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a named savepoint via the native driver or configured savepoint SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "rollback_to_savepoint", None)
        if callable(fn):
            fn(valid)
            return
        sql = self._SAVEPOINT_SQL[2]
        if sql:
            self.connection.execute(sql.format(name=valid))

    def close(self) -> None:
        """Release the underlying native driver, respecting shared-pool reference counts."""
        should_close, is_shared = SyncAdapterConfig._claim_driver_close(self)
        if not should_close:
            return
        native = self.connection
        if native is None:
            return
        close_fn = getattr(native, "close", None)
        if callable(close_fn):
            close_fn()
        if is_shared:
            SyncAdapterConfig._evict_closed_from_default_registry(native)

    def collect_rows(self, cursor: Any, fetched: list[Any]) -> tuple[list[Any], list[str], int]:
        """Collect rows and column names from a native cursor for direct cache-hit paths."""
        description = cursor.description
        if description is None:
            return [], [], 0
        return fetched, [column[0] for column in description], len(fetched)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Resolve affected row count from native driver cursor attributes."""
        return BaseSyncDriver._normalize_rowcount(cursor.rowcount)

    def _mark_closed(self) -> None:
        """Clear bound native projection callables and replace ``connection`` with ``_CLOSED_CONNECTION``."""
        self._bound_connection = None
        self._fetch_structs_fn = None
        self._fetch_json_bytes_fn = None
        self._fetch_msgpack_bytes_fn = None
        self._fetch_raw_json_value_fn = None
        self._execute_many_hit_executor = None
        super()._mark_closed()

    def _statement_cache_size(self) -> int:
        """Preserve custom execution and result hooks on repeated statements."""
        return super()._statement_cache_size() if _uses_standard_dispatch(self) else 0

    def _execute_projection(
        self,
        statement: "Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        statement_config: StatementConfig | None,
        kwargs: dict[str, Any],
        return_format: WireFormat | None,
        json_decode_mode: JsonMode,
    ) -> SQLResult | RawJsonResponse | RawMsgPackResponse:
        if return_format is not None:
            status = response_status(kwargs)
            fetch = _wire_projection(self, return_format, status)
            if fetch is None:
                config = _json_column_config(self, statement_config, raw=False)
                result = SyncDriverAdapterBase.execute(
                    self, statement, *parameters, statement_config=config or statement_config, **kwargs
                )
            elif isinstance(fetch, _WireProjection):
                prepared = fetch.prepare(self, statement, parameters, statement_config, kwargs)
                result = self.dispatch_statement_execution(prepared, self.connection)
                encoded: RawJsonResponse | RawMsgPackResponse | None = result.metadata.get("vertebra_wire")
                if encoded is not None:
                    return encoded
            else:
                hit = lookup_projection_cache_hit(
                    self, statement, parameters, statement_config, kwargs, require_returns_rows=False
                )
                if hit is not None:
                    sql, seq_params, _ = hit
                    params: Any = seq_params or None
                else:
                    _, sql, params = _projection_query(self, statement, parameters, statement_config, kwargs)
                try:
                    response: RawJsonResponse | RawMsgPackResponse = fetch(sql, params, status=status)
                except Exception as exc:
                    mapped = _map_cached_error(exc, self._map_exception)
                    if mapped is None:
                        raise
                    raise mapped from exc
                return response
            return wire_response(result.get_data() if result.data else [], return_format, status)

        if _native_projection(self, "fetch_raw_json_value", self._fetch_raw_json_value_fn) is None:
            config = _json_column_config(self, statement_config, raw=True)
            result = SyncDriverAdapterBase.execute(
                self, statement, *parameters, statement_config=config or statement_config, **kwargs
            )
            return result if config is not None else raw_result(result)
        hit = lookup_projection_cache_hit(
            self, statement, parameters, statement_config, kwargs, require_returns_rows=True
        )
        if hit is not None:
            sql, seq_params, cached = hit
            try:
                rows, names = self.connection.execute_with_description(sql, seq_params or None, json_decode_mode="raw")
            except Exception as exc:
                mapped = _map_cached_error(exc, self._map_exception)
                if mapped is None:
                    raise
                raise mapped from exc
            return SQLResult.create_cached_select(
                cast("str", statement),
                self.statement_config,
                cached.processed_state,
                sql,
                seq_params,
                rows,
                names if type(names) is list else list(names),
                len(rows),
                "tuple",
                None,
            )
        prepared, sql, params = _projection_query(self, statement, parameters, statement_config, kwargs)
        if not prepared.returns_rows():
            return self.dispatch_statement_execution(prepared, self.connection)
        try:
            rows, names = self.connection.execute_with_description(sql, params, json_decode_mode="raw")
        except Exception as exc:
            mapped = _map_cached_error(exc, self._map_exception)
            if mapped is None:
                raise
            raise mapped from exc
        return SQLResult(
            statement=prepared,
            data=rows,
            column_names=names if type(names) is list else list(names),
            rows_affected=len(rows),
            row_format="tuple",
            operation_type=prepared.operation_type,
        )

    def _select_structs(
        self,
        statement: "Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        config: StatementConfig | None,
        kwargs: dict[str, Any],
        schema_type: type[Any],
        mode: JsonMode,
        *,
        one: bool,
        optional: bool,
    ) -> Any:
        if mode != "decode":
            validate_projection(None, mode)
        fetch = _native_projection(self, "fetch_structs", self._fetch_structs_fn)
        if fetch is None:
            result = self.execute(statement, *parameters, statement_config=config, json_decode_mode=mode, **kwargs)
            return hydrate_result(result, schema_type, one=one, optional=optional)
        hit = lookup_projection_cache_hit(self, statement, parameters, config, kwargs, require_returns_rows=True)
        if hit is not None:
            sql, seq_params, _ = hit
            params: Any = seq_params or None
        else:
            _, sql, params = _projection_query(self, statement, parameters, config, kwargs)
        try:
            rows = fetch(sql, params, schema_type, json_decode_mode=mode)
        except Exception as exc:
            mapped = _map_cached_error(exc, self._map_exception)
            if mapped is None:
                raise
            raise mapped from exc
        return single_row(rows, optional=optional) if one else rows

    @staticmethod
    def _build_statement_config(
        dialect: str,
        execution_style: ParameterStyle | None = None,
        *,
        default_style: ParameterStyle = ParameterStyle.QMARK,
        supported_styles: Collection[ParameterStyle] | None = None,
        supported_execution_styles: Collection[ParameterStyle] | None = None,
        preserve_parameter_format: bool = True,
        enable_caching: bool | None = None,
    ) -> StatementConfig:
        """Construct a default `StatementConfig` configured for the adapter's native bind syntax."""
        return native_statement_config(
            dialect,
            execution_style,
            default_style=default_style,
            supported_styles=supported_styles,
            supported_execution_styles=supported_execution_styles,
            preserve_parameter_format=preserve_parameter_format,
            enable_caching=enable_caching,
        )

    @staticmethod
    def _is_google_api_exception(exc: BaseException) -> bool:
        """Check whether `exc` originates from `google.api_core` or `google.cloud` without importing them."""
        return is_google_api_exception(exc)

    @staticmethod
    def _map_native_database_exception(exc: BaseException) -> Exception | None:
        """Map Vertebra native `DatabaseError` / `GoogleCloudError` hierarchy exceptions to `sqlspec.exceptions.*`."""
        return map_native_database_exception(exc)

    @staticmethod
    def _coerce_arrow_payload(
        arrow_table: Any,
        *,
        return_format: str,
        batch_size: int | None,
        arrow_schema: Any,
        require_pyarrow: bool = False,
    ) -> tuple[Any, int]:
        """Format an Arrow table into the caller's requested `return_format`.

        Returns:
            The formatted payload and the row count of the materialized table, taken before the
            table is wrapped into batches or a reader so the count stays accurate for every format.
        """
        pa = ensure_pyarrow() if require_pyarrow else import_optional("pyarrow")
        table = arrow_table
        if hasattr(table, "to_arrow_table"):
            table = table.to_arrow_table()
        elif hasattr(table, "read_all"):
            table = table.read_all()

        if require_pyarrow and pa is not None and not isinstance(table, pa.Table):
            if hasattr(arrow_table, "to_arrow_ipc"):
                ipc_bytes = arrow_table.to_arrow_ipc()
                with pa.ipc.open_stream(ipc_bytes) as reader:
                    table = reader.read_all()
            else:
                table = pa.Table.from_pylist(list(arrow_table or ()))

        if arrow_schema is not None and pa is not None and hasattr(table, "cast"):
            table = table.cast(arrow_schema)

        row_count = BaseSyncDriver._table_row_count(table)
        if return_format == "table":
            return table, row_count
        if pa is None or not hasattr(table, "to_batches"):
            return table, row_count

        batches = table.to_batches(max_chunksize=batch_size) if batch_size is not None else table.to_batches()
        if return_format == "batch":
            if batches:
                return batches[0], row_count
            if require_pyarrow:
                return table.slice(0, 0), row_count
            return pa.RecordBatch.from_pydict({name: [] for name in table.column_names}, schema=table.schema), row_count
        if return_format == "batches":
            return list(batches), row_count
        if return_format == "reader":
            return pa.RecordBatchReader.from_batches(table.schema, batches), row_count
        return table, row_count

    @staticmethod
    def _arrow_call_options(arrow_fn: Callable[..., Any], batch_size: int | None) -> dict[str, Any]:
        """Return the keyword options to pass to a connection's native Arrow entry point.

        `batch_size` is forwarded only when the entry point declares it as a named parameter, so
        connections that fold unknown keywords into statement execution never receive it.
        """
        if batch_size is None:
            return {}
        return {"batch_size": batch_size} if BaseSyncDriver._callable_accepts_param(arrow_fn, "batch_size") else {}

    @staticmethod
    def _callable_accepts_param(
        fn: Callable[..., Any],
        param_name: str,
        *,
        allow_var_keyword: bool = False,
        on_error: bool = False,
    ) -> bool:
        """Return True when ``fn`` declares ``param_name`` in its signature using a cached lookup."""
        return callable_accepts_param(fn, param_name, allow_var_keyword=allow_var_keyword, on_error=on_error)

    @staticmethod
    def _table_row_count(table: Any) -> int:
        """Extract row count from an Arrow table, batch, or sequence."""
        if hasattr(table, "num_rows"):
            return int(table.num_rows)
        if hasattr(table, "__len__"):
            return len(table)
        return 0

    def _map_exception(self, exc: BaseException) -> Exception | None:
        """Override in engine drivers to apply engine-specific error code mappings before fallback."""
        return None

    @staticmethod
    def _single_call_pair(
        target: Any, fetch_name: str, dml_name: str
    ) -> tuple[Callable[..., Any], Callable[..., Any]] | None:
        """Return the two bound single-call methods of `target`, or `None` when either is missing."""
        fetch_rows = getattr(target, fetch_name, None)
        run_dml = getattr(target, dml_name, None)
        if not callable(fetch_rows) or not callable(run_dml):
            return None
        return fetch_rows, run_dml

    @staticmethod
    def _normalize_rowcount(value: Any) -> int:
        """Return a non-negative integer row count, rejecting `bool` and non-integer sentinels."""
        if isinstance(value, bool) or not isinstance(value, int):
            return 0
        return max(0, value)

    @staticmethod
    def _normalize_last_inserted_id(value: Any) -> int | str | None:
        """Return a normalized `int` or non-empty `str` last inserted identifier, rejecting `bool`."""
        if isinstance(value, bool):
            return None
        if isinstance(value, str):
            return value or None
        if isinstance(value, int):
            return value
        return None

    def _cache_hit_owner(self) -> type[SyncDriverAdapterBase]:
        """Return the driver class whose cache-hit hook identities guard executor registration."""
        return BaseSyncDriver

    def _cache_hit_callables(self) -> tuple[Callable[..., Any], Callable[..., Any]] | None:
        """Return the row fetch and statement run the cache-hit executor calls.

        Returns:
            The native driver's `execute_with_description` and `execute_dml`, or `None` to register no executor.
        """
        return self._single_call_pair(self.native_driver, "execute_with_description", "execute_dml")

    @staticmethod
    def _run_cached_statement(
        connection: Any,
        sql: str,
        params: Any,
        cached: "CachedQuery",
        statement_config: StatementConfig,
        state: "_CacheHitState",
    ) -> SQLResult:
        """Run a cached statement with one driver call and build its result.

        Args:
            connection: The native driver. Unused; the callables in `state` are bound to it.
            sql: Raw SQL text the caller passed.
            params: Parameters the caller passed, already valid for the compiled SQL.
            cached: Cached compilation of `sql`.
            statement_config: Statement configuration the result uses to rebuild its statement.
            state: Row fetch, statement run, and error mapper chosen at construction.

        Returns:
            The statement result.

        Raises:
            SQLSpecError: Mapped from a native error, with the native error as its cause.
        """
        compiled_sql = cached.compiled_sql
        try:
            if cached.operation_profile.returns_rows:
                rows, names = (
                    state[0](compiled_sql, params or (), list_names=True)
                    if state[3]
                    else state[0](compiled_sql, params or ())
                )
                return SQLResult.create_cached_select(
                    sql,
                    statement_config,
                    cached.processed_state,
                    compiled_sql,
                    params,
                    rows,
                    names if type(names) is list else list(names),
                    len(rows),
                    "tuple",
                    None,
                )
            rowcount, lastrowid = state[1](compiled_sql, params or ())
        except Exception as exc:
            mapped = _map_cached_error(exc, state[2])
            if mapped is None:
                raise
            raise mapped from exc
        affected_rows = BaseSyncDriver._normalize_rowcount(rowcount)
        operation_type = cached.operation_type
        if operation_type != "INSERT" or affected_rows <= 0:
            return DMLResult(operation_type, affected_rows, None)
        return DMLResult(operation_type, affected_rows, BaseSyncDriver._normalize_last_inserted_id(lastrowid))

    @staticmethod
    def _run_raw_select(
        connection: Any,
        sql: str,
        params: Any,
        cached: "CachedQuery",
        statement_config: StatementConfig,
        state: "_CacheHitState",
    ) -> tuple[list[Any], list[str], Literal["tuple"]] | None:
        """Run a warm cached SELECT directly into raw rows without allocating a SQLResult."""
        _ = (connection, sql, statement_config)
        if not cached.operation_profile.returns_rows:
            return None
        try:
            rows, names = (
                state[0](cached.compiled_sql, params or (), list_names=True)
                if state[3]
                else state[0](cached.compiled_sql, params or ())
            )
        except Exception as exc:
            mapped = _map_cached_error(exc, state[2])
            if mapped is None:
                raise
            raise mapped from exc
        return (rows, names if type(names) is list else list(names), "tuple")

    @staticmethod
    def _run_cached_execute_many(
        connection: Any,
        sql: str,
        parameter_sets: Any,
        cached: "CachedQuery",
        statement_config: StatementConfig,
        state: "_CacheHitState",
    ) -> SQLResult | None:
        """Run a warm cached ``execute_many`` batch directly on the native driver."""
        _ = (sql, statement_config)
        if connection is _CLOSED_CONNECTION:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        processed_state = getattr(cached, "processed_state", None)
        if getattr(cached, "declared_parameters", None) or getattr(processed_state, "parameter_casts", None):
            return None
        execute_many_fn = state[4] if connection is state[5] else getattr(connection, "execute_many", None)
        if not callable(execute_many_fn):
            return None
        if not parameter_sets:
            return DMLResult(cached.operation_type, 0, None)
        try:
            rowcount = execute_many_fn(cached.compiled_sql, parameter_sets)
        except Exception as exc:
            mapped = _map_cached_error(exc, state[2])
            if mapped is None:
                raise
            raise mapped from exc
        return DMLResult(cached.operation_type, BaseSyncDriver._normalize_rowcount(rowcount), None)

    def _connection_in_transaction(self) -> bool:
        """Report whether the wrapped native driver currently has an active transaction."""
        return bool(getattr(self.connection, "in_transaction", False))

    def _storage_pipeline(self) -> "SyncStoragePipeline":
        """Build a synchronous storage pipeline backed by `ObjectStoreRegistry`."""
        factory = self.storage_pipeline_factory
        if factory is not None:
            return cast("SyncStoragePipeline", factory())
        storage = ensure_module("vertebra.extensions.sqlspec.storage")
        return cast("SyncStoragePipeline", storage.get_object_store_registry().sync_pipeline())

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build a default `StatementConfig` for this synchronous adapter."""
        return cls._build_statement_config(str(cls.dialect or "generic"), cls._execution_parameter_style)

    @staticmethod
    def _hydrate_rows_schema(rows: list[Any], schema_type: type[Any] | None) -> list[Any]:
        """Optionally convert hydrated dict rows into a target `schema_type`."""
        if not rows or schema_type is None or schema_type is dict:
            return rows
        if is_typed_dict(schema_type):
            return cast("list[Any]", msgspec.convert(rows, type=GenericAlias(list, (schema_type,))))
        first = rows[0]
        if isinstance(first, schema_type):
            return rows
        plan = TypeCodecRegistry.compile(schema_type)
        if type(first) is dict or isinstance(first, dict):
            return plan.hydrate_rows(rows)
        if isinstance(first, Mapping):
            return plan.hydrate_rows(rows, tuple(first.keys()))
        return cast("list[Any]", msgspec.convert(rows, type=GenericAlias(list, (schema_type,))))


class BaseAsyncDriver(AsyncProjection):
    """Base asynchronous SQLSpec adapter implementing template-method execution over Vertebra drivers."""

    __slots__ = (
        "__weakref__",
        "_bound_connection",
        "_data_dictionary",
        "_driver_closed",
        "_driver_finalizer",
        "_exception_handler",
        "_fetch_json_bytes_fn",
        "_fetch_msgpack_bytes_fn",
        "_fetch_raw_json_value_fn",
        "_fetch_structs_fn",
        "_native_projections_enabled",
        "_shared_pool",
    )

    dialect: Any = "generic"
    _cache_hit_supports_list_names: ClassVar[bool] = False
    _data_dictionary_cls: ClassVar[type[Any] | None] = None
    _enable_raw_select_executor: ClassVar[bool] = False
    _execution_parameter_style: ClassVar[ParameterStyle | None] = None
    _standard_dispatch: ClassVar[bool | None] = True
    _SAVEPOINT_SQL: ClassVar[tuple[str, str, str]] = (
        "SAVEPOINT {name}",
        "RELEASE SAVEPOINT {name}",
        "ROLLBACK TO SAVEPOINT {name}",
    )
    _arrow_execution_options: ClassVar[tuple[str, ...]] = (
        "return_format",
        "native_only",
        "batch_size",
        "arrow_schema",
    )

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        if cls._cache_hit_owner is BaseAsyncDriver._cache_hit_owner:
            cls._standard_dispatch = _class_uses_standard_dispatch(cls, BaseAsyncDriver)
        else:
            cls._standard_dispatch = None

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: dict[str, Any] | None = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize async adapter over a native Vertebra driver preserving explicit statement configs."""
        resolved_cfg = statement_config if statement_config is not None else self._default_statement_config()
        super().__init__(connection, resolved_cfg, driver_features, observability)
        self._shared_pool: bool = shared_pool
        self._driver_closed: bool = False
        self._driver_finalizer: weakref.finalize[Any, Any] | None = None
        self._data_dictionary: Any = None
        self._exception_handler: _DeferredAsyncExceptionHandler | None = None
        self._bound_connection: Any = connection
        self._fetch_structs_fn: Callable[..., Any] | None = None
        self._fetch_json_bytes_fn: Callable[..., Any] | None = None
        self._fetch_msgpack_bytes_fn: Callable[..., Any] | None = None
        self._fetch_raw_json_value_fn: Callable[..., Any] | None = None
        callables = self._cache_hit_callables()
        standard_dispatch = _uses_standard_dispatch(self)
        execute_many_fn: Callable[..., Any] | None = None
        has_exec_many, has_structs, has_json_bytes, has_msgpack_bytes, has_raw_json = _connection_capabilities(
            connection
        )
        if callables is not None and standard_dispatch:
            if type(self).dispatch_execute_many is BaseAsyncDriver.dispatch_execute_many and has_exec_many:
                candidate_many = getattr(connection, "execute_many", None)
                if callable(candidate_many):
                    execute_many_fn = candidate_many
            cache_state: _CacheHitState = (
                callables[0],
                callables[1],
                self._map_exception,
                self._cache_hit_supports_list_names,
                execute_many_fn,
                connection,
            )
            self._native_projections_enabled = self.set_cached_statement_executor(
                BaseAsyncDriver._run_cached_statement,
                state=cache_state,
                owner=self._cache_hit_owner(),
            )
        else:
            self._native_projections_enabled = False
        if self._native_projections_enabled:
            self._fetch_structs_fn = connection.fetch_structs if has_structs else None
            self._fetch_json_bytes_fn = connection.fetch_json_bytes if has_json_bytes else None
            self._fetch_msgpack_bytes_fn = connection.fetch_msgpack_bytes if has_msgpack_bytes else None
            self._fetch_raw_json_value_fn = connection.fetch_raw_json_value if has_raw_json else None
            if self._enable_raw_select_executor:
                self._raw_select_executor = BaseAsyncDriver._run_raw_select
            if execute_many_fn is not None:
                self._execute_many_hit_executor = BaseAsyncDriver._run_cached_execute_many

    @property
    def native_driver(self) -> Any:
        """Follow SQLSpec's connection lease, including its closed-session sentinel."""
        return self.connection

    @property
    def data_dictionary(self) -> Any:
        """Return async adapter metadata dictionary or `None` when generic."""
        cls = self._data_dictionary_cls
        if cls is None:
            return None
        cached = self._data_dictionary
        if cached is None:
            cached = cls()
            self._data_dictionary = cached
        return cached

    def handle_database_exceptions(self) -> "_DeferredAsyncExceptionHandler":
        """Return asynchronous deferred exception handler compatible with SQLSpec's dispatcher."""
        handler = self._exception_handler
        if handler is None:
            handler = _DeferredAsyncExceptionHandler(self._map_exception)
            self._exception_handler = handler
        else:
            handler.pending_exception = None
        return handler

    def with_cursor(self, connection: Any) -> AbstractAsyncContextManager[Any]:
        """Return a native async cursor context opening one cursor on `connection`."""
        return _DriverAsyncCursorContext(connection)

    async def dispatch_execute(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a single compiled statement asynchronously against the Vertebra native cursor."""
        sql, params = self._compiled_sql(statement, statement.statement_config)
        options = statement.statement_config.execution_args
        if options and isinstance(wire := options.get("vertebra_wire"), _WireProjection):
            response = await wire.fetch(self.connection, sql, params)
            return wire.result(self, cursor, response)
        if options and (mode := options.get("vertebra_json")) and statement.returns_rows():
            rows, names = await self.connection.execute_with_description(sql, params, json_decode_mode="raw")
            return _project_json_rows(self, cursor, rows, names, mode)
        await cursor.execute(sql, params or ())
        description = cursor.description
        if description is not None:
            rows = await cursor.fetchall()
            return self.create_execution_result(
                cursor,
                selected_data=rows,
                column_names=[column[0] for column in description],
                data_row_count=len(rows),
                is_select_result=True,
                row_format="tuple",
                last_inserted_id=BaseSyncDriver._normalize_last_inserted_id(cursor.lastrowid),
            )
        return self.create_execution_result(
            cursor,
            rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount),
            last_inserted_id=BaseSyncDriver._normalize_last_inserted_id(cursor.lastrowid),
        )

    async def dispatch_execute_many(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a single statement asynchronously across multiple compiled parameter sets."""
        sql, prepared = self._compiled_sql(statement, statement.statement_config)
        if not prepared:
            return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)
        await cursor.executemany(sql, prepared)
        return self.create_execution_result(
            cursor,
            rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount),
            is_many_result=True,
        )

    def dispatch_select_stream(self, statement: SQL, chunk_size: int) -> AsyncRowStream[dict[str, Any]] | None:
        """Return a native chunked `AsyncRowStream` when the underlying driver provides `stream_arrow_batches`."""
        if not callable(getattr(self.connection, "stream_arrow_batches", None)):
            return None
        sql, params = self._compiled_sql(statement, statement.statement_config)
        return AsyncRowStream(_DriverAsyncRowSource(self.connection, sql, params or None, chunk_size))

    async def select_raw_json_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: StatementConfig | None = None,
        response_status: int = 200,
        **kwargs: Any,
    ) -> RawJsonResponse:
        """Return one JSON document verbatim, distinguishing SQL NULL from no rows."""
        fetch = _wire_projection(self, None, response_status)
        if isinstance(fetch, _WireProjection):
            prepared = fetch.prepare(self, statement, parameters, statement_config, kwargs)
            result = await self.dispatch_statement_execution(prepared, self.connection)
            encoded: RawJsonResponse | None = result.metadata.get("vertebra_wire")
            return encoded if encoded is not None else raw_json_response(result, response_status)
        if fetch is None:
            return await super().select_raw_json_value(
                statement, *parameters, statement_config=statement_config, response_status=response_status, **kwargs
            )
        hit = lookup_projection_cache_hit(
            self, statement, parameters, statement_config, kwargs, require_returns_rows=True
        )
        if hit is not None:
            sql, seq_params, _ = hit
            params: Any = seq_params or None
        else:
            _, sql, params = _projection_query(self, statement, parameters, statement_config, kwargs)
        try:
            response: RawJsonResponse | None = await fetch(sql, params, status=response_status)
        except Exception as exc:
            mapped = _map_cached_error(exc, self._map_exception)
            if mapped is None:
                raise
            raise mapped from exc
        if response is None:
            msg = "No rows found"
            raise NotFoundError(msg)
        return response

    async def execute_many(
        self,
        statement: Any,
        /,
        parameters: Sequence[Any],
        *filters: Any,
        statement_config: StatementConfig | None = None,
        **kwargs: Any,
    ) -> SQLResult:
        """Execute a batched async statement preserving filters attached alongside prebuilt `SQL` objects."""
        if isinstance(statement, SQL) and filters:
            config = statement_config or self.statement_config
            base_statement = self.prepare_statement(statement, filters, statement_config=config, kwargs=kwargs)
            declared = getattr(base_statement, "declared_parameters", None)
            sql_kwargs: dict[str, Any] = {"statement_config": config}
            if declared:
                sql_kwargs["declared_parameters"] = declared
            filtered_statement = SQL(
                base_statement.raw_expression or base_statement.raw_sql,
                **sql_kwargs,
            )
            return await super().execute_many(
                filtered_statement,
                parameters,
                statement_config=config,
                **kwargs,
            )
        return await super().execute_many(
            statement,
            parameters,
            *filters,
            statement_config=statement_config,
            **kwargs,
        )

    async def select_to_arrow(
        self,
        statement: Any,
        /,
        *parameters: Any,
        statement_config: StatementConfig | None = None,
        return_format: Literal["table", "reader", "batch", "batches"] = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any | None = None,
        **kwargs: Any,
    ) -> ArrowResult:
        """Execute an async query returning zero-copy `ArrowCursor` / PyArrow structures wrapped in `ArrowResult`."""
        if self.connection is _CLOSED_CONNECTION:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        arrow_fn = getattr(self.connection, "select_to_arrow", None)
        if callable(arrow_fn):
            hit = lookup_projection_cache_hit(
                self, statement, parameters, statement_config, kwargs, require_returns_rows=True
            )
            if hit is not None:
                sql, seq_params, cached = hit
                params: Any = seq_params or None
                sql_statement = self._build_cached_statement(
                    cast("str", statement),
                    seq_params,
                    cached,
                    seq_params,
                    params_are_simple=True,
                    compiled_sql=sql,
                )
            else:
                sql_statement = self.prepare_statement(
                    statement,
                    parameters,
                    statement_config=statement_config or self.statement_config,
                    kwargs=kwargs,
                )
                if not sql_statement.is_processed:
                    sql_statement.compile()
                sql, compiled_params = self._compiled_sql(sql_statement, sql_statement.statement_config)
                if self._stmt_cache_enabled and type(statement) is str and not kwargs:
                    self._cache_statement(sql_statement)
                params = compiled_params or None
            arrow_options = BaseSyncDriver._arrow_call_options(arrow_fn, batch_size)
            raw = await cast(
                "Awaitable[Any]",
                arrow_fn(sql, params, **arrow_options) if params is not None else arrow_fn(sql, **arrow_options),
            )
            arrow_data: Any = None
            try:
                arrow_data, table_rows = BaseSyncDriver._coerce_arrow_payload(
                    raw,
                    return_format=return_format,
                    batch_size=batch_size,
                    arrow_schema=arrow_schema,
                )
                rows_affected = raw.row_count if isinstance(raw, ArrowCursor) else table_rows
            finally:
                if raw is not arrow_data:
                    release_fn = getattr(raw, "release", None)
                    if callable(release_fn):
                        with contextlib.suppress(OSError):
                            release_fn()
            return create_arrow_result(
                statement=sql_statement,
                data=arrow_data,
                rows_affected=rows_affected,
            )
        if native_only:
            msg = f"Adapter '{type(self).__name__}' does not support native Arrow results"
            raise ImproperConfigurationError(msg)
        return await super().select_to_arrow(
            statement,
            *parameters,
            statement_config=statement_config,
            return_format=return_format,
            native_only=False,
            batch_size=batch_size,
            arrow_schema=arrow_schema,
            **kwargs,
        )

    async def select_to_storage(
        self,
        statement: SQL | str,
        destination: "StorageDestination",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: StatementConfig | None = None,
        partitioner: dict[str, object] | None = None,
        format_hint: "StorageFormat | None" = None,
        telemetry: "StorageTelemetry | None" = None,
        **kwargs: Any,
    ) -> "StorageBridgeJob":
        """Stream a SELECT query asynchronously into object storage via `_select_for_storage` and `_write_storage_result`."""
        arrow_result = await self._select_for_storage(
            statement, *parameters, statement_config=statement_config, **kwargs
        )
        async_pipeline = self._storage_pipeline()
        telemetry_payload = await self._write_storage_result(
            arrow_result,
            destination,
            format_hint=format_hint,
            pipeline=async_pipeline,
        )
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    async def stream_arrow_batches(
        self,
        statement: Any,
        /,
        *parameters: Any,
        statement_config: StatementConfig | None = None,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> AsyncIterator[Any]:
        """Yield Arrow record batches or dict chunks from the wrapped async Vertebra driver."""
        if self.connection is _CLOSED_CONNECTION:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        stream_fn = getattr(self.connection, "stream_arrow_batches", None)
        if callable(stream_fn):
            hit = lookup_projection_cache_hit(
                self, statement, parameters, statement_config, kwargs, require_returns_rows=True
            )
            if hit is not None:
                sql, seq_params, _ = hit
                async for batch in cast(
                    "AsyncIterator[Any]", stream_fn(sql, seq_params or None, batch_size=batch_size)
                ):
                    yield batch
                return
            sql_statement = self.prepare_statement(
                statement,
                parameters,
                statement_config=statement_config or self.statement_config,
                kwargs=kwargs,
            )
            sql, compiled_params = self._compiled_sql(sql_statement, sql_statement.statement_config)
            if self._stmt_cache_enabled and type(statement) is str and not kwargs:
                self._cache_statement(sql_statement)
            async for batch in cast(
                "AsyncIterator[Any]", stream_fn(sql, compiled_params or None, batch_size=batch_size)
            ):
                yield batch
            return
        sql_statement = self.prepare_statement(
            statement,
            parameters,
            statement_config=statement_config or self.statement_config,
            kwargs=kwargs,
        )
        arrow_res = await self.select_to_arrow(sql_statement, statement_config=sql_statement.statement_config)
        data = arrow_res.data
        if hasattr(data, "to_batches"):
            for batch in data.to_batches(max_chunksize=batch_size):
                yield batch
        elif data:
            yield data

    async def execute_stack(
        self,
        stack: StatementStack,
        *,
        continue_on_error: bool = False,
    ) -> tuple[StackResult, ...]:
        """Execute an async `StatementStack` using native pipelining when eligible, else `AsyncDriverAdapterBase` fallback."""
        raw_stack: Any = stack
        if not isinstance(raw_stack, StatementStack):
            raise TypeError("execute_stack expects a StatementStack instance")
        if not stack:
            raise ValueError("Cannot execute an empty StatementStack")
        operations = stack.operations
        if (
            isinstance(self.connection, AsyncPipelineCapable)
            and not continue_on_error
            and len(operations) > 1
            and all(op.method == "execute" for op in operations)
        ):
            prepared: list[tuple[SQL, str, Any]] = []
            for op in operations:
                op_kwargs = dict(op.keyword_arguments or {})
                stmt_cfg = op_kwargs.pop("statement_config", None)
                prepared_stmt = self.prepare_statement(
                    op.statement,
                    op.arguments,
                    statement_config=stmt_cfg or self.statement_config,
                    kwargs=op_kwargs,
                )
                sql, compiled_params = self._compiled_sql(prepared_stmt, prepared_stmt.statement_config)
                prepared.append((prepared_stmt, sql, compiled_params or None))
            exc_handler = self.handle_database_exceptions()
            async with exc_handler, self.connection.pipeline() as pipe:
                for prepared_stmt, sql, params in prepared:
                    if prepared_stmt.returns_rows():
                        pipe.select(sql, params)
                    else:
                        pipe.execute(sql, params)
                raw_results = await pipe.results()
                return tuple(
                    StackResult.from_sql_result(
                        SQLResult(
                            statement=prepared_stmt,
                            data=result,
                            rows_affected=len(result),
                            operation_type=prepared_stmt.operation_type,
                        )
                    )
                    if isinstance(result, list)
                    else StackResult(rows_affected=int(result))
                    for (prepared_stmt, _, _), result in zip(prepared, raw_results, strict=True)
                )
            self._check_pending_exception(exc_handler)
        return await super().execute_stack(stack, continue_on_error=continue_on_error)

    async def apply_tenant_predicate(self, predicate: TenantPredicate) -> str:
        """Refuse session-level RLS predicates unless implemented by the owning engine adapter."""
        msg = f"Tenant session enforcement is unsupported for {self.dialect}"
        raise NotSupportedError(msg)

    async def begin(self) -> None:
        """Begin a transaction on the native async Vertebra driver."""
        begin_fn = getattr(self.connection, "begin", None)
        if callable(begin_fn):
            await cast("Awaitable[Any]", begin_fn())

    async def commit(self) -> None:
        """Commit the active transaction on the native async Vertebra driver."""
        commit_fn = getattr(self.connection, "commit", None)
        if callable(commit_fn):
            await cast("Awaitable[Any]", commit_fn())

    async def rollback(self) -> None:
        """Roll back the active transaction on the native async Vertebra driver."""
        rollback_fn = getattr(self.connection, "rollback", None)
        if callable(rollback_fn):
            await cast("Awaitable[Any]", rollback_fn())

    async def create_savepoint(self, name: str) -> None:
        """Create a named savepoint via the async native driver or configured savepoint SQL."""
        valid = validate_savepoint_name(name)
        for attr in ("create_savepoint", "savepoint"):
            fn = getattr(self.connection, attr, None)
            if callable(fn):
                await cast("Awaitable[Any]", fn(valid))
                return
        sql = self._SAVEPOINT_SQL[0]
        if sql:
            await self.connection.execute(sql.format(name=valid))

    async def release_savepoint(self, name: str) -> None:
        """Release a named savepoint via the async native driver or configured savepoint SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "release_savepoint", None)
        if callable(fn):
            await cast("Awaitable[Any]", fn(valid))
            return
        sql = self._SAVEPOINT_SQL[1]
        if sql:
            await self.connection.execute(sql.format(name=valid))

    async def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a named savepoint via the async native driver or configured savepoint SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "rollback_to_savepoint", None)
        if callable(fn):
            await cast("Awaitable[Any]", fn(valid))
            return
        sql = self._SAVEPOINT_SQL[2]
        if sql:
            await self.connection.execute(sql.format(name=valid))

    async def close(self) -> None:
        """Release the underlying async native driver, respecting shared-pool reference counts."""
        should_close, is_shared = AsyncAdapterConfig._claim_driver_close(self)
        if not should_close:
            return
        native = self.connection
        if native is None:
            return
        close_fn = getattr(native, "close", None)
        if callable(close_fn):
            res = close_fn()
            if isinstance(res, Awaitable):
                await res
        if is_shared:
            AsyncAdapterConfig._evict_closed_from_default_registry(native)

    def collect_rows(self, cursor: Any, fetched: list[Any]) -> tuple[list[Any], list[str], int]:
        """Collect rows and column names from a native cursor for direct cache-hit paths."""
        description = cursor.description
        if description is None:
            return [], [], 0
        return fetched, [column[0] for column in description], len(fetched)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Resolve affected row count from native driver cursor attributes."""
        return BaseSyncDriver._normalize_rowcount(cursor.rowcount)

    def _mark_closed(self) -> None:
        """Clear bound native projection callables and replace ``connection`` with ``_CLOSED_CONNECTION``."""
        self._bound_connection = None
        self._fetch_structs_fn = None
        self._fetch_json_bytes_fn = None
        self._fetch_msgpack_bytes_fn = None
        self._fetch_raw_json_value_fn = None
        self._execute_many_hit_executor = None
        super()._mark_closed()

    def _statement_cache_size(self) -> int:
        """Preserve custom execution and result hooks on repeated statements."""
        return super()._statement_cache_size() if _uses_standard_dispatch(self) else 0

    async def _execute_projection(
        self,
        statement: "Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        statement_config: StatementConfig | None,
        kwargs: dict[str, Any],
        return_format: WireFormat | None,
        json_decode_mode: JsonMode,
    ) -> SQLResult | RawJsonResponse | RawMsgPackResponse:
        if return_format is not None:
            status = response_status(kwargs)
            fetch = _wire_projection(self, return_format, status)
            if fetch is None:
                config = _json_column_config(self, statement_config, raw=False)
                result = await AsyncDriverAdapterBase.execute(
                    self, statement, *parameters, statement_config=config or statement_config, **kwargs
                )
            elif isinstance(fetch, _WireProjection):
                prepared = fetch.prepare(self, statement, parameters, statement_config, kwargs)
                result = await self.dispatch_statement_execution(prepared, self.connection)
                encoded: RawJsonResponse | RawMsgPackResponse | None = result.metadata.get("vertebra_wire")
                if encoded is not None:
                    return encoded
            else:
                hit = lookup_projection_cache_hit(
                    self, statement, parameters, statement_config, kwargs, require_returns_rows=False
                )
                if hit is not None:
                    sql, seq_params, _ = hit
                    params: Any = seq_params or None
                else:
                    _, sql, params = _projection_query(self, statement, parameters, statement_config, kwargs)
                try:
                    response: RawJsonResponse | RawMsgPackResponse = await fetch(sql, params, status=status)
                except Exception as exc:
                    mapped = _map_cached_error(exc, self._map_exception)
                    if mapped is None:
                        raise
                    raise mapped from exc
                return response
            return wire_response(result.get_data() if result.data else [], return_format, status)

        if _native_projection(self, "fetch_raw_json_value", self._fetch_raw_json_value_fn) is None:
            config = _json_column_config(self, statement_config, raw=True)
            result = await AsyncDriverAdapterBase.execute(
                self, statement, *parameters, statement_config=config or statement_config, **kwargs
            )
            return result if config is not None else raw_result(result)
        hit = lookup_projection_cache_hit(
            self, statement, parameters, statement_config, kwargs, require_returns_rows=True
        )
        if hit is not None:
            sql, seq_params, cached = hit
            try:
                rows, names = await self.connection.execute_with_description(
                    sql, seq_params or None, json_decode_mode="raw"
                )
            except Exception as exc:
                mapped = _map_cached_error(exc, self._map_exception)
                if mapped is None:
                    raise
                raise mapped from exc
            return SQLResult.create_cached_select(
                cast("str", statement),
                self.statement_config,
                cached.processed_state,
                sql,
                seq_params,
                rows,
                names if type(names) is list else list(names),
                len(rows),
                "tuple",
                None,
            )
        prepared, sql, params = _projection_query(self, statement, parameters, statement_config, kwargs)
        if not prepared.returns_rows():
            return await self.dispatch_statement_execution(prepared, self.connection)
        try:
            rows, names = await self.connection.execute_with_description(sql, params, json_decode_mode="raw")
        except Exception as exc:
            mapped = _map_cached_error(exc, self._map_exception)
            if mapped is None:
                raise
            raise mapped from exc
        return SQLResult(
            statement=prepared,
            data=rows,
            column_names=names if type(names) is list else list(names),
            rows_affected=len(rows),
            row_format="tuple",
            operation_type=prepared.operation_type,
        )

    async def _select_structs(
        self,
        statement: "Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        config: StatementConfig | None,
        kwargs: dict[str, Any],
        schema_type: type[Any],
        mode: JsonMode,
        *,
        one: bool,
        optional: bool,
    ) -> Any:
        if mode != "decode":
            validate_projection(None, mode)
        fetch = _native_projection(self, "fetch_structs", self._fetch_structs_fn)
        if fetch is None:
            result = await self.execute(
                statement, *parameters, statement_config=config, json_decode_mode=mode, **kwargs
            )
            return hydrate_result(result, schema_type, one=one, optional=optional)
        hit = lookup_projection_cache_hit(self, statement, parameters, config, kwargs, require_returns_rows=True)
        if hit is not None:
            sql, seq_params, _ = hit
            params: Any = seq_params or None
        else:
            _, sql, params = _projection_query(self, statement, parameters, config, kwargs)
        try:
            rows = await fetch(sql, params, schema_type, json_decode_mode=mode)
        except Exception as exc:
            mapped = _map_cached_error(exc, self._map_exception)
            if mapped is None:
                raise
            raise mapped from exc
        return single_row(rows, optional=optional) if one else rows

    def _map_exception(self, exc: BaseException) -> Exception | None:
        """Override in engine drivers to apply engine-specific error code mappings before fallback."""
        return None

    def _cache_hit_owner(self) -> type[AsyncDriverAdapterBase]:
        """Return the driver class whose cache-hit hook identities guard executor registration."""
        return BaseAsyncDriver

    def _cache_hit_callables(self) -> tuple[Callable[..., Any], Callable[..., Any]] | None:
        """Return the row fetch and statement run the cache-hit executor awaits.

        Returns:
            The native driver's `execute_with_description` and `execute_dml`, or `None` to register no executor.
        """
        return BaseSyncDriver._single_call_pair(self.native_driver, "execute_with_description", "execute_dml")

    @staticmethod
    async def _run_cached_statement(
        connection: Any,
        sql: str,
        params: Any,
        cached: "CachedQuery",
        statement_config: StatementConfig,
        state: "_CacheHitState",
    ) -> SQLResult:
        """Run a cached statement by awaiting one driver call and build its result.

        Args:
            connection: The native driver. Unused; the callables in `state` are bound to it.
            sql: Raw SQL text the caller passed.
            params: Parameters the caller passed, already valid for the compiled SQL.
            cached: Cached compilation of `sql`.
            statement_config: Statement configuration the result uses to rebuild its statement.
            state: Row fetch, statement run, and error mapper chosen at construction.

        Returns:
            The statement result.

        Raises:
            SQLSpecError: Mapped from a native error, with the native error as its cause.
        """
        compiled_sql = cached.compiled_sql
        try:
            if cached.operation_profile.returns_rows:
                rows, names = (
                    await state[0](compiled_sql, params or (), list_names=True)
                    if state[3]
                    else await state[0](compiled_sql, params or ())
                )
                return SQLResult.create_cached_select(
                    sql,
                    statement_config,
                    cached.processed_state,
                    compiled_sql,
                    params,
                    rows,
                    names if type(names) is list else list(names),
                    len(rows),
                    "tuple",
                    None,
                )
            rowcount, lastrowid = await state[1](compiled_sql, params or ())
        except Exception as exc:
            mapped = _map_cached_error(exc, state[2])
            if mapped is None:
                raise
            raise mapped from exc
        affected_rows = BaseSyncDriver._normalize_rowcount(rowcount)
        operation_type = cached.operation_type
        if operation_type != "INSERT" or affected_rows <= 0:
            return DMLResult(operation_type, affected_rows, None)
        return DMLResult(operation_type, affected_rows, BaseSyncDriver._normalize_last_inserted_id(lastrowid))

    @staticmethod
    async def _run_raw_select(
        connection: Any,
        sql: str,
        params: Any,
        cached: "CachedQuery",
        statement_config: StatementConfig,
        state: "_CacheHitState",
    ) -> tuple[list[Any], list[str], Literal["tuple"]] | None:
        """Run a warm cached SELECT by awaiting one driver call without allocating a SQLResult."""
        _ = (connection, sql, statement_config)
        if not cached.operation_profile.returns_rows:
            return None
        try:
            rows, names = (
                await state[0](cached.compiled_sql, params or (), list_names=True)
                if state[3]
                else await state[0](cached.compiled_sql, params or ())
            )
        except Exception as exc:
            mapped = _map_cached_error(exc, state[2])
            if mapped is None:
                raise
            raise mapped from exc
        return (rows, names if type(names) is list else list(names), "tuple")

    @staticmethod
    async def _run_cached_execute_many(
        connection: Any,
        sql: str,
        parameter_sets: Any,
        cached: "CachedQuery",
        statement_config: StatementConfig,
        state: "_CacheHitState",
    ) -> SQLResult | None:
        """Run a warm cached async ``execute_many`` batch directly on the native driver."""
        _ = (sql, statement_config)
        if connection is _CLOSED_CONNECTION:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        processed_state = getattr(cached, "processed_state", None)
        if getattr(cached, "declared_parameters", None) or getattr(processed_state, "parameter_casts", None):
            return None
        execute_many_fn = state[4] if connection is state[5] else getattr(connection, "execute_many", None)
        if not callable(execute_many_fn):
            return None
        if not parameter_sets:
            return DMLResult(cached.operation_type, 0, None)
        try:
            rowcount = await cast("Awaitable[Any]", execute_many_fn(cached.compiled_sql, parameter_sets))
        except Exception as exc:
            mapped = _map_cached_error(exc, state[2])
            if mapped is None:
                raise
            raise mapped from exc
        return DMLResult(cached.operation_type, BaseSyncDriver._normalize_rowcount(rowcount), None)

    def _connection_in_transaction(self) -> bool:
        """Report whether the wrapped async native driver currently has an active transaction."""
        return bool(getattr(self.connection, "in_transaction", False))

    def _storage_pipeline(self) -> "AsyncStoragePipeline":
        """Build an asynchronous storage pipeline backed by `ObjectStoreRegistry`."""
        factory = self.storage_pipeline_factory
        if factory is not None:
            return cast("AsyncStoragePipeline", factory())
        storage = ensure_module("vertebra.extensions.sqlspec.storage")
        return cast("AsyncStoragePipeline", storage.get_object_store_registry().async_pipeline())

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build a default `StatementConfig` for this asynchronous adapter."""
        return BaseSyncDriver._build_statement_config(str(cls.dialect or "generic"), cls._execution_parameter_style)

    @staticmethod
    def _hydrate_rows_schema(rows: list[Any], schema_type: type[Any] | None) -> list[Any]:
        """Optionally convert hydrated dict rows into a target `schema_type`."""
        return BaseSyncDriver._hydrate_rows_schema(rows, schema_type)


type _CacheHitState = tuple[
    Callable[..., Any],
    Callable[..., Any],
    ExceptionMapper,
    bool,
    Callable[..., Any] | None,
    Any,
]


class _DeferredSyncExceptionHandler(BaseSyncExceptionHandler):
    """Synchronous exception handler deferring mapped SQLSpec exceptions to caller dispatch flow."""

    __slots__ = ("_custom_mapper",)

    def __init__(self, custom_mapper: ExceptionMapper | None = None) -> None:
        super().__init__()
        self._custom_mapper = custom_mapper

    def _handle_exception(self, exc_type: type[BaseException] | None, exc_val: BaseException) -> bool:
        mapped: Exception | None = None
        if self._custom_mapper is not None:
            mapped = self._custom_mapper(exc_val)
        if mapped is None:
            mapped = BaseSyncDriver._map_native_database_exception(exc_val)
        if mapped is None:
            return False
        self.pending_exception = mapped
        return True


class _DeferredAsyncExceptionHandler(BaseAsyncExceptionHandler):
    """Asynchronous exception handler deferring mapped SQLSpec exceptions to caller dispatch flow."""

    __slots__ = ("_custom_mapper",)

    def __init__(self, custom_mapper: ExceptionMapper | None = None) -> None:
        super().__init__()
        self._custom_mapper = custom_mapper

    def _handle_exception(self, exc_type: type[BaseException] | None, exc_val: BaseException) -> bool:
        mapped: Exception | None = None
        if self._custom_mapper is not None:
            mapped = self._custom_mapper(exc_val)
        if mapped is None:
            mapped = BaseSyncDriver._map_native_database_exception(exc_val)
        if mapped is None:
            return False
        self.pending_exception = mapped
        return True


class _DriverSyncRowSource:
    """Chunked row source consuming batches from a synchronous Vertebra driver."""

    __slots__ = ("_chunk_size", "_driver", "_iterator", "_params", "_sql")

    def __init__(self, driver: Any, sql: str, params: Any, chunk_size: int) -> None:
        self._driver = driver
        self._sql = sql
        self._params = params
        self._chunk_size = chunk_size
        self._iterator: Iterator[Any] | None = None

    def start(self) -> None:
        stream_fn = self._driver.stream_arrow_batches
        self._iterator = iter(stream_fn(self._sql, self._params, batch_size=self._chunk_size))

    def fetch_chunk(self) -> list[dict[str, Any]]:
        if self._iterator is None:
            return []
        try:
            batch = next(self._iterator)
        except StopIteration:
            return []
        if hasattr(batch, "to_pylist"):
            return list(batch.to_pylist())
        if isinstance(batch, list):
            return batch
        return list(batch)

    def close(self, error: bool = False) -> None:
        close_fn = getattr(self._iterator, "close", None)
        if callable(close_fn):
            close_fn()
        self._iterator = None


class _DriverAsyncRowSource:
    """Chunked row source consuming batches from an asynchronous Vertebra driver."""

    __slots__ = ("_chunk_size", "_driver", "_iterator", "_params", "_sql")

    def __init__(self, driver: Any, sql: str, params: Any, chunk_size: int) -> None:
        self._driver = driver
        self._sql = sql
        self._params = params
        self._chunk_size = chunk_size
        self._iterator: AsyncIterator[Any] | None = None

    async def start(self) -> None:
        stream_fn = self._driver.stream_arrow_batches
        self._iterator = stream_fn(self._sql, self._params, batch_size=self._chunk_size).__aiter__()

    async def fetch_chunk(self) -> list[dict[str, Any]]:
        if self._iterator is None:
            return []
        try:
            batch = await self._iterator.__anext__()
        except StopAsyncIteration:
            return []
        if hasattr(batch, "to_pylist"):
            return list(batch.to_pylist())
        if isinstance(batch, list):
            return batch
        return list(batch)

    async def close(self, error: bool = False) -> None:
        aclose_fn = getattr(self._iterator, "aclose", None)
        if callable(aclose_fn):
            res = aclose_fn()
            if isinstance(res, Awaitable):
                await res
        self._iterator = None


def _arrow_cursor_to_pyarrow(arrow_cursor: Any, return_format: str) -> tuple[Any, int]:
    """Convert a native ``ArrowCursor`` or PyArrow table into the requested SQLSpec Arrow payload."""
    return BaseSyncDriver._coerce_arrow_payload(
        arrow_cursor,
        return_format=return_format,
        batch_size=None,
        arrow_schema=None,
        require_pyarrow=True,
    )
