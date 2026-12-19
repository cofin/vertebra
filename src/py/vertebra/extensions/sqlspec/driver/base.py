"""Template-method SQLSpec sync and async driver dispatch bases over Vertebra drivers."""

import contextlib
import functools
import inspect
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Iterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from types import GenericAlias
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

import msgspec

from vertebra._vertebra import (
    BigQueryError,
    BigQueryRowError,
    ConnectionFailure,
    DatabaseError,
    GoogleCloudAuthError,
    GoogleCloudError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    PoolExhaustedError,
    ProgrammingError,
    QueryCancelledError,
    RawJsonResponse,
    RawMsgPackResponse,
    SerializationFailure,
    SpannerAbortedError,
    SpannerError,
)
from vertebra._vertebra import DataError as NativeDataError
from vertebra._vertebra import IntegrityError as NativeIntegrityError
from vertebra._vertebra import NotFoundError as NativeNotFoundError
from vertebra._vertebra import OperationalError as NativeOperationalError
from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver.capabilities import AsyncPipelineCapable, SyncPipelineCapable
from vertebra.db.rls import TenantPredicate
from vertebra.extensions.sqlspec.driver.config import AsyncAdapterConfig, SyncAdapterConfig
from vertebra.extensions.sqlspec.driver.contexts import _DriverAsyncCursorContext, _DriverSyncCursorContext
from vertebra.extensions.sqlspec.statement import native_statement_config
from vertebra.typing import MissingDependencyError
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
    from sqlspec.exceptions import (
        CheckViolationError,
        ConnectionTimeoutError,
        DatabaseConnectionError,
        DataError,
        DeadlockError,
        DialectNotSupportedError,
        ForeignKeyViolationError,
        ImproperConfigurationError,
        IntegrityError,
        NotFoundError,
        NotNullViolationError,
        OperationalError,
        OperationCancelledError,
        PermissionDeniedError,
        QueryTimeoutError,
        SerializationConflictError,
        SQLParsingError,
        SQLSpecError,
        UniqueViolationError,
    )
except ImportError as exc:
    raise MissingDependencyError("sqlspec", install_package="sqlspec") from exc

if TYPE_CHECKING:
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
    sql, binds = driver._compiled_sql(prepared, prepared.statement_config)
    return prepared, sql, binds


def _uses_standard_dispatch(driver: "BaseSyncDriver | BaseAsyncDriver") -> bool:
    """SQLSpec's cache hook guard omits custom dispatch and result builders."""
    owner = driver._cache_hit_owner()
    cls = type(driver)
    return (
        cls.build_statement_result is owner.build_statement_result
        and cls.create_execution_result is owner.create_execution_result
        and cls.dispatch_statement_execution is owner.dispatch_statement_execution
        and cls.dispatch_special_handling is owner.dispatch_special_handling
        and cls.dispatch_execute is owner.dispatch_execute
        and cls.execute is owner.execute
    )


def _native_projection(driver: "BaseSyncDriver | BaseAsyncDriver", name: str) -> Callable[..., Any] | None:
    if not driver._native_projections_enabled or driver._auto_begin_on_write or not driver.observability.is_idle:
        return None
    return getattr(driver.connection, name, None)


def _wire_projection(
    driver: "BaseSyncDriver | BaseAsyncDriver", format: WireFormat | None, status: int
) -> Callable[..., Any] | _WireProjection | None:
    """Use native encoding directly or within SQLSpec dispatch when its lifecycle is active."""
    if not driver._native_projections_enabled:
        return None
    fetch: Callable[..., Any] | None = getattr(driver.connection, _WIRE_METHODS[format], None)
    if fetch is not None and (driver._auto_begin_on_write or not driver.observability.is_idle):
        return _WireProjection(format, checked_status(status))
    return fetch


def _map_cached_error(exc: Exception, custom_mapper: ExceptionMapper) -> Exception | None:
    """Map native exceptions from cached executors while preserving existing SQLSpecError values."""
    if isinstance(exc, SQLSpecError):
        return None
    return custom_mapper(exc) or BaseSyncDriver._map_native_database_exception(exc)


class BaseSyncDriver(SyncProjection):
    """Base synchronous SQLSpec adapter implementing template-method execution over Vertebra drivers."""

    __slots__ = (
        "_driver_closed",
        "_exception_handler",
        "_native_projections_enabled",
        "_raw_select_state",
        "_shared_pool",
    )

    dialect: Any = "generic"
    _enable_raw_select_executor: ClassVar[bool] = False
    _execution_parameter_style: ClassVar[ParameterStyle | None] = None
    _arrow_execution_options: ClassVar[tuple[str, ...]] = (
        "return_format",
        "native_only",
        "batch_size",
        "arrow_schema",
    )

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
        self._exception_handler: _DeferredSyncExceptionHandler = _DeferredSyncExceptionHandler(self._map_exception)
        callables = self._cache_hit_callables()
        self._native_projections_enabled = (
            callables is not None
            and _uses_standard_dispatch(self)
            and self.set_cached_statement_executor(
                BaseSyncDriver._run_cached_statement,
                state=(callables[0], callables[1], self._map_exception),
                owner=self._cache_hit_owner(),
            )
        )
        self._raw_select_state: Any = None
        if self._native_projections_enabled and self._enable_raw_select_executor and callables is not None:
            self._raw_select_executor = BaseSyncDriver._run_raw_select
            self._raw_select_state = (callables[0], callables[1], self._map_exception)

    @property
    def native_driver(self) -> Any:
        """Follow SQLSpec's connection lease, including its closed-session sentinel."""
        return self.connection

    def _statement_cache_size(self) -> int:
        """Preserve custom execution and result hooks on repeated statements."""
        return super()._statement_cache_size() if _uses_standard_dispatch(self) else 0

    @property
    def data_dictionary(self) -> Any:
        """Return adapter metadata dictionary or `None` when generic."""
        return None

    def handle_database_exceptions(self) -> "_DeferredSyncExceptionHandler":
        """Return synchronous deferred exception handler compatible with SQLSpec's dispatcher."""
        self._exception_handler.pending_exception = None
        return self._exception_handler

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
                _, sql, params = _projection_query(self, statement, parameters, statement_config, kwargs)
                response: RawJsonResponse | RawMsgPackResponse = self._project(fetch, sql, params, status=status)
                return response
            return wire_response(result.get_data() if result.data else [], return_format, status)

        if _native_projection(self, "fetch_raw_json_value") is None:
            config = _json_column_config(self, statement_config, raw=True)
            result = SyncDriverAdapterBase.execute(
                self, statement, *parameters, statement_config=config or statement_config, **kwargs
            )
            return result if config is not None else raw_result(result)
        prepared, sql, params = _projection_query(self, statement, parameters, statement_config, kwargs)
        if not prepared.returns_rows():
            return self.dispatch_statement_execution(prepared, self.connection)
        rows, names = self._project(self.connection.execute_with_description, sql, params, json_decode_mode="raw")
        return SQLResult(
            statement=prepared,
            data=rows,
            column_names=list(names),
            rows_affected=len(rows),
            row_format="tuple",
            operation_type=prepared.operation_type,
        )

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
        _, sql, params = _projection_query(self, statement, parameters, statement_config, kwargs)
        response: RawJsonResponse | None = self._project(fetch, sql, params, status=response_status)
        if response is None:
            msg = "No rows found"
            raise NotFoundError(msg)
        return response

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
        validate_projection(None, mode)
        fetch = _native_projection(self, "fetch_structs")
        if fetch is None:
            result = self.execute(statement, *parameters, statement_config=config, json_decode_mode=mode, **kwargs)
            return hydrate_result(result, schema_type, one=one, optional=optional)
        _, sql, params = _projection_query(self, statement, parameters, config, kwargs)
        rows = self._project(fetch, sql, params, schema_type, json_decode_mode=mode)
        return single_row(rows, optional=optional) if one else rows

    def _project(self, fetch: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        handler = self.handle_database_exceptions()
        with handler:
            return fetch(*args, **kwargs)
        self._check_pending_exception(handler)
        return None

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
            filtered_statement = SQL(
                base_statement.raw_expression or base_statement.raw_sql,
                statement_config=config,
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
        arrow_fn = getattr(self.connection, "select_to_arrow", None)
        if callable(arrow_fn):
            sql_statement = self.prepare_statement(
                statement,
                parameters,
                statement_config=statement_config or self.statement_config,
                kwargs=kwargs,
            )
            if not sql_statement.is_processed:
                sql_statement.compile()
            sql, compiled_params = self._compiled_sql(sql_statement, sql_statement.statement_config)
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
        sql_statement = self.prepare_statement(
            statement,
            parameters,
            statement_config=statement_config or self.statement_config,
            kwargs=kwargs,
        )
        sql, compiled_params = self._compiled_sql(sql_statement, sql_statement.statement_config)
        params = compiled_params or None
        stream_fn = getattr(self.connection, "stream_arrow_batches", None)
        if callable(stream_fn):
            yield from cast("Iterator[Any]", stream_fn(sql, params, batch_size=batch_size))
            return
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
        """Create a named savepoint via the native driver or ANSI `SAVEPOINT` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "create_savepoint", None)
        if callable(fn):
            fn(valid)
            return
        self.connection.execute(f"SAVEPOINT {valid}")

    def release_savepoint(self, name: str) -> None:
        """Release a named savepoint via the native driver or ANSI `RELEASE SAVEPOINT` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "release_savepoint", None)
        if callable(fn):
            fn(valid)
            return
        self.connection.execute(f"RELEASE SAVEPOINT {valid}")

    def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a named savepoint via the native driver or ANSI `ROLLBACK TO SAVEPOINT` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "rollback_to_savepoint", None)
        if callable(fn):
            fn(valid)
            return
        self.connection.execute(f"ROLLBACK TO SAVEPOINT {valid}")

    def close(self) -> None:
        """Release the underlying native driver, respecting shared-pool reference counts."""
        if self._driver_closed:
            return
        self._driver_closed = True
        if self._shared_pool or SyncAdapterConfig._shared_native_refcount(self.connection) > 0:
            SyncAdapterConfig._release_shared_native_driver(self.connection, close_when_unshared=True)
            return
        close_fn = getattr(self.connection, "close", None)
        if callable(close_fn):
            close_fn()

    def collect_rows(self, cursor: Any, fetched: list[Any]) -> tuple[list[Any], list[str], int]:
        """Collect rows and column names from a native cursor for direct cache-hit paths."""
        description = cursor.description
        if description is None:
            return [], [], 0
        return fetched, [column[0] for column in description], len(fetched)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Resolve affected row count from native driver cursor attributes."""
        return BaseSyncDriver._normalize_rowcount(cursor.rowcount)

    @staticmethod
    def _merge_statement_config(
        base: StatementConfig,
        override: StatementConfig | None = None,
        **updates: Any,
    ) -> StatementConfig:
        """Return a merged `StatementConfig` via non-mutating `.replace(...)` while respecting caller overrides."""
        if override is not None and not updates:
            return override
        target = override if override is not None else base
        if not updates:
            return target
        return target.replace(**updates)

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
        return any(cls.__module__.startswith(("google.api_core", "google.cloud")) for cls in type(exc).__mro__)

    @staticmethod
    def _map_native_database_exception(exc: BaseException) -> Exception | None:
        """Map Vertebra native `DatabaseError` / `GoogleCloudError` hierarchy exceptions to `sqlspec.exceptions.*`."""
        if isinstance(exc, SQLSpecError):
            return None
        if not isinstance(exc, (DatabaseError, GoogleCloudError)) and not BaseSyncDriver._is_google_api_exception(exc):
            return None

        message = str(exc)
        lower = message.lower()
        sqlstate = str(getattr(exc, "sqlstate", "") or "").upper()
        code_attr = getattr(exc, "code", None)
        code_str = str(code_attr if code_attr is not None else "").upper()

        if (
            isinstance(exc, GoogleCloudAuthError)
            or sqlstate in {"42501", "28000", "28P01"}
            or any(
                token in lower
                for token in ("permission denied", "unauthenticated", "forbidden", "access denied", "ora-01031")
            )
        ):
            return PermissionDeniedError(message)

        if isinstance(exc, QueryCancelledError) or any(
            token in lower for token in ("cancelled", "canceled", "query was interrupted", "57014")
        ):
            return OperationCancelledError(message)

        if (
            isinstance(exc, (SpannerAbortedError, SerializationFailure))
            or sqlstate in {"40001", "40P01"}
            or any(token in lower for token in ("deadlock", "serialization", "ora-00060", "ora-08177", "aborted"))
        ):
            if "deadlock" in lower or sqlstate == "40P01" or "ora-00060" in lower or "1213" in lower:
                return DeadlockError(message)
            return SerializationConflictError(message)

        if isinstance(exc, NativeIntegrityError) or sqlstate.startswith("23"):
            if (
                "unique" in lower
                or "duplicate" in lower
                or sqlstate == "23505"
                or "ora-00001" in lower
                or "1062" in lower
            ):
                return UniqueViolationError(message)
            if (
                "foreign key" in lower
                or sqlstate == "23503"
                or "ora-02291" in lower
                or "ora-02292" in lower
                or "1451" in lower
                or "1452" in lower
            ):
                return ForeignKeyViolationError(message)
            if "check constraint" in lower or sqlstate == "23514":
                return CheckViolationError(message)
            if "not null" in lower or "not-null" in lower or sqlstate == "23502":
                return NotNullViolationError(message)
            return IntegrityError(message)

        if isinstance(exc, (ConnectionFailure, PoolExhaustedError)) or sqlstate.startswith("08"):
            if "timeout" in lower or "timed out" in lower or "ora-12170" in lower:
                return ConnectionTimeoutError(message)
            return DatabaseConnectionError(message)

        if isinstance(exc, (NativeDataError, NativeNotFoundError, BigQueryRowError)) or sqlstate.startswith("22"):
            return DataError(message)

        if isinstance(exc, NotSupportedError):
            return DialectNotSupportedError(message)

        if isinstance(exc, NativeOperationalError) or "timeout" in lower or "deadline" in lower:
            if any(token in lower for token in ("timeout", "timed out", "deadline", "1205", "57014")):
                return QueryTimeoutError(message)
            if "deadlock" in lower:
                return DeadlockError(message)
            if any(token in lower for token in ("connection", "refused", "unreachable", "reset by peer")):
                return DatabaseConnectionError(message)
            return OperationalError(message)

        if isinstance(exc, ProgrammingError) or any(
            token in lower for token in ("syntax", "parse error", "no such table", "does not exist", "undefined")
        ):
            return SQLParsingError(message)

        if isinstance(exc, (BigQueryError, SpannerError, GoogleCloudError)) or BaseSyncDriver._is_google_api_exception(
            exc
        ):
            if "ALREADY_EXISTS" in code_str or "already exists" in lower:
                return UniqueViolationError(message)
            if "DEADLINE_EXCEEDED" in code_str or "timeout" in lower:
                return QueryTimeoutError(message)
            if "PERMISSION_DENIED" in code_str or "UNAUTHENTICATED" in code_str:
                return PermissionDeniedError(message)
            if "ABORTED" in code_str:
                return SerializationConflictError(message)
            if "CANCELLED" in code_str:
                return OperationCancelledError(message)
            return OperationalError(message)

        if isinstance(exc, (InterfaceError, InternalError, DatabaseError)):
            return OperationalError(message)

        return OperationalError(message)

    @staticmethod
    def _coerce_arrow_payload(
        arrow_table: Any,
        *,
        return_format: str,
        batch_size: int | None,
        arrow_schema: Any,
    ) -> tuple[Any, int]:
        """Format an Arrow table into the caller's requested `return_format`.

        Returns:
            The formatted payload and the row count of the materialized table, taken before the
            table is wrapped into batches or a reader so the count stays accurate for every format.
        """
        pa = import_optional("pyarrow")
        table = arrow_table
        if hasattr(table, "to_arrow_table"):
            table = table.to_arrow_table()
        elif hasattr(table, "read_all"):
            table = table.read_all()

        if arrow_schema is not None and pa is not None and hasattr(table, "cast"):
            table = table.cast(arrow_schema)

        row_count = BaseSyncDriver._table_row_count(table)
        if return_format == "table":
            return table, row_count
        if pa is None or not hasattr(table, "to_batches"):
            return table, row_count

        batches = table.to_batches(max_chunksize=batch_size) if batch_size is not None else table.to_batches()
        if return_format == "batch":
            first_batch = (
                batches[0]
                if batches
                else pa.RecordBatch.from_pydict({name: [] for name in table.column_names}, schema=table.schema)
            )
            return first_batch, row_count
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
    def _callable_accepts_param(fn: Callable[..., Any], param_name: str) -> bool:
        """Return True when ``fn`` declares ``param_name`` in its signature using a cached lookup."""
        key = getattr(fn, "__func__", fn)
        try:
            return BaseSyncDriver._fn_accepts_param(key, param_name)
        except TypeError:
            try:
                return param_name in inspect.signature(fn).parameters
            except (TypeError, ValueError):
                return False

    @staticmethod
    @functools.lru_cache(maxsize=128)
    def _fn_accepts_param(func: Any, param_name: str) -> bool:
        """Cached signature parameter check for hashable functions and unbound methods."""
        try:
            return param_name in inspect.signature(func).parameters
        except (TypeError, ValueError):
            return False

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
                rows, names = state[0](compiled_sql, params or ())
                return SQLResult.create_cached_select(
                    sql,
                    statement_config,
                    cached.processed_state,
                    compiled_sql,
                    params,
                    rows,
                    list(names),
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
            rows, names = state[0](cached.compiled_sql, params or ())
        except Exception as exc:
            mapped = _map_cached_error(exc, state[2])
            if mapped is None:
                raise
            raise mapped from exc
        return (rows, list(names), "tuple")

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
        "_driver_closed",
        "_exception_handler",
        "_native_projections_enabled",
        "_raw_select_state",
        "_shared_pool",
    )

    dialect: Any = "generic"
    _enable_raw_select_executor: ClassVar[bool] = False
    _execution_parameter_style: ClassVar[ParameterStyle | None] = None
    _arrow_execution_options: ClassVar[tuple[str, ...]] = (
        "return_format",
        "native_only",
        "batch_size",
        "arrow_schema",
    )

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
        self._exception_handler: _DeferredAsyncExceptionHandler = _DeferredAsyncExceptionHandler(self._map_exception)
        callables = self._cache_hit_callables()
        self._native_projections_enabled = (
            callables is not None
            and _uses_standard_dispatch(self)
            and self.set_cached_statement_executor(
                BaseAsyncDriver._run_cached_statement,
                state=(callables[0], callables[1], self._map_exception),
                owner=self._cache_hit_owner(),
            )
        )
        self._raw_select_state: Any = None
        if self._native_projections_enabled and self._enable_raw_select_executor and callables is not None:
            self._raw_select_executor = BaseAsyncDriver._run_raw_select
            self._raw_select_state = (callables[0], callables[1], self._map_exception)

    @property
    def native_driver(self) -> Any:
        """Follow SQLSpec's connection lease, including its closed-session sentinel."""
        return self.connection

    def _statement_cache_size(self) -> int:
        """Preserve custom execution and result hooks on repeated statements."""
        return super()._statement_cache_size() if _uses_standard_dispatch(self) else 0

    @property
    def data_dictionary(self) -> Any:
        """Return async adapter metadata dictionary or `None` when generic."""
        return None

    def handle_database_exceptions(self) -> "_DeferredAsyncExceptionHandler":
        """Return asynchronous deferred exception handler compatible with SQLSpec's dispatcher."""
        self._exception_handler.pending_exception = None
        return self._exception_handler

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
                _, sql, params = _projection_query(self, statement, parameters, statement_config, kwargs)
                response: RawJsonResponse | RawMsgPackResponse = await self._project(fetch, sql, params, status=status)
                return response
            return wire_response(result.get_data() if result.data else [], return_format, status)

        if _native_projection(self, "fetch_raw_json_value") is None:
            config = _json_column_config(self, statement_config, raw=True)
            result = await AsyncDriverAdapterBase.execute(
                self, statement, *parameters, statement_config=config or statement_config, **kwargs
            )
            return result if config is not None else raw_result(result)
        prepared, sql, params = _projection_query(self, statement, parameters, statement_config, kwargs)
        if not prepared.returns_rows():
            return await self.dispatch_statement_execution(prepared, self.connection)
        rows, names = await self._project(self.connection.execute_with_description, sql, params, json_decode_mode="raw")
        return SQLResult(
            statement=prepared,
            data=rows,
            column_names=list(names),
            rows_affected=len(rows),
            row_format="tuple",
            operation_type=prepared.operation_type,
        )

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
        _, sql, params = _projection_query(self, statement, parameters, statement_config, kwargs)
        response: RawJsonResponse | None = await self._project(fetch, sql, params, status=response_status)
        if response is None:
            msg = "No rows found"
            raise NotFoundError(msg)
        return response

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
        validate_projection(None, mode)
        fetch = _native_projection(self, "fetch_structs")
        if fetch is None:
            result = await self.execute(
                statement, *parameters, statement_config=config, json_decode_mode=mode, **kwargs
            )
            return hydrate_result(result, schema_type, one=one, optional=optional)
        _, sql, params = _projection_query(self, statement, parameters, config, kwargs)
        rows = await self._project(fetch, sql, params, schema_type, json_decode_mode=mode)
        return single_row(rows, optional=optional) if one else rows

    async def _project(self, fetch: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        handler = self.handle_database_exceptions()
        async with handler:
            return await fetch(*args, **kwargs)
        self._check_pending_exception(handler)
        return None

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
            filtered_statement = SQL(
                base_statement.raw_expression or base_statement.raw_sql,
                statement_config=config,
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
        arrow_fn = getattr(self.connection, "select_to_arrow", None)
        if callable(arrow_fn):
            sql_statement = self.prepare_statement(
                statement,
                parameters,
                statement_config=statement_config or self.statement_config,
                kwargs=kwargs,
            )
            if not sql_statement.is_processed:
                sql_statement.compile()
            sql, compiled_params = self._compiled_sql(sql_statement, sql_statement.statement_config)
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
        sql_statement = self.prepare_statement(
            statement,
            parameters,
            statement_config=statement_config or self.statement_config,
            kwargs=kwargs,
        )
        sql, compiled_params = self._compiled_sql(sql_statement, sql_statement.statement_config)
        params = compiled_params or None
        stream_fn = getattr(self.connection, "stream_arrow_batches", None)
        if callable(stream_fn):
            async for batch in cast("AsyncIterator[Any]", stream_fn(sql, params, batch_size=batch_size)):
                yield batch
            return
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
        """Create a named savepoint via the async native driver or ANSI `SAVEPOINT` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "create_savepoint", None)
        if callable(fn):
            await cast("Awaitable[Any]", fn(valid))
            return
        await self.connection.execute(f"SAVEPOINT {valid}")

    async def release_savepoint(self, name: str) -> None:
        """Release a named savepoint via the async native driver or ANSI `RELEASE SAVEPOINT` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "release_savepoint", None)
        if callable(fn):
            await cast("Awaitable[Any]", fn(valid))
            return
        await self.connection.execute(f"RELEASE SAVEPOINT {valid}")

    async def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a named savepoint via the async native driver or ANSI `ROLLBACK TO SAVEPOINT` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "rollback_to_savepoint", None)
        if callable(fn):
            await cast("Awaitable[Any]", fn(valid))
            return
        await self.connection.execute(f"ROLLBACK TO SAVEPOINT {valid}")

    async def close(self) -> None:
        """Release the underlying async native driver, respecting shared-pool reference counts."""
        if self._driver_closed:
            return
        self._driver_closed = True
        if self._shared_pool or AsyncAdapterConfig._shared_native_refcount(self.connection) > 0:
            await AsyncAdapterConfig._release_shared_native_driver_async(self.connection, close_when_unshared=True)
            return
        close_fn = getattr(self.connection, "close", None)
        if callable(close_fn):
            res = close_fn()
            if isinstance(res, Awaitable):
                await res

    def collect_rows(self, cursor: Any, fetched: list[Any]) -> tuple[list[Any], list[str], int]:
        """Collect rows and column names from a native cursor for direct cache-hit paths."""
        description = cursor.description
        if description is None:
            return [], [], 0
        return fetched, [column[0] for column in description], len(fetched)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Resolve affected row count from native driver cursor attributes."""
        return BaseSyncDriver._normalize_rowcount(cursor.rowcount)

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
                rows, names = await state[0](compiled_sql, params or ())
                return SQLResult.create_cached_select(
                    sql,
                    statement_config,
                    cached.processed_state,
                    compiled_sql,
                    params,
                    rows,
                    list(names),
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
            rows, names = await state[0](cached.compiled_sql, params or ())
        except Exception as exc:
            mapped = _map_cached_error(exc, state[2])
            if mapped is None:
                raise
            raise mapped from exc
        return (rows, list(names), "tuple")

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


type _CacheHitState = tuple[Callable[..., Any], Callable[..., Any], ExceptionMapper]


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
    pa = ensure_pyarrow()
    table = arrow_cursor.to_arrow_table() if hasattr(arrow_cursor, "to_arrow_table") else arrow_cursor
    if not isinstance(table, pa.Table):
        if hasattr(arrow_cursor, "to_arrow_ipc"):
            ipc_bytes = arrow_cursor.to_arrow_ipc()
            with pa.ipc.open_stream(ipc_bytes) as reader:
                table = reader.read_all()
        else:
            table = pa.Table.from_pylist(list(arrow_cursor or ()))
    num_rows = int(table.num_rows)
    if return_format == "reader":
        return pa.RecordBatchReader.from_batches(table.schema, table.to_batches()), num_rows
    if return_format == "batches":
        return table.to_batches(), num_rows
    if return_format == "batch":
        batches = table.to_batches()
        return batches[0] if batches else table.slice(0, 0), num_rows
    return table, num_rows
