"""Shared-memory proxy drivers and session context managers for SQLSpec configurations."""

from __future__ import annotations

import os
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Any, cast

import msgspec
from sqlspec.core import SQL, ArrowResult, SQLResult, StackResult, TypedParameter
from sqlspec.core.stack import StatementStack
from sqlspec.core.statement import StatementConfig
from sqlspec.driver import (
    AsyncDriverAdapterBase,
    AsyncRowStream,
    BaseAsyncExceptionHandler,
    BaseSyncExceptionHandler,
    SyncDriverAdapterBase,
    SyncRowStream,
)
from sqlspec.exceptions import (
    CheckViolationError,
    ConnectionTimeoutError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    DialectNotSupportedError,
    ForeignKeyViolationError,
    IntegrityError,
    MultipleResultsFoundError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    OperationCancelledError,
    PermissionDeniedError,
    QueryTimeoutError,
    ReadOnlyTransactionError,
    ReplicaUnavailableError,
    RoutingContextError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
    StackExecutionError,
    TransactionError,
    UniqueViolationError,
)
from sqlspec.exceptions import ImproperConfigurationError as SQLSpecImproperConfigurationError

from vertebra._vertebra import ArrowCursor as NativeArrowCursor
from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse, hydrate_one_vectorcall, hydrate_rows_vectorcall
from vertebra.db.arrow import ArrowCursor
from vertebra.extensions.broker.errors import LeaseQuarantinedError
from vertebra.extensions.sqlspec._driver.base import BaseAsyncDriver, BaseSyncDriver
from vertebra.extensions.sqlspec._driver.projection import (
    AsyncProjection,
    JsonMode,
    SyncProjection,
    WireFormat,
    hydrate_result,
    projection_config,
    raw_result,
    response_status,
    single_row,
    validate_projection,
    wire_response,
)
from vertebra.extensions.sqlspec._leases import (
    acquire_lease,
    acquire_lease_async,
    extract_lease_coords,
    quarantine_lease,
    quarantine_lease_async,
    release_lease,
    release_lease_async,
)
from vertebra.extensions.sqlspec.provider import (
    BrokerRPCRequest,
    BrokerRPCResponse,
    SQLSpecAsyncProvider,
    SQLSpecSyncProvider,
    _coerce_pyarrow_table,
    _unlink_arrow_shm,
)
from vertebra.extensions.sqlspec.provider.arrow import _is_arrow_segment_name
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import (
    decode_json,
    decode_msgpack,
    encode_msgpack_bytes,
)
from vertebra.utils.sync_tools import SyncPool

if TYPE_CHECKING:
    from types import TracebackType

    from sqlspec.builder import QueryBuilder
    from sqlspec.core import Statement, StatementFilter
    from sqlspec.driver import ExecutionResult
    from sqlspec.typing import ArrowReturnFormat, StatementParameters

__all__ = (
    "ProxyAsyncDriver",
    "ProxyAsyncSessionContext",
    "ProxySyncDriver",
    "ProxySyncSessionContext",
)


class _Projection(msgspec.Struct, frozen=True, kw_only=True):
    """Materialize one RPC response while its lease still owns the Arrow segment."""

    schema_type: type[Any] | None = None
    one: bool = False
    optional: bool = False
    format: WireFormat | None = None
    status: int = 200
    raw: bool = False

    def inline(self, resp: BrokerRPCResponse) -> Any:
        """Use positional rows directly, including when column names repeat."""
        columns = resp.columns
        rows: list[Any] = resp.rows
        if rows and isinstance(rows[0], Mapping):
            columns = columns or list(rows[0])
            mappings = cast("list[dict[str, Any]]", rows)
            rows = [[row.get(c) for c in columns] for row in mappings]
        elif rows and not columns:
            columns = [f"c{index}" for index in range(len(rows[0]))]
        if self.schema_type is None:
            return self._materialize(rows, columns, resp.json_positions)
        if self.one:
            row = single_row(rows, optional=self.optional)
            return None if row is None else hydrate_one_vectorcall(self.schema_type, row, columns)
        return hydrate_rows_vectorcall(self.schema_type, rows, columns)

    def _materialize(self, rows: list[Any], columns: list[str], positions: list[int] | None) -> Any:
        """Restore typed cells without reinterpreting ordinary SQL text."""
        if positions:
            width = len(columns)
            rows = list(rows)
            last = -1
            for position in positions:
                if position <= last or position >= len(rows) * width:
                    msg = "Malformed broker JSON cell position"
                    raise DataError(msg)
                index, column = divmod(position, width)
                if index != last // width:
                    rows[index] = list(rows[index])
                value = rows[index][column]
                if not isinstance(value, str):
                    msg = "Expected JSON text at broker cell position"
                    raise DataError(msg)
                rows[index][column] = (
                    decode_json(value, type=msgspec.Raw)
                    if self.raw or self.format == "json_bytes"
                    else decode_json(value)
                )
                last = position
        if self.format is not None:
            return wire_response(ProxySyncDriver._rows_to_dicts(rows, columns), self.format, self.status)
        tuples = [tuple(row) for row in rows]
        if self.raw and positions is None and tuples:
            result = SQLResult(data=tuples, column_names=columns, row_format="tuple")
            return raw_result(result).raw_data
        return tuples, columns

    def arrow(self, resp: BrokerRPCResponse) -> Any:
        """Read an Arrow result on the worker before releasing the provider's reference."""
        with ProxySyncDriver._read_arrow_shm_cursor(
            resp.arrow_shm_name, resp.arrow_byte_len, resp.rowcount, resp.columns
        ) as cursor:
            if self.format == "json_bytes" and not resp.json_positions:
                return cursor.to_json_buffer(status=self.status)
            if self.format == "msgpack_bytes" and not resp.json_positions:
                return cursor.to_msgpack_buffer(status=self.status)
            if self.schema_type is None:
                table = ArrowCursor._columnar_source(cursor)
                if table is not None:
                    columns = (column.to_pylist() for column in table.columns)
                    rows = list(zip(*columns, strict=True))
                    if not resp.json_positions and not self.raw:
                        return rows, table.column_names
                    return self._materialize(rows, table.column_names, resp.json_positions)
                rows, names = ArrowCursor._table_to_rows_and_cols(cursor, resp.columns or None)
                return self._materialize(rows, list(names), resp.json_positions)
            if self.one and cursor.row_count > 1:
                msg = f"Expected at most one row, got {cursor.row_count}"
                raise MultipleResultsFoundError(msg)
            structs = cursor.to_structs(self.schema_type)
            return single_row(structs, optional=self.optional) if self.one else structs


_TUPLE_ROWS = _Projection()
_RAW_ROWS = _Projection(raw=True)


class _BaseProxyDriverMixin:
    """Shared broker RPC framing and response helpers for sync and async proxy drivers."""

    __slots__ = ()

    @property
    def in_transaction(self) -> bool:
        """Return True when the driver has an active transaction pinned to its lease."""
        return bool(cast("Any", self)._in_tx)

    @property
    def is_leased(self) -> bool:
        """Return True when the driver holds an active broker lease."""
        return bool(cast("Any", self)._leased)

    @property
    def data_dictionary(self) -> Any:
        """Return optional metadata dictionary (not exposed over RPC proxy)."""
        return None

    def _build_rpc_request(
        self,
        op: str,
        *,
        slot_idx: int | None = None,
        generation: int | None = None,
        in_tx: bool | None = None,
        **extra: Any,
    ) -> BrokerRPCRequest:
        driver = cast("Any", self)
        return BrokerRPCRequest(
            request_id=driver._next_request_id(),
            op=op,
            pool_name=driver.pool_name,
            worker_pid=driver.worker_pid,
            slot_idx=driver.slot_idx if slot_idx is None else slot_idx,
            generation=driver.generation if generation is None else generation,
            in_tx=driver._in_tx if in_tx is None else in_tx,
            **extra,
        )

    @staticmethod
    def _map_proxy_exception(exc: BaseException) -> SQLSpecError | None:
        return exc if isinstance(exc, SQLSpecError) else None

    def _can_project(self) -> bool:
        """Use the normal SQLSpec pipeline for observers, automatic transactions and custom drivers."""
        driver = cast("Any", self)
        return (
            type(self) in (ProxySyncDriver, ProxyAsyncDriver)
            and driver._cache_hit_executor is not None
            and not driver._auto_begin_on_write
            and driver.observability.is_idle
        )

    @staticmethod
    def _raise_for_error(response: BrokerRPCResponse) -> None:
        """Raise typed exception when response.ok is False."""
        _raise_for_error(response)


class ProxySyncDriver(_BaseProxyDriverMixin, SyncProjection):
    """Synchronous SQLSpec proxy driver executing queries through SQLSpecSyncProvider and SHM leases.

    Struct projections trust the database column types. They call the struct constructor
    directly, so field annotations perform no validation or coercion. Use ``__post_init__``
    for application invariants.
    """

    __slots__ = (
        "_broker_lease",
        "_context_entered",
        "_in_tx",
        "_leased",
        "_request_seq",
        "_transport_fn",
        "_transport_mode",
        "broker",
        "dialect",
        "generation",
        "last_response",
        "pool_name",
        "provider",
        "slot_idx",
        "worker_pid",
    )

    def __init__(
        self,
        provider: SQLSpecSyncProvider | Callable[[BrokerRPCRequest], BrokerRPCResponse] | Callable[[bytes], bytes],
        broker: Any = None,
        *,
        pool_name: str = "default",
        worker_pid: int | None = None,
        slot_idx: int = 0,
        generation: int = 0,
        statement_config: Any = None,
        dialect: str | None = None,
        driver_features: dict[str, Any] | None = None,
    ) -> None:
        """Initialize ProxySyncDriver with a SQLSpecSyncProvider or RPC transport callable."""
        if isinstance(provider, SQLSpecSyncProvider):
            self.provider: SQLSpecSyncProvider | None = provider
            self._transport_fn: Callable[[Any], Any] = provider.handle_request
            self._transport_mode: str | None = "rpc"
            resolved_broker = broker if broker is not None else provider.broker
            upstream_cfg = provider.resolve_upstream_optional(pool_name)
        elif callable(provider):
            self.provider = None
            self._transport_fn = provider
            self._transport_mode = None
            resolved_broker = broker
            upstream_cfg = None
        else:
            raise ImproperConfigurationError("ProxySyncDriver requires a SQLSpecSyncProvider or callable RPC transport")

        resolved_stmt_cfg = statement_config or getattr(upstream_cfg, "statement_config", None) or StatementConfig()
        resolved_feats = (
            driver_features if driver_features is not None else dict(getattr(upstream_cfg, "driver_features", {}) or {})
        )
        super().__init__(
            connection=self,
            statement_config=resolved_stmt_cfg,
            driver_features=resolved_feats,
        )
        resolved_dialect = (
            dialect
            or getattr(upstream_cfg, "dialect", None)
            or getattr(resolved_stmt_cfg, "dialect", None)
            or "sqlspec"
        )
        self.dialect = str(resolved_dialect)
        self.broker = resolved_broker
        self.pool_name = pool_name
        self.worker_pid = worker_pid if worker_pid is not None else os.getpid()
        self.slot_idx = slot_idx
        self.generation = generation
        self.last_response: BrokerRPCResponse | None = None
        self._broker_lease: Any = None
        self._leased: bool = generation > 0
        self._context_entered: bool = False
        self._in_tx: bool = False
        self._transaction_depth: int = 0
        self._request_seq: int = 0
        cls = type(self)
        if (
            cls.build_statement_result is ProxySyncDriver.build_statement_result
            and cls.dispatch_execute is ProxySyncDriver.dispatch_execute
        ):
            self.set_cached_statement_executor(
                BaseSyncDriver._run_cached_statement,
                state=(self._rpc_cached_fetch_rows, self._rpc_cached_run_dml, self._map_proxy_exception),
                owner=ProxySyncDriver,
            )

    def acquire_lease(self) -> tuple[int, int]:
        """Acquire a connection lease and pin an upstream session in SQLSpecSyncProvider."""
        if self._leased:
            return self.slot_idx, self.generation

        slot_idx = self.slot_idx
        generation = 0
        if self.broker is not None:
            lease = self._acquire_broker_lease()
            self._broker_lease = lease
            slot_idx, generation = extract_lease_coords(lease)

        try:
            resp = self._send_rpc(
                self._build_rpc_request("acquire", slot_idx=slot_idx, generation=generation, in_tx=False),
                record_last=False,
            )
            self._raise_for_error(resp)
        except BaseException:
            failed_lease = self._broker_lease
            self._broker_lease = None
            if failed_lease is not None:
                failed_slot, failed_gen = extract_lease_coords(failed_lease)
                self._release_broker_lease(failed_lease, slot_idx=failed_slot, generation=failed_gen)
            raise
        self.slot_idx = resp.slot_idx
        self.generation = resp.generation
        self._leased = True
        self._in_tx = resp.in_tx
        return self.slot_idx, self.generation

    def release_lease(self) -> None:
        """Release the active connection lease and unpin the upstream session."""
        if not self._leased:
            return
        was_in_tx = self._in_tx
        self._in_tx = False
        self._transaction_depth = 0
        self._leased = False
        lease = self._broker_lease
        self._broker_lease = None
        try:
            rel_resp = self._send_rpc(
                self._build_rpc_request("release", in_tx=was_in_tx),
                record_last=False,
            )
            self._raise_for_error(rel_resp)
        except BaseException as exc:
            self._quarantine_broker_lease(lease)
            if isinstance(exc, Exception) and not isinstance(exc, LeaseQuarantinedError):
                raise LeaseQuarantinedError(self.slot_idx, self.generation, str(exc)) from exc
            raise
        self._release_broker_lease(lease)

    def close(self) -> None:
        """Close open streams and release the held proxy lease."""
        self._context_entered = False
        try:
            self._close_open_streams(error=False)
        finally:
            self.release_lease()

    def begin(self) -> None:
        """Begin a transaction pinned to the current connection lease."""
        self.acquire_lease()
        resp = self._send_rpc(self._build_rpc_request("begin"))
        self._raise_for_error(resp)
        self._in_tx = True
        if self._transaction_depth == 0:
            self._transaction_depth = 1

    def commit(self) -> None:
        """Commit the active pinned transaction."""
        try:
            resp = self._send_rpc(self._build_rpc_request("commit"))
            self._raise_for_error(resp)
            self._in_tx = False
            self._transaction_depth = 0
        finally:
            if not self._context_entered:
                self.release_lease()

    def rollback(self) -> None:
        """Roll back the active pinned transaction."""
        if not self._leased and not self._in_tx:
            self._transaction_depth = 0
            return
        try:
            resp = self._send_rpc(self._build_rpc_request("rollback"))
            self._raise_for_error(resp)
            self._in_tx = False
            self._transaction_depth = 0
        finally:
            if not self._context_entered:
                self.release_lease()

    def dispatch_execute(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a single SQL statement on the proxy driver."""
        with self._operation_lease():
            compiled_sql, compiled_params, prepared = self._compile_statement(statement)
            if prepared.returns_rows():
                options = statement.statement_config.execution_args
                mode = options.get("vertebra_json") if options else None
                resp = self._send_rpc(
                    self._build_rpc_request("select", sql=compiled_sql, params=compiled_params, json_projection=mode)
                )
                self._raise_for_error(resp)
                rows, columns = self._read_projection(resp, _RAW_ROWS if mode == "raw" else _TUPLE_ROWS)
                return self.create_execution_result(
                    cursor,
                    selected_data=rows,
                    row_format="tuple",
                    column_names=columns,
                    data_row_count=len(rows),
                    is_select_result=True,
                )
            resp = self._send_rpc(self._build_rpc_request("execute", sql=compiled_sql, params=compiled_params))
            self._raise_for_error(resp)
            return self.create_execution_result(cursor, rowcount_override=int(resp.rowcount))

    def dispatch_execute_many(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a SQL statement with multiple parameter sets on the proxy driver."""
        with self._operation_lease():
            compiled_sql, parameter_sets = statement.compile()
            bound_sets = self.prepare_driver_parameters(
                parameter_sets,
                statement.statement_config,
                is_many=True,
                prepared_statement=statement,
            )
            unwrapped_sets = _unwrap_typed_value(bound_sets)
            normalized_many: list[list[Any] | dict[str, Any]] = [
                item
                if isinstance(item, dict)
                else list(item)
                if isinstance(item, Sequence) and not isinstance(item, str | bytes | bytearray)
                else [item]
                for item in unwrapped_sets
            ]
            resp = self._send_rpc(
                self._build_rpc_request("execute_many", sql=compiled_sql, many_params=normalized_many)
            )
            self._raise_for_error(resp)
            return self.create_execution_result(cursor, rowcount_override=int(resp.rowcount), is_many_result=True)

    def dispatch_execute_script(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a multi-statement SQL script on a single leased proxy session."""
        with self._operation_lease():
            return super().dispatch_execute_script(cursor, statement)

    def dispatch_select_stream(self, statement: SQL, chunk_size: int) -> SyncRowStream[dict[str, Any]]:
        """Return a chunked RPC row stream backed by stream_open, stream_fetch, and stream_close."""
        return SyncRowStream(_BrokerChunkSyncRowSource(self, statement, chunk_size))

    def handle_database_exceptions(self) -> BaseSyncExceptionHandler:
        """Return sync exception handler for proxy driver operations."""
        return BaseSyncExceptionHandler()

    @contextmanager
    def with_cursor(self, connection: Any) -> Generator[Any]:
        """Yield the active proxy connection as a cursor handle."""
        yield connection

    def collect_rows(self, cursor: Any, fetched: list[Any]) -> tuple[list[Any], list[str], int]:
        """Collect normalized dictionary rows and column names from fetched proxy results."""
        columns = (
            list(cursor.columns)
            if isinstance(cursor, BrokerRPCResponse)
            else (list(fetched[0].keys()) if fetched and isinstance(fetched[0], dict) else [])
        )
        rows = self._rows_to_dicts(fetched, columns)
        if not columns and rows:
            columns = list(rows[0].keys())
        return rows, columns, len(rows)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Resolve affected row count from a proxy cursor or last RPC response."""
        raw: Any
        if isinstance(cursor, BrokerRPCResponse):
            raw = cursor.rowcount
        elif self.last_response is not None:
            raw = self.last_response.rowcount
        else:
            return 0
        if isinstance(raw, bool) or not isinstance(raw, int):
            return 0
        return raw if raw > 0 else 0

    def resolve_last_inserted_id(self, cursor: Any) -> int | str | None:
        """Return `None` so cached `INSERT` paths stay aligned with broker `dispatch_execute`."""
        return None

    def execute_stack(
        self,
        stack: StatementStack,
        *,
        continue_on_error: bool = False,
    ) -> tuple[StackResult, ...]:
        """Execute a StatementStack sequentially over the active proxy session lease."""
        raw_stack: Any = stack
        if not isinstance(raw_stack, StatementStack):
            msg = "execute_stack expects a StatementStack instance"
            raise TypeError(msg)
        if not stack:
            msg = "Cannot execute an empty StatementStack"
            raise ValueError(msg)

        results: list[StackResult] = []
        single_transaction = not continue_on_error
        with self._operation_lease():
            caller_in_tx = self._in_tx
            started_tx = False
            started_op_tx = False
            try:
                if single_transaction and not caller_in_tx:
                    self._send_tx_rpc("begin", next_in_tx=True)
                    started_tx = True

                for index, operation in enumerate(stack.operations):
                    started_op_tx = False
                    if continue_on_error and not caller_in_tx:
                        self._send_tx_rpc("begin", next_in_tx=True)
                        started_op_tx = True
                    try:
                        op_res = self._execute_stack_operation_sync(operation)
                    except Exception as exc:
                        if started_op_tx:
                            started_op_tx = False
                            self._send_tx_rpc("rollback", next_in_tx=False)
                        stack_error = StackExecutionError(
                            index,
                            str(operation.statement),
                            exc,
                            adapter=type(self).__name__,
                            mode="continue-on-error" if continue_on_error else "fail-fast",
                        )
                        if started_tx and not continue_on_error:
                            started_tx = False
                            self._send_tx_rpc("rollback", next_in_tx=False)
                        if continue_on_error:
                            results.append(StackResult.from_error(stack_error))
                            continue
                        raise stack_error from exc
                    if started_op_tx:
                        started_op_tx = False
                        self._send_tx_rpc("commit", next_in_tx=False)
                    results.append(StackResult(result=op_res))

                if started_tx:
                    started_tx = False
                    self._send_tx_rpc("commit", next_in_tx=False)
            except BaseException:
                if started_op_tx:
                    self._send_tx_rpc("rollback", next_in_tx=False)
                if started_tx:
                    self._send_tx_rpc("rollback", next_in_tx=False)
                raise
        return tuple(results)

    def select_to_arrow(
        self,
        statement: Statement | QueryBuilder,
        /,
        *parameters: StatementParameters | StatementFilter,
        statement_config: StatementConfig | None = None,
        return_format: ArrowReturnFormat = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any = None,
        **kwargs: Any,
    ) -> ArrowResult:
        """Execute a SELECT statement and return a zero-copy ArrowResult from SharedArrowBuffer."""
        if native_only and import_optional("pyarrow") is None:
            msg = f"Adapter '{type(self).__name__}' requires pyarrow for native Arrow results when native_only=True."
            raise SQLSpecImproperConfigurationError(msg)
        effective_cfg = statement_config or self.statement_config
        with self._operation_lease():
            compiled_sql, compiled_params, prepared = self._compile_statement(
                statement,
                parameters,
                statement_config=effective_cfg,
                kwargs=kwargs,
            )
            resp = self._send_rpc(self._build_rpc_request("select_to_arrow", sql=compiled_sql, params=compiled_params))
            self._raise_for_error(resp)
            if native_only and not resp.is_arrow_shm:
                msg = f"Adapter '{type(self).__name__}' did not return native SHM Arrow results when native_only=True."
                raise SQLSpecImproperConfigurationError(msg)
            if resp.is_arrow_shm:
                try:
                    table = self._read_arrow_shm_table(
                        resp.arrow_shm_name,
                        resp.arrow_byte_len,
                        resp.rowcount,
                        resp.columns,
                    )
                finally:
                    self._release_arrow_shm(resp.arrow_shm_name)
            else:
                dict_rows = self._rows_to_dicts(resp.rows, resp.columns)
                table = self._coerce_inline_arrow_table(dict_rows, columns=resp.columns)
            return self._wrap_arrow_result(
                prepared,
                compiled_sql,
                table,
                statement_config=effective_cfg,
                return_format=return_format,
                batch_size=batch_size,
                arrow_schema=arrow_schema,
            )

    @staticmethod
    def compile_with_broker(
        driver: SyncDriverAdapterBase | AsyncDriverAdapterBase,
        broker: Any,
        dialect: str,
        statement: Any,
        parameters: tuple[Any, ...] = (),
        *,
        statement_config: StatementConfig | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> tuple[str, list[Any] | dict[str, Any], SQL]:
        """Compile a SQL statement, QueryBuilder, filters, and kwargs via SQLSpec."""
        effective_cfg = statement_config or driver.statement_config
        prepared = driver.prepare_statement(
            statement,
            parameters,
            statement_config=effective_cfg,
            kwargs=kwargs or {},
        )
        compiled_sql, compiled_params = prepared.compile()
        prepared_params = driver.prepare_driver_parameters(
            compiled_params,
            prepared.statement_config,
            prepared_statement=prepared,
        )
        unwrapped_params = _unwrap_typed_value(prepared_params)
        rpc_params = ProxySyncDriver._coerce_rpc_params(unwrapped_params)
        return compiled_sql, rpc_params, prepared

    def __enter__(self) -> ProxySyncDriver:
        """Enter context manager and acquire a pinned broker lease."""
        self._context_entered = True
        self.acquire_lease()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Exit context manager, closing open streams and releasing the lease."""
        self._context_entered = False
        try:
            self._close_open_streams(error=exc_type is not None)
        finally:
            self.release_lease()

    def _connection_in_transaction(self) -> bool:
        """Return True when the pinned proxy lease holds an active transaction."""
        return self._in_tx

    def _next_request_id(self) -> int:
        """Increment and return the next monotonically increasing request ID."""
        self._request_seq += 1
        return self._request_seq

    @contextmanager
    def _operation_lease(self) -> Generator[None]:
        """Ensure a lease is held for an operation, releasing it afterwards when not context-pinned."""
        auto_acquired = not self._leased
        if auto_acquired:
            self.acquire_lease()
        try:
            yield
        finally:
            if auto_acquired and not self._context_entered and not self._in_tx:
                self.release_lease()

    def _compile_statement(
        self,
        statement: Any,
        parameters: tuple[Any, ...] = (),
        *,
        statement_config: StatementConfig | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> tuple[str, list[Any] | dict[str, Any], SQL]:
        """Compile statement, parameters, filters, and kwargs using SQLSpec and optional broker cache."""
        return self.compile_with_broker(
            self,
            self.broker,
            str(self.dialect),
            statement,
            parameters,
            statement_config=statement_config,
            kwargs=kwargs,
        )

    @staticmethod
    def _coerce_rpc_params(compiled_params: Any) -> list[Any] | dict[str, Any]:
        if compiled_params is None:
            return []
        if isinstance(compiled_params, Mapping):
            return dict(compiled_params)
        if isinstance(compiled_params, Sequence) and not isinstance(compiled_params, str | bytes | bytearray):
            return list(compiled_params)
        return [compiled_params]

    @staticmethod
    def _read_arrow_shm_cursor(
        shm_name: str,
        byte_len: int,
        row_count: int,
        columns: Sequence[str],
    ) -> ArrowCursor:
        """Open a VTBARROW SHM segment as an ArrowCursor without eager row materialization."""
        native_cur = NativeArrowCursor(shm_name, byte_len, row_count)
        return ArrowCursor(native_cur, columns=columns, used_shm=True, row_count=row_count)

    @classmethod
    def _read_arrow_shm_table(
        cls,
        shm_name: str,
        byte_len: int,
        row_count: int,
        columns: Sequence[str],
    ) -> Any:
        """Decode a VTBARROW SHM segment into an Arrow Table or ArrowCursor."""
        cursor = cls._read_arrow_shm_cursor(shm_name, byte_len, row_count, columns)
        pa = import_optional("pyarrow")
        if pa is not None:
            return cursor.to_arrow_table()
        return ArrowCursor(
            bytes(cursor.buffer_view()),
            rows=[tuple(r.get(c) for c in columns) for r in cursor.to_pylist()],
            columns=columns,
        )

    @staticmethod
    def _coerce_inline_arrow_table(
        dict_rows: list[dict[str, Any]],
        *,
        columns: Sequence[str] | None = None,
    ) -> Any:
        """Coerce inline RPC rows into a PyArrow Table when available or an ArrowCursor otherwise."""
        pa = import_optional("pyarrow")
        if pa is not None:
            return _coerce_pyarrow_table(pa, dict_rows, columns=columns)
        cols = tuple(columns) if columns else (tuple(dict_rows[0].keys()) if dict_rows else ())
        tuple_rows = [tuple(row.get(c) for c in cols) for row in dict_rows]
        return ArrowCursor(b"", rows=tuple_rows, columns=cols)

    def _read_projection(self, resp: BrokerRPCResponse, projection: _Projection) -> Any:
        if not resp.is_arrow_shm:
            return projection.inline(resp)
        try:
            return projection.arrow(resp)
        finally:
            self._release_arrow_shm(resp.arrow_shm_name)

    def _rpc_cached_fetch_rows(self, sql: str, params: Any = ()) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        with self._operation_lease():
            binds = ProxySyncDriver._coerce_rpc_params(_unwrap_typed_value(params))
            resp = self._send_rpc(self._build_rpc_request("execute", sql=sql, params=binds))
            self._raise_for_error(resp)
            rows, columns = self._read_projection(resp, _TUPLE_ROWS)
            return rows, tuple(columns)

    def _rpc_cached_run_dml(self, sql: str, params: Any = ()) -> tuple[int, None]:
        with self._operation_lease():
            binds = ProxySyncDriver._coerce_rpc_params(_unwrap_typed_value(params))
            resp = self._send_rpc(self._build_rpc_request("execute", sql=sql, params=binds))
            self._raise_for_error(resp)
            return resp.rowcount, None

    def _execute_projection(
        self,
        statement: Statement | QueryBuilder,
        parameters: tuple[Any, ...],
        statement_config: StatementConfig | None,
        kwargs: dict[str, Any],
        return_format: WireFormat | None,
        json_decode_mode: JsonMode,
    ) -> SQLResult | RawJsonResponse | RawMsgPackResponse:
        status = response_status(kwargs) if return_format is not None else 200
        if return_format is None or not self._can_project():
            config = projection_config(statement_config or self.statement_config, raw=return_format is None)
            result = SyncDriverAdapterBase.execute(self, statement, *parameters, statement_config=config, **kwargs)
            if return_format is None:
                return result
            return wire_response(result.get_data() if result.data else [], return_format, status)
        response: RawJsonResponse | RawMsgPackResponse = self._project_statement(
            statement, parameters, statement_config, kwargs, _Projection(format=return_format, status=status)
        )
        return response

    def _select_structs(
        self,
        statement: Statement | QueryBuilder,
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
        if mode != "decode" or not self._can_project():
            result = self.execute(statement, *parameters, statement_config=config, json_decode_mode=mode, **kwargs)
            return hydrate_result(result, schema_type, one=one, optional=optional)
        return self._project_statement(
            statement, parameters, config, kwargs, _Projection(schema_type=schema_type, one=one, optional=optional)
        )

    def _project_statement(
        self,
        statement: Statement | QueryBuilder,
        parameters: tuple[Any, ...],
        config: StatementConfig | None,
        kwargs: dict[str, Any],
        projection: _Projection,
    ) -> Any:
        with self._operation_lease():
            sql, params, prepared = self._compile_statement(
                statement, parameters, statement_config=config, kwargs=kwargs
            )
            op = "select" if prepared.returns_rows() else "execute"
            mode = "decode" if projection.format is not None else None
            resp = self._send_rpc(self._build_rpc_request(op, sql=sql, params=params, json_projection=mode))
            self._raise_for_error(resp)
            return self._read_projection(resp, projection)

    def _execute_stack_operation_sync(self, operation: Any) -> SQLResult | ArrowResult:
        kwargs = dict(operation.keyword_arguments) if operation.keyword_arguments else {}
        if operation.method == "execute":
            compiled_sql, compiled_params, prepared = self._compile_statement(
                operation.statement,
                operation.arguments,
                kwargs=kwargs,
            )
            is_query = prepared.returns_rows()
            resp = self._send_rpc(
                self._build_rpc_request("select" if is_query else "execute", sql=compiled_sql, params=compiled_params)
            )
            self._raise_for_error(resp)
            if is_query:
                rows, columns = self._read_projection(resp, _TUPLE_ROWS)
                return SQLResult(
                    statement=prepared,
                    data=rows,
                    row_format="tuple",
                    rows_affected=len(rows),
                    column_names=columns,
                    operation_type=prepared.operation_type,
                )
            return SQLResult(
                statement=prepared, rows_affected=int(resp.rowcount), operation_type=prepared.operation_type
            )
        if operation.method == "execute_many":
            if not operation.arguments:
                msg = "execute_many stack operation requires parameter sets"
                raise ValueError(msg)
            parameter_sets = operation.arguments[0]
            filters = operation.arguments[1:]
            return self.execute_many(operation.statement, parameter_sets, *filters, **kwargs)
        if operation.method == "execute_script":
            return self.execute_script(operation.statement, *operation.arguments, **kwargs)
        if operation.method == "execute_arrow":
            return self.select_to_arrow(operation.statement, *operation.arguments, **kwargs)
        msg = f"Unsupported stack operation method: {operation.method}"
        raise ValueError(msg)

    @staticmethod
    def _wrap_arrow_result(
        statement: Any,
        compiled_sql: str,
        table: Any,
        *,
        statement_config: StatementConfig | None = None,
        return_format: ArrowReturnFormat = "table",
        batch_size: int | None = None,
        arrow_schema: Any = None,
    ) -> ArrowResult:
        """Wrap a PyArrow table in a sqlspec ``ArrowResult`` preserving schema, format, and row counts."""
        if return_format not in {"table", "batch", "batches", "reader"}:
            msg = f"Unsupported Arrow return_format: {return_format!r}"
            raise ValueError(msg)
        prepared = statement if isinstance(statement, SQL) else SQL(compiled_sql, statement_config=statement_config)
        if arrow_schema is not None and hasattr(table, "cast"):
            table = table.cast(arrow_schema)
        num_rows = getattr(table, "num_rows", len(table) if hasattr(table, "__len__") else 0)
        arrow_data: Any = table
        if return_format != "table":
            if not hasattr(table, "to_batches"):
                msg = f"Arrow return_format={return_format!r} requires pyarrow"
                raise SQLSpecImproperConfigurationError(msg)
            batches = table.to_batches(max_chunksize=batch_size)
            if return_format == "batch":
                if batches:
                    arrow_data = batches[0]
                else:
                    pa = import_optional("pyarrow")
                    if pa is not None:
                        arrow_data = pa.RecordBatch.from_arrays(
                            [pa.array([], type=field.type) for field in table.schema],
                            schema=table.schema,
                        )
            elif return_format == "batches":
                arrow_data = list(batches)
            elif return_format == "reader":
                arrow_data = table.to_reader(max_chunksize=batch_size)
        return ArrowResult(statement=prepared, data=arrow_data, rows_affected=num_rows)

    def _send_rpc(self, request: BrokerRPCRequest, *, record_last: bool = True) -> BrokerRPCResponse:
        """Dispatch a BrokerRPCRequest over the configured provider or raw transport."""
        if self._transport_mode == "raw":
            res = self._transport_fn(encode_msgpack_bytes(request))
        elif self._transport_mode == "rpc":
            res = self._transport_fn(request)
        else:
            try:
                res = self._transport_fn(request)
                if isinstance(res, (BrokerRPCResponse, bytes, bytearray, memoryview)):
                    self._transport_mode = "rpc"
            except TypeError:
                res = self._transport_fn(encode_msgpack_bytes(request))
                if isinstance(res, (BrokerRPCResponse, bytes, bytearray, memoryview)):
                    self._transport_mode = "raw"

        if isinstance(res, (bytes, bytearray, memoryview)):
            try:
                resp = decode_msgpack(res, type=BrokerRPCResponse)
            except (msgspec.DecodeError, msgspec.ValidationError, TypeError, ValueError) as exc:
                msg = f"Malformed broker RPC response frame: {exc}"
                raise DataError(msg) from exc
        elif isinstance(res, BrokerRPCResponse):
            resp = res
        else:
            msg = f"Unexpected RPC transport response type: {type(res).__name__}"
            raise TypeError(msg)
        if self.provider is None:
            _validate_rpc_response(resp)
        if record_last:
            self.last_response = resp
        return resp

    def _send_tx_rpc(self, op: str, *, next_in_tx: bool) -> None:
        resp = self._send_rpc(self._build_rpc_request(op))
        self._raise_for_error(resp)
        self._in_tx = next_in_tx
        self._transaction_depth = 1 if next_in_tx else 0

    def _release_arrow_shm(self, shm_name: str) -> None:
        """Send arrow_release RPC and unlink the shared-memory Arrow segment."""
        if not shm_name:
            return
        try:
            self._send_rpc(
                self._build_rpc_request("arrow_release", arrow_shm_name=shm_name),
                record_last=False,
            )
        finally:
            _unlink_arrow_shm(shm_name)

    def _acquire_broker_lease(self) -> Any:
        """Acquire a lease from self.broker via shared lease helpers unless shared with provider."""
        if self.broker is None or (self.provider is not None and self.broker is self.provider.broker):
            return None
        return acquire_lease(self.broker, self.pool_name, self.worker_pid)

    def _quarantine_broker_lease(self, lease: Any) -> None:
        """Quarantine a directly held broker lease via shared lease helpers."""
        quarantine_lease(self.broker, lease, ignore_invalid_state=True)

    def _release_broker_lease(
        self,
        lease: Any,
        *,
        slot_idx: int | None = None,
        generation: int | None = None,
    ) -> None:
        """Release a directly acquired broker lease via shared lease helpers."""
        release_lease(
            self.broker,
            lease,
            slot_idx=self.slot_idx if slot_idx is None else slot_idx,
            generation=self.generation if generation is None else generation,
        )

    @staticmethod
    def _rows_to_dicts(
        rows: Sequence[dict[str, Any] | tuple[Any, ...] | list[Any]],
        columns: Sequence[str],
    ) -> list[dict[str, Any]]:
        """Convert a sequence of dict or tuple rows into a list of dictionaries."""
        if not rows:
            return []
        first = rows[0]
        col_names = list(columns) if columns else [f"c{idx}" for idx in range(len(first))]
        return [dict(r) if isinstance(r, dict) else dict(zip(col_names, r, strict=False)) for r in rows]


class ProxyAsyncDriver(_BaseProxyDriverMixin, AsyncProjection):
    """Asynchronous SQLSpec proxy driver executing queries through SQLSpecAsyncProvider and SHM leases.

    Struct projections trust the database column types. They call the struct constructor
    directly, so field annotations perform no validation or coercion. Use ``__post_init__``
    for application invariants.
    """

    __slots__ = (
        "_broker_lease",
        "_context_entered",
        "_in_tx",
        "_leased",
        "_request_seq",
        "_transport_fn",
        "_transport_mode",
        "broker",
        "dialect",
        "generation",
        "last_response",
        "pool_name",
        "provider",
        "slot_idx",
        "worker_pid",
    )

    def __init__(
        self,
        provider: SQLSpecAsyncProvider | Callable[[BrokerRPCRequest], Any] | Callable[[bytes], Any],
        broker: Any = None,
        *,
        pool_name: str = "default",
        worker_pid: int | None = None,
        slot_idx: int = 0,
        generation: int = 0,
        statement_config: Any = None,
        dialect: str | None = None,
        driver_features: dict[str, Any] | None = None,
    ) -> None:
        """Initialize ProxyAsyncDriver with a SQLSpecAsyncProvider or async RPC transport callable."""
        if isinstance(provider, SQLSpecAsyncProvider):
            self.provider: SQLSpecAsyncProvider | None = provider
            self._transport_fn: Callable[[Any], Any] = provider.handle_request
            self._transport_mode: str | None = "rpc"
            resolved_broker = broker if broker is not None else provider.broker
            upstream_cfg = provider.resolve_upstream_optional(pool_name)
        elif callable(provider):
            self.provider = None
            self._transport_fn = provider
            self._transport_mode = None
            resolved_broker = broker
            upstream_cfg = None
        else:
            raise ImproperConfigurationError(
                "ProxyAsyncDriver requires a SQLSpecAsyncProvider or callable RPC transport"
            )

        resolved_stmt_cfg = statement_config or getattr(upstream_cfg, "statement_config", None) or StatementConfig()
        resolved_feats = (
            driver_features if driver_features is not None else dict(getattr(upstream_cfg, "driver_features", {}) or {})
        )
        super().__init__(
            connection=self,
            statement_config=resolved_stmt_cfg,
            driver_features=resolved_feats,
        )
        resolved_dialect = (
            dialect
            or getattr(upstream_cfg, "dialect", None)
            or getattr(resolved_stmt_cfg, "dialect", None)
            or "sqlspec"
        )
        self.dialect = str(resolved_dialect)
        self.broker = resolved_broker
        self.pool_name = pool_name
        self.worker_pid = worker_pid if worker_pid is not None else os.getpid()
        self.slot_idx = slot_idx
        self.generation = generation
        self.last_response: BrokerRPCResponse | None = None
        self._broker_lease: Any = None
        self._leased: bool = generation > 0
        self._context_entered: bool = False
        self._in_tx: bool = False
        self._transaction_depth: int = 0
        self._request_seq: int = 0
        cls = type(self)
        if (
            cls.build_statement_result is ProxyAsyncDriver.build_statement_result
            and cls.dispatch_execute is ProxyAsyncDriver.dispatch_execute
        ):
            self.set_cached_statement_executor(
                BaseAsyncDriver._run_cached_statement,
                state=(self._rpc_cached_fetch_rows, self._rpc_cached_run_dml, self._map_proxy_exception),
                owner=ProxyAsyncDriver,
            )

    async def acquire_lease(self) -> tuple[int, int]:
        """Acquire a connection lease asynchronously and pin an upstream session."""
        if self._leased:
            return self.slot_idx, self.generation

        slot_idx = self.slot_idx
        generation = 0
        if self.broker is not None:
            lease = await self._acquire_broker_lease()
            self._broker_lease = lease
            slot_idx, generation = extract_lease_coords(lease)

        try:
            resp = await self._send_rpc(
                self._build_rpc_request("acquire", slot_idx=slot_idx, generation=generation, in_tx=False),
                record_last=False,
            )
            self._raise_for_error(resp)
        except BaseException:
            failed_lease = self._broker_lease
            self._broker_lease = None
            if failed_lease is not None:
                failed_slot, failed_gen = extract_lease_coords(failed_lease)
                await release_lease_async(
                    self.broker,
                    failed_lease,
                    slot_idx=failed_slot,
                    generation=failed_gen,
                )
            raise
        self.slot_idx = resp.slot_idx
        self.generation = resp.generation
        self._leased = True
        self._in_tx = resp.in_tx
        return self.slot_idx, self.generation

    async def release_lease(self) -> None:
        """Release the active connection lease asynchronously and unpin the upstream session."""
        if not self._leased:
            return
        was_in_tx = self._in_tx
        self._in_tx = False
        self._transaction_depth = 0
        self._leased = False
        lease = self._broker_lease
        self._broker_lease = None
        try:
            rel_resp = await self._send_rpc(
                self._build_rpc_request("release", in_tx=was_in_tx),
                record_last=False,
            )
            self._raise_for_error(rel_resp)
        except BaseException as exc:
            await quarantine_lease_async(self.broker, lease, ignore_invalid_state=True)
            if isinstance(exc, Exception) and not isinstance(exc, LeaseQuarantinedError):
                raise LeaseQuarantinedError(self.slot_idx, self.generation, str(exc)) from exc
            raise
        await release_lease_async(
            self.broker,
            lease,
            slot_idx=self.slot_idx,
            generation=self.generation,
        )

    async def close(self) -> None:
        """Close open streams and release the held async proxy lease."""
        self._context_entered = False
        try:
            await self._close_open_streams(error=False)
        finally:
            await self.release_lease()

    async def begin(self) -> None:
        """Begin a transaction pinned to the current connection lease."""
        await self.acquire_lease()
        resp = await self._send_rpc(self._build_rpc_request("begin"))
        self._raise_for_error(resp)
        self._in_tx = True
        if self._transaction_depth == 0:
            self._transaction_depth = 1

    async def commit(self) -> None:
        """Commit the active pinned transaction."""
        try:
            resp = await self._send_rpc(self._build_rpc_request("commit"))
            self._raise_for_error(resp)
            self._in_tx = False
            self._transaction_depth = 0
        finally:
            if not self._context_entered:
                await self.release_lease()

    async def rollback(self) -> None:
        """Roll back the active pinned transaction."""
        if not self._leased and not self._in_tx:
            self._transaction_depth = 0
            return
        try:
            resp = await self._send_rpc(self._build_rpc_request("rollback"))
            self._raise_for_error(resp)
            self._in_tx = False
            self._transaction_depth = 0
        finally:
            if not self._context_entered:
                await self.release_lease()

    async def dispatch_execute(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a single SQL statement asynchronously on the proxy driver."""
        async with self._operation_lease():
            compiled_sql, compiled_params, prepared = self._compile_statement(statement)
            if prepared.returns_rows():
                options = statement.statement_config.execution_args
                mode = options.get("vertebra_json") if options else None
                resp = await self._send_rpc(
                    self._build_rpc_request("select", sql=compiled_sql, params=compiled_params, json_projection=mode)
                )
                self._raise_for_error(resp)
                rows, columns = await self._read_projection(resp, _RAW_ROWS if mode == "raw" else _TUPLE_ROWS)
                return self.create_execution_result(
                    cursor,
                    selected_data=rows,
                    row_format="tuple",
                    column_names=columns,
                    data_row_count=len(rows),
                    is_select_result=True,
                )
            resp = await self._send_rpc(self._build_rpc_request("execute", sql=compiled_sql, params=compiled_params))
            self._raise_for_error(resp)
            return self.create_execution_result(cursor, rowcount_override=int(resp.rowcount))

    async def dispatch_execute_many(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a SQL statement with multiple parameter sets asynchronously on the proxy driver."""
        async with self._operation_lease():
            compiled_sql, parameter_sets = statement.compile()
            bound_sets = self.prepare_driver_parameters(
                parameter_sets,
                statement.statement_config,
                is_many=True,
                prepared_statement=statement,
            )
            unwrapped_sets = _unwrap_typed_value(bound_sets)
            normalized_many: list[list[Any] | dict[str, Any]] = [
                item
                if isinstance(item, dict)
                else list(item)
                if isinstance(item, Sequence) and not isinstance(item, str | bytes | bytearray)
                else [item]
                for item in unwrapped_sets
            ]
            resp = await self._send_rpc(
                self._build_rpc_request("execute_many", sql=compiled_sql, many_params=normalized_many)
            )
            self._raise_for_error(resp)
            return self.create_execution_result(cursor, rowcount_override=int(resp.rowcount), is_many_result=True)

    async def dispatch_execute_script(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a multi-statement SQL script asynchronously on a single leased proxy session."""
        async with self._operation_lease():
            return await super().dispatch_execute_script(cursor, statement)

    def dispatch_select_stream(self, statement: SQL, chunk_size: int) -> AsyncRowStream[dict[str, Any]]:
        """Return an async chunked RPC row stream backed by stream_open, stream_fetch, and stream_close."""
        return AsyncRowStream(_BrokerChunkAsyncRowSource(self, statement, chunk_size))

    def handle_database_exceptions(self) -> BaseAsyncExceptionHandler:
        """Return async exception handler for proxy driver operations."""
        return BaseAsyncExceptionHandler()

    @asynccontextmanager
    async def with_cursor(self, connection: Any) -> AsyncGenerator[Any]:
        """Yield the active async proxy connection as a cursor handle."""
        yield connection

    def collect_rows(self, cursor: Any, fetched: list[Any]) -> tuple[list[Any], list[str], int]:
        """Collect normalized dictionary rows and column names from fetched async proxy results."""
        columns = (
            list(cursor.columns)
            if isinstance(cursor, BrokerRPCResponse)
            else (list(fetched[0].keys()) if fetched and isinstance(fetched[0], dict) else [])
        )
        rows = ProxySyncDriver._rows_to_dicts(fetched, columns)
        if not columns and rows:
            columns = list(rows[0].keys())
        return rows, columns, len(rows)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Resolve affected row count from an async proxy cursor or last RPC response."""
        raw: Any
        if isinstance(cursor, BrokerRPCResponse):
            raw = cursor.rowcount
        elif self.last_response is not None:
            raw = self.last_response.rowcount
        else:
            return 0
        if isinstance(raw, bool) or not isinstance(raw, int):
            return 0
        return raw if raw > 0 else 0

    def resolve_last_inserted_id(self, cursor: Any) -> int | str | None:
        """Return `None` so cached `INSERT` paths stay aligned with async broker `dispatch_execute`."""
        return None

    async def execute_stack(
        self,
        stack: StatementStack,
        *,
        continue_on_error: bool = False,
    ) -> tuple[StackResult, ...]:
        """Execute a StatementStack asynchronously over the active proxy session lease."""
        raw_stack: Any = stack
        if not isinstance(raw_stack, StatementStack):
            msg = "execute_stack expects a StatementStack instance"
            raise TypeError(msg)
        if not stack:
            msg = "Cannot execute an empty StatementStack"
            raise ValueError(msg)

        results: list[StackResult] = []
        single_transaction = not continue_on_error
        async with self._operation_lease():
            caller_in_tx = self._in_tx
            started_tx = False
            started_op_tx = False
            try:
                if single_transaction and not caller_in_tx:
                    await self._send_tx_rpc_async("begin", next_in_tx=True)
                    started_tx = True

                for index, operation in enumerate(stack.operations):
                    started_op_tx = False
                    if continue_on_error and not caller_in_tx:
                        await self._send_tx_rpc_async("begin", next_in_tx=True)
                        started_op_tx = True
                    try:
                        op_res = await self._execute_stack_operation_async(operation)
                    except Exception as exc:
                        if started_op_tx:
                            started_op_tx = False
                            await self._send_tx_rpc_async("rollback", next_in_tx=False)
                        stack_error = StackExecutionError(
                            index,
                            str(operation.statement),
                            exc,
                            adapter=type(self).__name__,
                            mode="continue-on-error" if continue_on_error else "fail-fast",
                        )
                        if started_tx and not continue_on_error:
                            started_tx = False
                            await self._send_tx_rpc_async("rollback", next_in_tx=False)
                        if continue_on_error:
                            results.append(StackResult.from_error(stack_error))
                            continue
                        raise stack_error from exc
                    if started_op_tx:
                        started_op_tx = False
                        await self._send_tx_rpc_async("commit", next_in_tx=False)
                    results.append(StackResult(result=op_res))

                if started_tx:
                    started_tx = False
                    await self._send_tx_rpc_async("commit", next_in_tx=False)
            except BaseException:
                if started_op_tx:
                    await self._send_tx_rpc_async("rollback", next_in_tx=False)
                if started_tx:
                    await self._send_tx_rpc_async("rollback", next_in_tx=False)
                raise
        return tuple(results)

    async def select_to_arrow(
        self,
        statement: Statement | QueryBuilder,
        /,
        *parameters: StatementParameters | StatementFilter,
        statement_config: StatementConfig | None = None,
        return_format: ArrowReturnFormat = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any = None,
        **kwargs: Any,
    ) -> ArrowResult:
        """Execute a SELECT statement asynchronously and return a zero-copy ArrowResult."""
        if native_only and import_optional("pyarrow") is None:
            msg = f"Adapter '{type(self).__name__}' requires pyarrow for native Arrow results when native_only=True."
            raise SQLSpecImproperConfigurationError(msg)
        effective_cfg = statement_config or self.statement_config
        async with self._operation_lease():
            compiled_sql, compiled_params, prepared = self._compile_statement(
                statement,
                parameters,
                statement_config=effective_cfg,
                kwargs=kwargs,
            )
            resp = await self._send_rpc(
                self._build_rpc_request("select_to_arrow", sql=compiled_sql, params=compiled_params)
            )
            self._raise_for_error(resp)
            if native_only and not resp.is_arrow_shm:
                msg = f"Adapter '{type(self).__name__}' did not return native SHM Arrow results when native_only=True."
                raise SQLSpecImproperConfigurationError(msg)
            if resp.is_arrow_shm:
                try:
                    table = await SyncPool.default().submit_async(
                        ProxySyncDriver._read_arrow_shm_table,
                        resp.arrow_shm_name,
                        resp.arrow_byte_len,
                        resp.rowcount,
                        resp.columns,
                    )
                finally:
                    await self._release_arrow_shm(resp.arrow_shm_name)
            else:
                dict_rows = ProxySyncDriver._rows_to_dicts(resp.rows, resp.columns)
                table = await SyncPool.default().submit_async(
                    ProxySyncDriver._coerce_inline_arrow_table, dict_rows, columns=resp.columns
                )
            return ProxySyncDriver._wrap_arrow_result(
                prepared,
                compiled_sql,
                table,
                statement_config=effective_cfg,
                return_format=return_format,
                batch_size=batch_size,
                arrow_schema=arrow_schema,
            )

    async def __aenter__(self) -> ProxyAsyncDriver:
        """Enter async context manager and acquire a pinned broker lease."""
        self._context_entered = True
        await self.acquire_lease()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Exit async context manager, closing open streams and releasing the lease."""
        self._context_entered = False
        try:
            await self._close_open_streams(error=exc_type is not None)
        finally:
            await self.release_lease()

    def _connection_in_transaction(self) -> bool:
        """Return True when the pinned proxy lease holds an active transaction."""
        return self._in_tx

    def _next_request_id(self) -> int:
        """Increment and return the next monotonically increasing request ID."""
        self._request_seq += 1
        return self._request_seq

    @asynccontextmanager
    async def _operation_lease(self) -> AsyncGenerator[None]:
        """Ensure a lease is held for an async operation, releasing it afterwards when not context-pinned."""
        auto_acquired = not self._leased
        if auto_acquired:
            await self.acquire_lease()
        try:
            yield
        finally:
            if auto_acquired and not self._context_entered and not self._in_tx:
                await self.release_lease()

    def _compile_statement(
        self,
        statement: Any,
        parameters: tuple[Any, ...] = (),
        *,
        statement_config: StatementConfig | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> tuple[str, list[Any] | dict[str, Any], SQL]:
        """Delegate statement compilation to ProxySyncDriver.compile_with_broker."""
        return ProxySyncDriver.compile_with_broker(
            self,
            self.broker,
            str(self.dialect),
            statement,
            parameters,
            statement_config=statement_config,
            kwargs=kwargs,
        )

    async def _read_projection(self, resp: BrokerRPCResponse, projection: _Projection) -> Any:
        if not resp.is_arrow_shm:
            return projection.inline(resp)
        try:
            return await SyncPool.default().submit_async(projection.arrow, resp)
        finally:
            await self._release_arrow_shm(resp.arrow_shm_name)

    async def _rpc_cached_fetch_rows(self, sql: str, params: Any = ()) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        async with self._operation_lease():
            binds = ProxySyncDriver._coerce_rpc_params(_unwrap_typed_value(params))
            resp = await self._send_rpc(self._build_rpc_request("execute", sql=sql, params=binds))
            self._raise_for_error(resp)
            rows, columns = await self._read_projection(resp, _TUPLE_ROWS)
            return rows, tuple(columns)

    async def _rpc_cached_run_dml(self, sql: str, params: Any = ()) -> tuple[int, None]:
        async with self._operation_lease():
            binds = ProxySyncDriver._coerce_rpc_params(_unwrap_typed_value(params))
            resp = await self._send_rpc(self._build_rpc_request("execute", sql=sql, params=binds))
            self._raise_for_error(resp)
            return resp.rowcount, None

    async def _execute_projection(
        self,
        statement: Statement | QueryBuilder,
        parameters: tuple[Any, ...],
        statement_config: StatementConfig | None,
        kwargs: dict[str, Any],
        return_format: WireFormat | None,
        json_decode_mode: JsonMode,
    ) -> SQLResult | RawJsonResponse | RawMsgPackResponse:
        status = response_status(kwargs) if return_format is not None else 200
        if return_format is None or not self._can_project():
            config = projection_config(statement_config or self.statement_config, raw=return_format is None)
            result = await AsyncDriverAdapterBase.execute(
                self, statement, *parameters, statement_config=config, **kwargs
            )
            if return_format is None:
                return result
            return wire_response(result.get_data() if result.data else [], return_format, status)
        response: RawJsonResponse | RawMsgPackResponse = await self._project_statement(
            statement, parameters, statement_config, kwargs, _Projection(format=return_format, status=status)
        )
        return response

    async def _select_structs(
        self,
        statement: Statement | QueryBuilder,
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
        if mode != "decode" or not self._can_project():
            result = await self.execute(
                statement, *parameters, statement_config=config, json_decode_mode=mode, **kwargs
            )
            return hydrate_result(result, schema_type, one=one, optional=optional)
        return await self._project_statement(
            statement, parameters, config, kwargs, _Projection(schema_type=schema_type, one=one, optional=optional)
        )

    async def _project_statement(
        self,
        statement: Statement | QueryBuilder,
        parameters: tuple[Any, ...],
        config: StatementConfig | None,
        kwargs: dict[str, Any],
        projection: _Projection,
    ) -> Any:
        async with self._operation_lease():
            sql, params, prepared = self._compile_statement(
                statement, parameters, statement_config=config, kwargs=kwargs
            )
            op = "select" if prepared.returns_rows() else "execute"
            mode = "decode" if projection.format is not None else None
            resp = await self._send_rpc(self._build_rpc_request(op, sql=sql, params=params, json_projection=mode))
            self._raise_for_error(resp)
            return await self._read_projection(resp, projection)

    async def _execute_stack_operation_async(self, operation: Any) -> SQLResult | ArrowResult:
        kwargs = dict(operation.keyword_arguments) if operation.keyword_arguments else {}
        if operation.method == "execute":
            compiled_sql, compiled_params, prepared = self._compile_statement(
                operation.statement,
                operation.arguments,
                kwargs=kwargs,
            )
            is_query = prepared.returns_rows()
            resp = await self._send_rpc(
                self._build_rpc_request("select" if is_query else "execute", sql=compiled_sql, params=compiled_params)
            )
            self._raise_for_error(resp)
            if is_query:
                rows, columns = await self._read_projection(resp, _TUPLE_ROWS)
                return SQLResult(
                    statement=prepared,
                    data=rows,
                    row_format="tuple",
                    rows_affected=len(rows),
                    column_names=columns,
                    operation_type=prepared.operation_type,
                )
            return SQLResult(
                statement=prepared, rows_affected=int(resp.rowcount), operation_type=prepared.operation_type
            )
        if operation.method == "execute_many":
            if not operation.arguments:
                msg = "execute_many stack operation requires parameter sets"
                raise ValueError(msg)
            parameter_sets = operation.arguments[0]
            filters = operation.arguments[1:]
            return await self.execute_many(operation.statement, parameter_sets, *filters, **kwargs)
        if operation.method == "execute_script":
            return await self.execute_script(operation.statement, *operation.arguments, **kwargs)
        if operation.method == "execute_arrow":
            return await self.select_to_arrow(operation.statement, *operation.arguments, **kwargs)
        msg = f"Unsupported stack operation method: {operation.method}"
        raise ValueError(msg)

    async def _send_rpc(self, request: BrokerRPCRequest, *, record_last: bool = True) -> BrokerRPCResponse:
        """Dispatch a BrokerRPCRequest asynchronously over the configured provider or raw transport."""
        if self._transport_mode == "raw":
            res = self._transport_fn(encode_msgpack_bytes(request))
            if isinstance(res, Awaitable):
                res = await res
        elif self._transport_mode == "rpc":
            res = self._transport_fn(request)
            if isinstance(res, Awaitable):
                res = await res
        else:
            try:
                res = self._transport_fn(request)
                if isinstance(res, Awaitable):
                    res = await res
                if isinstance(res, (BrokerRPCResponse, bytes, bytearray, memoryview)):
                    self._transport_mode = "rpc"
            except TypeError:
                res = self._transport_fn(encode_msgpack_bytes(request))
                if isinstance(res, Awaitable):
                    res = await res
                if isinstance(res, (BrokerRPCResponse, bytes, bytearray, memoryview)):
                    self._transport_mode = "raw"

        if isinstance(res, (bytes, bytearray, memoryview)):
            try:
                resp = decode_msgpack(res, type=BrokerRPCResponse)
            except (msgspec.DecodeError, msgspec.ValidationError, TypeError, ValueError) as exc:
                msg = f"Malformed broker RPC response frame: {exc}"
                raise DataError(msg) from exc
        elif isinstance(res, BrokerRPCResponse):
            resp = res
        else:
            msg = f"Unexpected RPC transport response type: {type(res).__name__}"
            raise TypeError(msg)
        if self.provider is None:
            _validate_rpc_response(resp)
        if record_last:
            self.last_response = resp
        return resp

    async def _send_tx_rpc_async(self, op: str, *, next_in_tx: bool) -> None:
        resp = await self._send_rpc(self._build_rpc_request(op))
        self._raise_for_error(resp)
        self._in_tx = next_in_tx
        self._transaction_depth = 1 if next_in_tx else 0

    async def _release_arrow_shm(self, shm_name: str) -> None:
        """Send arrow_release RPC asynchronously and unlink the shared-memory Arrow segment."""
        if not shm_name:
            return
        try:
            await self._send_rpc(
                self._build_rpc_request("arrow_release", arrow_shm_name=shm_name),
                record_last=False,
            )
        finally:
            await SyncPool.default().submit_async(_unlink_arrow_shm, shm_name)

    async def _acquire_broker_lease(self) -> Any:
        """Acquire a lease asynchronously via shared lease helpers unless shared with provider."""
        if self.broker is None or (self.provider is not None and self.broker is self.provider.broker):
            return None
        return await acquire_lease_async(self.broker, self.pool_name, self.worker_pid)


class ProxySyncSessionContext:
    """Synchronous session context manager yielding a lease-pinned ProxySyncDriver."""

    __slots__ = ("_driver",)

    def __init__(
        self,
        provider: SQLSpecSyncProvider | Callable[[BrokerRPCRequest], BrokerRPCResponse],
        broker: Any = None,
        *,
        pool_name: str = "default",
        worker_pid: int | None = None,
        statement_config: Any = None,
        dialect: str | None = None,
    ) -> None:
        """Initialize ProxySyncSessionContext wrapping a ProxySyncDriver."""
        self._driver = ProxySyncDriver(
            provider=provider,
            broker=broker,
            pool_name=pool_name,
            worker_pid=worker_pid,
            statement_config=statement_config,
            dialect=dialect,
        )

    @property
    def driver(self) -> ProxySyncDriver:
        """Return the underlying ProxySyncDriver instance."""
        return self._driver

    def __enter__(self) -> ProxySyncDriver:
        """Acquire lease and return the active ProxySyncDriver."""
        return self._driver.__enter__()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Release the lease on context exit."""
        self._driver.__exit__(exc_type, exc_val, exc_tb)

    def __getattr__(self, name: str) -> Any:
        """Forward direct driver method calls to the underlying ProxySyncDriver."""
        return getattr(self._driver, name)


class ProxyAsyncSessionContext:
    """Asynchronous session context manager yielding a lease-pinned ProxyAsyncDriver."""

    __slots__ = ("_driver",)

    def __init__(
        self,
        provider: SQLSpecAsyncProvider | Callable[[BrokerRPCRequest], Any],
        broker: Any = None,
        *,
        pool_name: str = "default",
        worker_pid: int | None = None,
        statement_config: Any = None,
        dialect: str | None = None,
    ) -> None:
        """Initialize ProxyAsyncSessionContext wrapping a ProxyAsyncDriver."""
        self._driver = ProxyAsyncDriver(
            provider=provider,
            broker=broker,
            pool_name=pool_name,
            worker_pid=worker_pid,
            statement_config=statement_config,
            dialect=dialect,
        )

    @property
    def driver(self) -> ProxyAsyncDriver:
        """Return the underlying ProxyAsyncDriver instance."""
        return self._driver

    async def __aenter__(self) -> ProxyAsyncDriver:
        """Acquire lease asynchronously and return the active ProxyAsyncDriver."""
        return await self._driver.__aenter__()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Release the lease on async context exit."""
        await self._driver.__aexit__(exc_type, exc_val, exc_tb)

    def __getattr__(self, name: str) -> Any:
        """Forward direct driver method calls to the underlying ProxyAsyncDriver."""
        return getattr(self._driver, name)


_SQLSPEC_ERROR_MAP: dict[str, type[SQLSpecError]] = {
    "CheckViolationError": CheckViolationError,
    "ConnectionTimeoutError": ConnectionTimeoutError,
    "DataError": DataError,
    "DatabaseConnectionError": DatabaseConnectionError,
    "DeadlockError": DeadlockError,
    "DialectNotSupportedError": DialectNotSupportedError,
    "ForeignKeyViolationError": ForeignKeyViolationError,
    "ImproperConfigurationError": SQLSpecImproperConfigurationError,
    "IntegrityError": IntegrityError,
    "MultipleResultsFoundError": MultipleResultsFoundError,
    "NotFoundError": NotFoundError,
    "NotNullViolationError": NotNullViolationError,
    "OperationCancelledError": OperationCancelledError,
    "OperationalError": OperationalError,
    "PermissionDeniedError": PermissionDeniedError,
    "QueryTimeoutError": QueryTimeoutError,
    "ReadOnlyTransactionError": ReadOnlyTransactionError,
    "ReplicaUnavailableError": ReplicaUnavailableError,
    "RoutingContextError": RoutingContextError,
    "SQLParsingError": SQLParsingError,
    "SerializationConflictError": SerializationConflictError,
    "TransactionError": TransactionError,
    "UniqueViolationError": UniqueViolationError,
}


def _validate_rpc_response(response: BrokerRPCResponse) -> None:
    """Check metadata supplied by external transports before attaching a segment or projecting rows."""
    if response.is_arrow_shm:
        if not _is_arrow_segment_name(response.arrow_shm_name) or response.arrow_byte_len < 0 or response.rowcount < 0:
            msg = "Malformed broker Arrow segment metadata"
            raise DataError(msg)
    elif response.rows:
        mappings = isinstance(response.rows[0], Mapping)
        width = len(response.columns) or len(response.rows[0])
        if any(isinstance(row, Mapping) != mappings or (not mappings and len(row) != width) for row in response.rows):
            msg = "Malformed broker result row shape"
            raise DataError(msg)


def _raise_for_error(response: BrokerRPCResponse) -> None:
    """Raise a broker quarantine or typed SQLSpec exception when response.ok is False."""
    if response.ok:
        return
    if response.error_type == "LeaseQuarantinedError":
        raise LeaseQuarantinedError(response.slot_idx, response.generation, response.error_message)
    if response.error_type == "StackExecutionError":
        msg = response.error_message or "StackExecutionError"
        raise StackExecutionError(0, "", SQLSpecError(msg))
    err_cls = _SQLSPEC_ERROR_MAP.get(response.error_type)
    if err_cls is not None:
        raise err_cls(response.error_message or response.error_type)
    err_type = response.error_type or "BrokerRPCError"
    msg = f"{err_type}: {response.error_message}" if response.error_message else err_type
    raise SQLSpecError(msg)


def _unwrap_typed_value(bound: Any) -> Any:
    """Recursively unwrap `TypedParameter` wrappers for proxy RPC serialization."""
    if isinstance(bound, dict):
        return {key: _unwrap_typed_value(value) for key, value in bound.items()}
    if isinstance(bound, tuple):
        return tuple(_unwrap_typed_value(value) for value in bound)
    if isinstance(bound, list):
        return [_unwrap_typed_value(value) for value in bound]
    if isinstance(bound, TypedParameter):
        return bound.value
    return bound


class _BrokerChunkSyncRowSource:
    """Chunked sync row source streaming pages via stream_open, stream_fetch, and stream_close RPC ops."""

    __slots__ = (
        "_auto_acquired",
        "_chunk_size",
        "_closed",
        "_driver",
        "_has_more",
        "_initial_chunk",
        "_statement",
        "_stream_id",
    )

    def __init__(self, driver: ProxySyncDriver, statement: SQL, chunk_size: int) -> None:
        self._driver = driver
        self._statement = statement
        self._chunk_size = chunk_size
        self._stream_id: str = ""
        self._has_more: bool = False
        self._initial_chunk: list[dict[str, Any]] | None = None
        self._closed: bool = False
        self._auto_acquired: bool = False

    def start(self) -> None:
        """Open a paged RPC stream on the provider and capture the first chunk."""
        if not self._driver._leased:
            self._driver.acquire_lease()
            self._auto_acquired = True
        compiled_sql, compiled_params, _ = self._driver._compile_statement(self._statement)
        resp = self._driver._send_rpc(
            self._driver._build_rpc_request(
                "stream_open", sql=compiled_sql, params=compiled_params, chunk_rows=self._chunk_size
            )
        )
        _raise_for_error(resp)
        self._has_more = bool(resp.has_more)
        self._stream_id = resp.stream_id if self._has_more else ""
        self._initial_chunk = ProxySyncDriver._rows_to_dicts(resp.rows, resp.columns)

    def fetch_chunk(self) -> list[dict[str, Any]]:
        """Yield the buffered initial chunk or fetch the next chunk via stream_fetch."""
        if self._closed:
            return []
        if self._initial_chunk is not None:
            chunk = self._initial_chunk
            self._initial_chunk = None
            return chunk
        if not self._has_more or not self._stream_id:
            return []
        resp = self._driver._send_rpc(
            self._driver._build_rpc_request("stream_fetch", stream_id=self._stream_id, chunk_rows=self._chunk_size)
        )
        _raise_for_error(resp)
        self._has_more = bool(resp.has_more)
        if not self._has_more:
            self._stream_id = ""
        return ProxySyncDriver._rows_to_dicts(resp.rows, resp.columns)

    def close(self, error: bool = False) -> None:
        """Close the active provider stream via stream_close and release any auto-acquired lease."""
        if self._closed:
            return
        self._closed = True
        self._initial_chunk = None
        stream_id = self._stream_id
        self._stream_id = ""
        self._has_more = False
        try:
            if stream_id:
                resp = self._driver._send_rpc(
                    self._driver._build_rpc_request("stream_close", stream_id=stream_id),
                    record_last=False,
                )
                _raise_for_error(resp)
        finally:
            if self._auto_acquired and not self._driver._context_entered and not self._driver._in_tx:
                self._auto_acquired = False
                self._driver.release_lease()


class _BrokerChunkAsyncRowSource:
    """Chunked async row source streaming pages via stream_open, stream_fetch, and stream_close RPC ops."""

    __slots__ = (
        "_auto_acquired",
        "_chunk_size",
        "_closed",
        "_driver",
        "_has_more",
        "_initial_chunk",
        "_statement",
        "_stream_id",
    )

    def __init__(self, driver: ProxyAsyncDriver, statement: SQL, chunk_size: int) -> None:
        self._driver = driver
        self._statement = statement
        self._chunk_size = chunk_size
        self._stream_id: str = ""
        self._has_more: bool = False
        self._initial_chunk: list[dict[str, Any]] | None = None
        self._closed: bool = False
        self._auto_acquired: bool = False

    async def start(self) -> None:
        """Open a paged async RPC stream on the provider and capture the first chunk."""
        if not self._driver._leased:
            await self._driver.acquire_lease()
            self._auto_acquired = True
        compiled_sql, compiled_params, _ = self._driver._compile_statement(self._statement)
        resp = await self._driver._send_rpc(
            self._driver._build_rpc_request(
                "stream_open", sql=compiled_sql, params=compiled_params, chunk_rows=self._chunk_size
            )
        )
        _raise_for_error(resp)
        self._has_more = bool(resp.has_more)
        self._stream_id = resp.stream_id if self._has_more else ""
        self._initial_chunk = ProxySyncDriver._rows_to_dicts(resp.rows, resp.columns)

    async def fetch_chunk(self) -> list[dict[str, Any]]:
        """Yield the buffered initial chunk or fetch the next chunk asynchronously via stream_fetch."""
        if self._closed:
            return []
        if self._initial_chunk is not None:
            chunk = self._initial_chunk
            self._initial_chunk = None
            return chunk
        if not self._has_more or not self._stream_id:
            return []
        resp = await self._driver._send_rpc(
            self._driver._build_rpc_request("stream_fetch", stream_id=self._stream_id, chunk_rows=self._chunk_size)
        )
        _raise_for_error(resp)
        self._has_more = bool(resp.has_more)
        if not self._has_more:
            self._stream_id = ""
        return ProxySyncDriver._rows_to_dicts(resp.rows, resp.columns)

    async def close(self, error: bool = False) -> None:
        """Close the active async provider stream via stream_close and release any auto-acquired lease."""
        if self._closed:
            return
        self._closed = True
        self._initial_chunk = None
        stream_id = self._stream_id
        self._stream_id = ""
        self._has_more = False
        try:
            if stream_id:
                resp = await self._driver._send_rpc(
                    self._driver._build_rpc_request("stream_close", stream_id=stream_id),
                    record_last=False,
                )
                _raise_for_error(resp)
        finally:
            if self._auto_acquired and not self._driver._context_entered and not self._driver._in_tx:
                self._auto_acquired = False
                await self._driver.release_lease()
