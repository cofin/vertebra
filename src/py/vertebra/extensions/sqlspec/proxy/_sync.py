"""Synchronous SQLSpec broker driver and session context."""

from collections.abc import Callable, Generator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from sqlspec.core import SQL, ArrowResult, SQLResult, StackResult
from sqlspec.core.stack import StatementStack
from sqlspec.core.statement import StatementConfig
from sqlspec.driver import BaseSyncExceptionHandler, SyncDriverAdapterBase, SyncRowStream

from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse
from vertebra.extensions.sqlspec.driver.base import BaseSyncDriver
from vertebra.extensions.sqlspec.driver.projection import (
    JsonMode,
    SyncProjection,
    WireFormat,
    hydrate_result,
    projection_config,
    response_status,
    validate_projection,
    wire_response,
)
from vertebra.extensions.sqlspec.leases import acquire_lease, extract_lease_coords, quarantine_lease, release_lease
from vertebra.extensions.sqlspec.provider import (
    BrokerRPCRequest,
    BrokerRPCResponse,
    SQLSpecSyncProvider,
    _unlink_arrow_shm,
)
from vertebra.extensions.sqlspec.proxy._common import (
    _RAW_ROWS,
    _TUPLE_ROWS,
    _BaseProxyDriverMixin,
    _BaseProxySessionContext,
    _Projection,
    _unwrap_typed_value,
)
from vertebra.extensions.sqlspec.proxy.streaming import _BrokerChunkSyncRowSource
from vertebra.utils.serializers import encode_msgpack_bytes

if TYPE_CHECKING:
    from types import TracebackType

    from sqlspec.builder import QueryBuilder
    from sqlspec.core import Statement, StatementFilter
    from sqlspec.driver import ExecutionResult
    from sqlspec.typing import ArrowReturnFormat, StatementParameters

__all__ = ("ProxySyncDriver", "ProxySyncSessionContext")


class ProxySyncDriver(_BaseProxyDriverMixin, SyncProjection):
    """Synchronous SQLSpec proxy driver executing queries through SQLSpecSyncProvider and SHM leases.

    Struct projections trust the database column types. They call the struct constructor
    directly, so field annotations perform no validation or coercion. Use ``__post_init__``
    for application invariants.
    """

    __slots__ = (
        "_bound_connection",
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
        resolved_stmt_cfg, resolved_feats, resolved_broker, upstream_cfg = self._prepare_proxy_init(
            provider,
            broker,
            provider_cls=SQLSpecSyncProvider,
            driver_name="ProxySyncDriver",
            pool_name=pool_name,
            statement_config=statement_config,
            driver_features=driver_features,
        )
        super().__init__(connection=self, statement_config=resolved_stmt_cfg, driver_features=resolved_feats)
        self._finalize_proxy_init(
            resolved_stmt_cfg=resolved_stmt_cfg,
            resolved_broker=resolved_broker,
            upstream_cfg=upstream_cfg,
            dialect=dialect,
            pool_name=pool_name,
            worker_pid=worker_pid,
            slot_idx=slot_idx,
            generation=generation,
            owner_cls=ProxySyncDriver,
            cached_stmt_runner=BaseSyncDriver._run_cached_statement,
            raw_select_runner=BaseSyncDriver._run_raw_select,
        )

    def acquire_lease(self) -> tuple[int, int]:
        """Acquire a connection lease and pin an upstream session in SQLSpecSyncProvider."""
        self._check_open()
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
        return self._apply_acquired_lease(resp)

    def release_lease(self) -> None:
        """Release the active connection lease and unpin the upstream session."""
        if not self._leased:
            return
        was_in_tx, lease = self._begin_release_state()
        try:
            rel_resp = self._send_rpc(
                self._build_rpc_request("release", in_tx=was_in_tx),
                record_last=False,
            )
            self._raise_for_error(rel_resp)
        except BaseException as exc:
            self._quarantine_broker_lease(lease)
            wrapped = self._wrap_release_error(exc)
            if wrapped is not None:
                raise wrapped from exc
            raise
        self._release_broker_lease(lease)

    def close(self) -> None:
        """Close open streams, release the held proxy lease, and mark the driver closed."""
        self._context_entered = False
        try:
            self._close_open_streams(error=False)
        finally:
            try:
                self.release_lease()
            finally:
                self._mark_closed()

    def begin(self) -> None:
        """Begin a transaction pinned to the current connection lease."""
        self._check_open()
        self.acquire_lease()
        resp = self._send_rpc(self._build_rpc_request("begin"))
        self._raise_for_error(resp)
        self._in_tx = True
        if self._transaction_depth == 0:
            self._transaction_depth = 1

    def commit(self) -> None:
        """Commit the active pinned transaction."""
        try:
            self._send_tx_rpc("commit", next_in_tx=False)
        finally:
            if not self._context_entered:
                self.release_lease()

    def rollback(self) -> None:
        """Roll back the active pinned transaction."""
        if not self._leased and not self._in_tx:
            self._transaction_depth = 0
            return
        try:
            self._send_tx_rpc("rollback", next_in_tx=False)
        finally:
            if not self._context_entered:
                self.release_lease()

    def dispatch_execute(self, cursor: Any, statement: SQL) -> "ExecutionResult":
        """Execute a single SQL statement on the proxy driver."""
        self._check_open()
        with self._operation_lease():
            request, returns_rows, mode = self._prepare_dispatch_execute(statement)
            resp = self._send_rpc(request)
            self._raise_for_error(resp)
            if returns_rows or resp.rows or resp.columns or resp.is_arrow_shm:
                rows, columns = self._read_projection(resp, _RAW_ROWS if mode == "raw" else _TUPLE_ROWS)
                return self._build_select_execution_result(cursor, rows, columns)
            return self.create_execution_result(cursor, rowcount_override=int(resp.rowcount))

    def dispatch_execute_many(self, cursor: Any, statement: SQL) -> "ExecutionResult":
        """Execute a SQL statement with multiple parameter sets on the proxy driver."""
        self._check_open()
        with self._operation_lease():
            request = self._prepare_execute_many_request(statement)
            resp = self._send_rpc(request)
            self._raise_for_error(resp)
            return self.create_execution_result(cursor, rowcount_override=int(resp.rowcount), is_many_result=True)

    def dispatch_execute_script(self, cursor: Any, statement: SQL) -> "ExecutionResult":
        """Execute a multi-statement SQL script on a single leased proxy session."""
        self._check_open()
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

    def execute_stack(
        self,
        stack: StatementStack,
        *,
        continue_on_error: bool = False,
    ) -> tuple[StackResult, ...]:
        """Execute a StatementStack sequentially over the active proxy session lease."""
        self._check_open()
        self._validate_stack(stack)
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
                        stack_error = self._make_stack_error(index, operation, exc, continue_on_error=continue_on_error)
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
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: StatementConfig | None = None,
        return_format: "ArrowReturnFormat" = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any = None,
        **kwargs: Any,
    ) -> ArrowResult:
        """Execute a SELECT statement and return a zero-copy ArrowResult from SharedArrowBuffer."""
        self._check_select_to_arrow_preconditions(native_only=native_only)
        with self._operation_lease():
            request, prepared, compiled_sql, effective_cfg = self._prepare_select_to_arrow(
                statement, parameters, statement_config, kwargs
            )
            resp = self._send_rpc(request)
            self._validate_arrow_response(resp, native_only=native_only)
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
            elif resp.arrow_ipc is not None:
                table = self._read_arrow_ipc_table(resp.arrow_ipc, resp.rowcount, resp.columns)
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

    def __enter__(self) -> "ProxySyncDriver":
        """Enter context manager and acquire a pinned broker lease."""
        self.acquire_lease()
        self._context_entered = True
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        """Exit context manager, closing open streams and releasing the lease."""
        self._context_entered = False
        try:
            self._close_open_streams(error=exc_type is not None)
        finally:
            self.release_lease()

    def _cache_hit_owner(self) -> type[SyncDriverAdapterBase]:
        """Return the driver class whose ``execute`` identity guards raw-select fast paths."""
        return ProxySyncDriver

    def _mark_closed(self) -> None:
        """Invalidate bound proxy state and replace ``connection`` with ``_CLOSED_CONNECTION``."""
        self._bound_connection = None
        self._raw_select_executor = None
        super()._mark_closed()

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

    def _read_projection(self, resp: BrokerRPCResponse, projection: _Projection) -> Any:
        if not resp.is_arrow_shm:
            return projection.inline(resp)
        try:
            return projection.arrow(resp)
        finally:
            self._release_arrow_shm(resp.arrow_shm_name)

    def _rpc_cached_fetch_rows(self, sql: str, params: Any = ()) -> tuple[list[tuple[Any, ...]], list[str]]:
        self._check_open()
        with self._operation_lease():
            binds = self._coerce_rpc_params(_unwrap_typed_value(params))
            resp = self._send_rpc(self._build_rpc_request("execute", sql=sql, params=binds))
            self._raise_for_error(resp)
            rows, columns = self._read_projection(resp, _TUPLE_ROWS)
            return rows, columns

    def _rpc_cached_run_dml(self, sql: str, params: Any = ()) -> tuple[int, None]:
        self._check_open()
        with self._operation_lease():
            binds = self._coerce_rpc_params(_unwrap_typed_value(params))
            resp = self._send_rpc(self._build_rpc_request("execute", sql=sql, params=binds))
            self._raise_for_error(resp)
            return resp.rowcount, None

    def _execute_projection(
        self,
        statement: "Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        statement_config: StatementConfig | None,
        kwargs: dict[str, Any],
        return_format: WireFormat | None,
        json_decode_mode: JsonMode,
    ) -> SQLResult | RawJsonResponse | RawMsgPackResponse:
        status = response_status(kwargs) if return_format is not None else 200
        if return_format is None or not self._can_project(ProxySyncDriver):
            self._check_open()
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
        if mode != "decode" or not self._can_project(ProxySyncDriver):
            result = self.execute(statement, *parameters, statement_config=config, json_decode_mode=mode, **kwargs)
            return hydrate_result(result, schema_type, one=one, optional=optional)
        return self._project_statement(
            statement, parameters, config, kwargs, _Projection(schema_type=schema_type, one=one, optional=optional)
        )

    def _project_statement(
        self,
        statement: "Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        config: StatementConfig | None,
        kwargs: dict[str, Any],
        projection: _Projection,
    ) -> Any:
        self._check_open()
        with self._operation_lease():
            request = self._prepare_project_request(statement, parameters, config, kwargs, projection)
            resp = self._send_rpc(request)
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
            if is_query or resp.rows or resp.columns or resp.is_arrow_shm:
                rows, columns = self._read_projection(resp, _TUPLE_ROWS)
                exec_result = self._build_select_execution_result(self, rows, columns)
            else:
                exec_result = self.create_execution_result(self, rowcount_override=int(resp.rowcount))
            return self.build_statement_result(prepared, exec_result)
        if operation.method == "execute_many":
            if not operation.arguments:
                msg = "execute_many stack operation requires parameter sets"
                raise ValueError(msg)
            return self.execute_many(operation.statement, operation.arguments[0], *operation.arguments[1:], **kwargs)
        if operation.method == "execute_script":
            return self.execute_script(operation.statement, *operation.arguments, **kwargs)
        if operation.method == "execute_arrow":
            return self.select_to_arrow(operation.statement, *operation.arguments, **kwargs)
        msg = f"Unsupported stack operation method: {operation.method}"
        raise ValueError(msg)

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
        return self._decode_rpc_frame(res, record_last=record_last)

    def _send_tx_rpc(self, op: str, *, next_in_tx: bool) -> None:
        resp = self._send_rpc(self._build_rpc_request(op))
        self._raise_for_error(resp)
        self._apply_tx_state(next_in_tx=next_in_tx)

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
        if not self._should_use_broker_lease():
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


class ProxySyncSessionContext(_BaseProxySessionContext[ProxySyncDriver]):
    """Synchronous session context manager yielding a lease-pinned ProxySyncDriver."""

    __slots__ = ()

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
        super().__init__(
            ProxySyncDriver(
                provider=provider,
                broker=broker,
                pool_name=pool_name,
                worker_pid=worker_pid,
                statement_config=statement_config,
                dialect=dialect,
            )
        )

    def __enter__(self) -> ProxySyncDriver:
        """Acquire lease and return the active ProxySyncDriver."""
        return self._driver.__enter__()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        """Release the lease on context exit."""
        self._driver.__exit__(exc_type, exc_val, exc_tb)
