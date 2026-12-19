"""Asynchronous SQLSpec broker driver and session context."""

import os
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import msgspec
from sqlspec.core import SQL, ArrowResult, SQLResult, StackResult
from sqlspec.core.stack import StatementStack
from sqlspec.core.statement import StatementConfig
from sqlspec.driver import AsyncDriverAdapterBase, AsyncRowStream, BaseAsyncExceptionHandler
from sqlspec.exceptions import DataError, StackExecutionError
from sqlspec.exceptions import ImproperConfigurationError as SQLSpecImproperConfigurationError

from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse
from vertebra.extensions.broker.errors import LeaseQuarantinedError
from vertebra.extensions.sqlspec.driver.base import BaseAsyncDriver
from vertebra.extensions.sqlspec.driver.projection import (
    AsyncProjection,
    JsonMode,
    WireFormat,
    hydrate_result,
    projection_config,
    response_status,
    validate_projection,
    wire_response,
)
from vertebra.extensions.sqlspec.leases import (
    acquire_lease_async,
    extract_lease_coords,
    quarantine_lease_async,
    release_lease_async,
)
from vertebra.extensions.sqlspec.provider import (
    BrokerRPCRequest,
    BrokerRPCResponse,
    SQLSpecAsyncProvider,
    _unlink_arrow_shm,
)
from vertebra.extensions.sqlspec.proxy._common import (
    _RAW_ROWS,
    _TUPLE_ROWS,
    _BaseProxyDriverMixin,
    _Projection,
    _unwrap_typed_value,
    _validate_rpc_response,
)
from vertebra.extensions.sqlspec.proxy.streaming import _BrokerChunkAsyncRowSource
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import SyncPool
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes

if TYPE_CHECKING:
    from types import TracebackType

    from sqlspec.builder import QueryBuilder
    from sqlspec.core import Statement, StatementFilter
    from sqlspec.driver import ExecutionResult
    from sqlspec.typing import ArrowReturnFormat, StatementParameters

__all__ = ("ProxyAsyncDriver", "ProxyAsyncSessionContext")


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

    async def dispatch_execute(self, cursor: Any, statement: SQL) -> "ExecutionResult":
        """Execute a single SQL statement asynchronously on the proxy driver."""
        async with self._operation_lease():
            compiled_sql, compiled_params, prepared = self._compile_statement(statement)
            options = statement.statement_config.execution_args
            mode = options.get("vertebra_json") if options else None
            returns_rows = prepared.returns_rows()
            resp = await self._send_rpc(
                self._build_rpc_request(
                    "select" if returns_rows else "execute",
                    sql=compiled_sql,
                    params=compiled_params,
                    json_projection=mode if returns_rows else None,
                )
            )
            self._raise_for_error(resp)
            if returns_rows or resp.rows or resp.columns or resp.is_arrow_shm:
                rows, columns = await self._read_projection(resp, _RAW_ROWS if mode == "raw" else _TUPLE_ROWS)
                return self.create_execution_result(
                    cursor,
                    selected_data=rows,
                    row_format="tuple",
                    column_names=columns,
                    data_row_count=len(rows),
                    is_select_result=True,
                )
            return self.create_execution_result(cursor, rowcount_override=int(resp.rowcount))

    async def dispatch_execute_many(self, cursor: Any, statement: SQL) -> "ExecutionResult":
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
                dict(item)
                if isinstance(item, Mapping)
                else list(item)
                if isinstance(item, Sequence) and not isinstance(item, str | bytes | bytearray)
                else [item]
                for item in (unwrapped_sets or ())
            ]
            resp = await self._send_rpc(
                self._build_rpc_request("execute_many", sql=compiled_sql, many_params=normalized_many)
            )
            self._raise_for_error(resp)
            return self.create_execution_result(cursor, rowcount_override=int(resp.rowcount), is_many_result=True)

    async def dispatch_execute_script(self, cursor: Any, statement: SQL) -> "ExecutionResult":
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
        rows = self._rows_to_dicts(fetched, columns)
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
                        self._read_arrow_shm_table,
                        resp.arrow_shm_name,
                        resp.arrow_byte_len,
                        resp.rowcount,
                        resp.columns,
                    )
                finally:
                    await self._release_arrow_shm(resp.arrow_shm_name)
            else:
                dict_rows = self._rows_to_dicts(resp.rows, resp.columns)
                table = await SyncPool.default().submit_async(
                    self._coerce_inline_arrow_table, dict_rows, columns=resp.columns
                )
            return self._wrap_arrow_result(
                prepared,
                compiled_sql,
                table,
                statement_config=effective_cfg,
                return_format=return_format,
                batch_size=batch_size,
                arrow_schema=arrow_schema,
            )

    async def __aenter__(self) -> "ProxyAsyncDriver":
        """Enter async context manager and acquire a pinned broker lease."""
        self._context_entered = True
        await self.acquire_lease()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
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
        """Delegate statement compilation to compile_with_broker."""
        return self.compile_with_broker(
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
            binds = self._coerce_rpc_params(_unwrap_typed_value(params))
            resp = await self._send_rpc(self._build_rpc_request("execute", sql=sql, params=binds))
            self._raise_for_error(resp)
            rows, columns = await self._read_projection(resp, _TUPLE_ROWS)
            return rows, tuple(columns)

    async def _rpc_cached_run_dml(self, sql: str, params: Any = ()) -> tuple[int, None]:
        async with self._operation_lease():
            binds = self._coerce_rpc_params(_unwrap_typed_value(params))
            resp = await self._send_rpc(self._build_rpc_request("execute", sql=sql, params=binds))
            self._raise_for_error(resp)
            return resp.rowcount, None

    async def _execute_projection(
        self,
        statement: "Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        statement_config: StatementConfig | None,
        kwargs: dict[str, Any],
        return_format: WireFormat | None,
        json_decode_mode: JsonMode,
    ) -> SQLResult | RawJsonResponse | RawMsgPackResponse:
        status = response_status(kwargs) if return_format is not None else 200
        if return_format is None or not self._can_project(ProxyAsyncDriver):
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
        if mode != "decode" or not self._can_project(ProxyAsyncDriver):
            result = await self.execute(
                statement, *parameters, statement_config=config, json_decode_mode=mode, **kwargs
            )
            return hydrate_result(result, schema_type, one=one, optional=optional)
        return await self._project_statement(
            statement, parameters, config, kwargs, _Projection(schema_type=schema_type, one=one, optional=optional)
        )

    async def _project_statement(
        self,
        statement: "Statement | QueryBuilder",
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
            if is_query or resp.rows or resp.columns or resp.is_arrow_shm:
                rows, columns = await self._read_projection(resp, _TUPLE_ROWS)
                exec_result = self.create_execution_result(
                    self,
                    selected_data=rows,
                    row_format="tuple",
                    column_names=columns,
                    data_row_count=len(rows),
                    is_select_result=True,
                )
                return self.build_statement_result(prepared, exec_result)
            exec_result = self.create_execution_result(self, rowcount_override=int(resp.rowcount))
            return self.build_statement_result(prepared, exec_result)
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
        exc_tb: "TracebackType | None",
    ) -> None:
        """Release the lease on async context exit."""
        await self._driver.__aexit__(exc_type, exc_val, exc_tb)

    def __getattr__(self, name: str) -> Any:
        """Forward direct driver method calls to the underlying ProxyAsyncDriver."""
        return getattr(self._driver, name)
