"""SQLSpec broker framing, projection and error mapping."""

import inspect
import os
import types
from collections.abc import Buffer, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Annotated, Any, Literal, Union, cast, get_args, get_origin

import msgspec
import sqlspec.exceptions as sqlspec_exceptions
from sqlspec.core import SQL, ArrowResult, SQLResult, TypedParameter
from sqlspec.core.stack import StatementStack
from sqlspec.core.statement import StatementConfig
from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.driver._stream import _CLOSED_CONNECTION_MESSAGE
from sqlspec.exceptions import (
    DataError,
    MultipleResultsFoundError,
    SQLSpecError,
    StackExecutionError,
)
from sqlspec.exceptions import ImproperConfigurationError as SQLSpecImproperConfigurationError

from vertebra._vertebra import ArrowCursor as NativeArrowCursor
from vertebra._vertebra import hydrate_one_vectorcall, hydrate_rows_vectorcall
from vertebra.db.arrow import ArrowCursor
from vertebra.extensions.broker.errors import LeaseQuarantinedError
from vertebra.extensions.sqlspec.driver.projection import (
    WireFormat,
    lookup_projection_cache_hit,
    raw_result,
    single_row,
    wire_response,
)
from vertebra.extensions.sqlspec.provider import BrokerRPCRequest, BrokerRPCResponse, _coerce_pyarrow_table
from vertebra.extensions.sqlspec.provider.arrow import _is_arrow_segment_name
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, decode_msgpack

if TYPE_CHECKING:
    from sqlspec.driver import ExecutionResult
    from sqlspec.typing import ArrowReturnFormat

__all__ = (
    "_RAW_ROWS",
    "_TUPLE_ROWS",
    "_BaseProxyDriverMixin",
    "_BaseProxySessionContext",
    "_Projection",
    "_detect_transport_mode",
    "_raise_for_error",
    "_unwrap_typed_value",
    "_validate_rpc_response",
)


_RAW_BUFFER_TYPES: tuple[type[Any], ...] = (bytes, bytearray, memoryview, Buffer)
_RAW_BUFFER_NAMES: frozenset[str] = frozenset(
    {
        "bytes",
        "bytearray",
        "memoryview",
        "Buffer",
        "builtins.bytes",
        "builtins.bytearray",
        "builtins.memoryview",
        "collections.abc.Buffer",
        "typing_extensions.Buffer",
    }
)


def _strip_annotated_str(raw: str) -> str:
    text = raw.strip().strip("'\"")
    for prefix in ("Annotated[", "typing.Annotated[", "typing_extensions.Annotated["):
        if text.startswith(prefix) and text.endswith("]"):
            inner = text[len(prefix) : -1]
            return inner.split(",", 1)[0].strip().strip("'\"")
    return text


def _is_raw_buffer_annotation(ann: Any) -> bool:
    if isinstance(ann, str):
        parts = [_strip_annotated_str(part) for part in ann.split("|") if part.strip()]
        return bool(parts) and all(part in _RAW_BUFFER_NAMES for part in parts)
    origin = get_origin(ann)
    while origin is Annotated:
        args = get_args(ann)
        if not args:
            return False
        ann = args[0]
        origin = get_origin(ann)
    if origin in (Union, types.UnionType):
        args = get_args(ann)
        return bool(args) and all(_is_raw_buffer_annotation(arg) for arg in args)
    return ann in _RAW_BUFFER_TYPES


def _detect_transport_mode(transport: Callable[[Any], Any]) -> Literal["rpc", "raw"]:
    """Infer whether a callable transport expects raw msgpack bytes or a `BrokerRPCRequest`."""
    is_builtin = isinstance(transport, (types.BuiltinFunctionType, types.BuiltinMethodType))
    try:
        params = list(inspect.signature(transport).parameters.values())
    except (TypeError, ValueError):
        return "raw" if is_builtin else "rpc"
    if not params:
        return "rpc"
    ann = params[0].annotation
    if ann is inspect.Parameter.empty:
        return "raw" if is_builtin else "rpc"
    return "raw" if _is_raw_buffer_annotation(ann) else "rpc"


class _Projection(msgspec.Struct, frozen=True, kw_only=True):
    """Materialize one RPC response while its lease still owns the Arrow segment."""

    schema_type: type[Any] | None = None
    one: bool = False
    optional: bool = False
    format: WireFormat | None = None
    status: int = 200
    raw: bool = False
    row_format: Literal["tuple", "dict"] = "tuple"

    def inline(self, resp: BrokerRPCResponse) -> Any:
        """Use positional rows directly, including when column names repeat."""
        columns = list(resp.columns)
        rows: list[Any] = resp.rows
        if rows and isinstance(rows[0], Mapping):
            columns = columns or [str(col) for col in rows[0]]
            mappings = cast("list[Mapping[str, Any]]", rows)
            rows = [[row.get(c) for c in columns] for row in mappings]
        elif rows and not columns:
            columns = [f"c{index}" for index in range(len(rows[0]))]
        if self.schema_type is None:
            return self._materialize(rows, columns, resp.json_positions)
        if self.one:
            row = single_row(rows, optional=self.optional)
            return None if row is None else hydrate_one_vectorcall(self.schema_type, row, columns)
        return hydrate_rows_vectorcall(self.schema_type, rows, columns)

    def arrow(self, resp: BrokerRPCResponse) -> Any:
        """Read an Arrow result on the worker before releasing the provider's reference."""
        with _BaseProxyDriverMixin._read_arrow_shm_cursor(
            resp.arrow_shm_name, resp.arrow_byte_len, resp.rowcount, resp.columns
        ) as cursor:
            if self.format == "json_bytes" and not resp.json_positions:
                return cursor.to_json_buffer(status=self.status)
            if self.format == "msgpack_bytes" and not resp.json_positions:
                return cursor.to_msgpack_buffer(status=self.status)
            if self.schema_type is None:
                table = ArrowCursor._columnar_source(cursor)
                if table is not None:
                    col_names = list(table.column_names) or list(resp.columns)
                    columns = (column.to_pylist() for column in table.columns)
                    rows = list(zip(*columns, strict=True))
                    if not resp.json_positions and not self.raw and self.row_format == "tuple":
                        return rows, col_names
                    return self._materialize(rows, col_names, resp.json_positions)
                rows, names = ArrowCursor._table_to_rows_and_cols(cursor, resp.columns or None)
                col_names = list(names) or list(resp.columns)
                return self._materialize(rows, col_names, resp.json_positions)
            if self.one and cursor.row_count > 1:
                msg = f"Expected at most one row, got {cursor.row_count}"
                raise MultipleResultsFoundError(msg)
            structs = cursor.to_structs(self.schema_type)
            return single_row(structs, optional=self.optional) if self.one else structs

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
            return wire_response(_BaseProxyDriverMixin._rows_to_dicts(rows, columns), self.format, self.status)
        if self.row_format == "dict":
            dict_rows = _BaseProxyDriverMixin._rows_to_dicts(rows, columns)
            if self.raw and positions is None and dict_rows:
                result = SQLResult(data=dict_rows, column_names=columns, row_format="dict")
                return raw_result(result).raw_data
            return dict_rows, columns
        if not rows or (not positions and all(type(row) is tuple for row in rows)):
            tuples = rows
        else:
            tuples = [row if type(row) is tuple else tuple(row) for row in rows]
        if self.raw and positions is None and tuples:
            result = SQLResult(data=tuples, column_names=columns, row_format="tuple")
            return raw_result(result).raw_data
        return tuples, columns


_TUPLE_ROWS = _Projection()
_RAW_ROWS = _Projection(raw=True)


class _BaseProxyDriverMixin:
    """Shared broker RPC framing, cache lookup, and response helpers for sync and async proxy drivers."""

    __slots__ = ()

    provider: Any
    broker: Any
    dialect: Any
    pool_name: str
    worker_pid: int
    slot_idx: int
    generation: int
    last_response: BrokerRPCResponse | None
    _bound_connection: Any
    _broker_lease: Any
    _context_entered: bool
    _in_tx: bool
    _leased: bool
    _request_seq: int
    _transaction_depth: int
    _transport_fn: Callable[[Any], Any]
    _transport_mode: str | None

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
        rpc_params = _BaseProxyDriverMixin._coerce_rpc_params(unwrapped_params)
        return compiled_sql, rpc_params, prepared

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
        driver = cast("Any", self)
        raw: Any
        if isinstance(cursor, BrokerRPCResponse):
            raw = cursor.rowcount
        elif driver.last_response is not None:
            raw = driver.last_response.rowcount
        else:
            return 0
        if isinstance(raw, bool) or not isinstance(raw, int):
            return 0
        return max(0, raw)

    def resolve_last_inserted_id(self, cursor: Any) -> int | str | None:
        """Return `None` so cached `INSERT` paths stay aligned with broker `dispatch_execute`."""
        return None

    def _prepare_proxy_init(
        self,
        provider: Any,
        broker: Any,
        *,
        provider_cls: type[Any],
        driver_name: str,
        pool_name: str,
        statement_config: Any,
        driver_features: dict[str, Any] | None,
        transport_mode: Literal["rpc", "raw"] | None = None,
    ) -> tuple[StatementConfig, dict[str, Any], Any, Any]:
        """Resolve transport, broker, statement config, and driver features before super().__init__."""
        driver = cast("Any", self)
        if isinstance(provider, provider_cls):
            driver.provider = provider
            driver._transport_fn = provider.handle_request
            driver._transport_mode = "rpc"
            resolved_broker = broker if broker is not None else provider.broker
            upstream_cfg = provider.resolve_upstream_optional(pool_name)
        elif callable(provider):
            driver.provider = None
            driver._transport_fn = provider
            driver._transport_mode = transport_mode if transport_mode is not None else _detect_transport_mode(provider)
            resolved_broker = broker
            upstream_cfg = None
        else:
            raise ImproperConfigurationError(
                f"{driver_name} requires a {provider_cls.__name__} or callable RPC transport"
            )
        resolved_stmt_cfg = statement_config or getattr(upstream_cfg, "statement_config", None) or StatementConfig()
        resolved_feats = (
            driver_features if driver_features is not None else dict(getattr(upstream_cfg, "driver_features", {}) or {})
        )
        return resolved_stmt_cfg, resolved_feats, resolved_broker, upstream_cfg

    def _finalize_proxy_init(
        self,
        *,
        resolved_stmt_cfg: StatementConfig,
        resolved_broker: Any,
        upstream_cfg: Any,
        dialect: str | None,
        pool_name: str,
        worker_pid: int | None,
        slot_idx: int,
        generation: int,
        owner_cls: type[Any],
        cached_stmt_runner: Callable[..., Any],
        raw_select_runner: Callable[..., Any],
    ) -> None:
        """Populate proxy state slots and register guarded _stmt_cache and raw-select executors."""
        driver = cast("Any", self)
        resolved_dialect = (
            dialect
            or getattr(upstream_cfg, "dialect", None)
            or getattr(resolved_stmt_cfg, "dialect", None)
            or "sqlspec"
        )
        driver.dialect = str(resolved_dialect)
        driver.broker = resolved_broker
        driver.pool_name = pool_name
        driver.worker_pid = worker_pid if worker_pid is not None else os.getpid()
        driver.slot_idx = slot_idx
        driver.generation = generation
        driver.last_response = None
        driver._broker_lease = None
        driver._leased = generation > 0
        driver._context_entered = False
        driver._in_tx = False
        driver._transaction_depth = 0
        driver._request_seq = 0
        driver._bound_connection = self
        cls: Any = type(self)
        if (
            cls.build_statement_result is owner_cls.build_statement_result
            and cls.dispatch_execute is owner_cls.dispatch_execute
        ):
            registered = driver.set_cached_statement_executor(
                cached_stmt_runner,
                state=(
                    driver._rpc_cached_fetch_rows,
                    driver._rpc_cached_run_dml,
                    self._map_proxy_exception,
                    False,
                    None,
                    self,
                ),
                owner=owner_cls,
            )
            if registered:
                driver._raw_select_executor = raw_select_runner

    def _check_open(self) -> None:
        """Raise ImproperConfigurationError when the proxy driver has been closed."""
        if cast("Any", self).connection is _CLOSED_CONNECTION:
            raise SQLSpecImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)

    def _connection_in_transaction(self) -> bool:
        """Return True when the pinned proxy lease holds an active transaction."""
        return bool(cast("Any", self)._in_tx)

    def _next_request_id(self) -> int:
        """Increment and return the next monotonically increasing request ID."""
        driver = cast("Any", self)
        driver._request_seq += 1
        return int(driver._request_seq)

    def _should_use_broker_lease(self) -> bool:
        """Return True when this proxy manages its own broker lease separately from its provider."""
        driver = cast("Any", self)
        return driver.broker is not None and not (
            driver.provider is not None and driver.broker is driver.provider.broker
        )

    def _apply_acquired_lease(self, resp: BrokerRPCResponse) -> tuple[int, int]:
        """Record acquired lease coordinates and transaction state from an acquire RPC response."""
        driver = cast("Any", self)
        driver.slot_idx = resp.slot_idx
        driver.generation = resp.generation
        driver._leased = True
        driver._in_tx = resp.in_tx
        return resp.slot_idx, resp.generation

    def _begin_release_state(self) -> tuple[bool, Any]:
        """Snapshot and reset local lease and transaction flags before sending a release RPC."""
        driver = cast("Any", self)
        was_in_tx = bool(driver._in_tx)
        driver._in_tx = False
        driver._transaction_depth = 0
        driver._leased = False
        lease = driver._broker_lease
        driver._broker_lease = None
        return was_in_tx, lease

    def _wrap_release_error(self, exc: BaseException) -> LeaseQuarantinedError | None:
        """Build a LeaseQuarantinedError when an Exception interrupted broker lease release."""
        driver = cast("Any", self)
        if isinstance(exc, Exception) and not isinstance(exc, LeaseQuarantinedError):
            return LeaseQuarantinedError(driver.slot_idx, driver.generation, str(exc))
        return None

    def _apply_tx_state(self, *, next_in_tx: bool) -> None:
        """Update local transaction flag and depth after a transaction RPC completes."""
        driver = cast("Any", self)
        driver._in_tx = next_in_tx
        driver._transaction_depth = 1 if next_in_tx else 0

    def _compile_statement(
        self,
        statement: Any,
        parameters: tuple[Any, ...] = (),
        *,
        statement_config: StatementConfig | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> tuple[str, list[Any] | dict[str, Any], SQL]:
        """Compile statement, parameters, filters, and kwargs using SQLSpec."""
        driver = cast("Any", self)
        return self.compile_with_broker(
            driver,
            driver.broker,
            str(driver.dialect),
            statement,
            parameters,
            statement_config=statement_config,
            kwargs=kwargs,
        )

    def _prepare_dispatch_execute(self, statement: SQL) -> tuple[BrokerRPCRequest, bool, str | None]:
        """Compile a single statement into an RPC request plus row-return and JSON mode flags."""
        compiled_sql, compiled_params, prepared = self._compile_statement(statement)
        options = statement.statement_config.execution_args
        mode = options.get("vertebra_json") if options else None
        returns_rows = prepared.returns_rows()
        request = self._build_rpc_request(
            "select" if returns_rows else "execute",
            sql=compiled_sql,
            params=compiled_params,
            json_projection=mode if returns_rows else None,
        )
        return request, returns_rows, mode

    def _prepare_execute_many_request(self, statement: SQL) -> BrokerRPCRequest:
        """Compile a multi-parameter statement into an execute_many BrokerRPCRequest."""
        driver = cast("Any", self)
        compiled_sql, parameter_sets = statement.compile()
        bound_sets = driver.prepare_driver_parameters(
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
        return self._build_rpc_request("execute_many", sql=compiled_sql, many_params=normalized_many)

    def _resolve_cached_or_compiled(
        self,
        statement: Any,
        parameters: tuple[Any, ...],
        config: StatementConfig | None,
        kwargs: dict[str, Any],
        *,
        require_returns_rows: bool,
        bind_statement: bool = False,
    ) -> tuple[str, list[Any] | dict[str, Any], Any, bool]:
        """Resolve SQL, RPC parameters, prepared object, and returns_rows via guarded _stmt_cache."""
        driver = cast("Any", self)
        effective_cfg = config or driver.statement_config
        hit = lookup_projection_cache_hit(
            driver, statement, parameters, config, kwargs, require_returns_rows=require_returns_rows
        )
        if hit is not None:
            sql, seq_params, cached = hit
            return (
                sql,
                self._coerce_rpc_params(_unwrap_typed_value(seq_params)),
                driver._build_cached_statement(
                    statement, seq_params, cached, seq_params, params_are_simple=True, compiled_sql=sql
                )
                if bind_statement
                else statement,
                bool(cached.operation_profile.returns_rows),
            )
        sql, params, prepared = self._compile_statement(
            statement, parameters, statement_config=effective_cfg, kwargs=kwargs
        )
        if (
            driver._stmt_cache_enabled
            and type(statement) is str
            and not kwargs
            and effective_cfg is driver.statement_config
        ):
            driver._cache_statement(prepared)
        return sql, params, prepared, prepared.returns_rows()

    def _prepare_project_request(
        self,
        statement: Any,
        parameters: tuple[Any, ...],
        config: StatementConfig | None,
        kwargs: dict[str, Any],
        projection: _Projection,
    ) -> BrokerRPCRequest:
        """Resolve a projection statement via guarded _stmt_cache or compile and cache it."""
        sql, params, _, returns_rows = self._resolve_cached_or_compiled(
            statement, parameters, config, kwargs, require_returns_rows=projection.format is None
        )
        op = "select" if returns_rows else "execute"
        mode = "decode" if projection.format is not None else None
        return self._build_rpc_request(op, sql=sql, params=params, json_projection=mode)

    def _check_select_to_arrow_preconditions(self, *, native_only: bool) -> None:
        """Check open state and pyarrow availability before acquiring a lease for select_to_arrow."""
        self._check_open()
        if native_only and import_optional("pyarrow") is None:
            msg = f"Adapter '{type(self).__name__}' requires pyarrow for native Arrow results when native_only=True."
            raise SQLSpecImproperConfigurationError(msg)

    def _prepare_select_to_arrow(
        self,
        statement: Any,
        parameters: tuple[Any, ...],
        statement_config: StatementConfig | None,
        kwargs: dict[str, Any],
    ) -> tuple[BrokerRPCRequest, Any, str, StatementConfig]:
        """Check guarded _stmt_cache and build a select_to_arrow RPC request under an active lease."""
        effective_cfg = statement_config or cast("Any", self).statement_config
        compiled_sql, compiled_params, prepared, _ = self._resolve_cached_or_compiled(
            statement, parameters, statement_config, kwargs, require_returns_rows=True, bind_statement=True
        )
        request = self._build_rpc_request("select_to_arrow", sql=compiled_sql, params=compiled_params)
        return request, prepared, compiled_sql, effective_cfg

    def _validate_arrow_response(self, resp: BrokerRPCResponse, *, native_only: bool) -> None:
        """Raise on RPC error or missing SHM Arrow payload when native_only is required."""
        self._raise_for_error(resp)
        if native_only and not resp.is_arrow_shm:
            msg = f"Adapter '{type(self).__name__}' did not return native SHM Arrow results when native_only=True."
            raise SQLSpecImproperConfigurationError(msg)

    @staticmethod
    def _validate_stack(stack: Any) -> None:
        """Validate a StatementStack before dispatching stack operations."""
        if not isinstance(stack, StatementStack):
            msg = "execute_stack expects a StatementStack instance"
            raise TypeError(msg)
        if not stack:
            msg = "Cannot execute an empty StatementStack"
            raise ValueError(msg)

    def _make_stack_error(
        self,
        index: int,
        operation: Any,
        exc: Exception,
        *,
        continue_on_error: bool,
    ) -> StackExecutionError:
        """Wrap a failed stack operation exception with adapter and mode metadata."""
        return StackExecutionError(
            index,
            str(operation.statement),
            exc,
            adapter=type(self).__name__,
            mode="continue-on-error" if continue_on_error else "fail-fast",
        )

    def _decode_rpc_frame(self, res: Any, *, record_last: bool) -> BrokerRPCResponse:
        """Decode and validate a transport response into a BrokerRPCResponse."""
        driver = cast("Any", self)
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
        if driver.provider is None:
            _validate_rpc_response(resp)
        if record_last:
            driver.last_response = resp
        return resp

    def _build_select_execution_result(
        self,
        cursor: Any,
        rows: list[Any],
        columns: list[str],
    ) -> "ExecutionResult":
        """Build a tuple-formatted select ExecutionResult from materialized proxy rows."""
        return cast(
            "ExecutionResult",
            cast("Any", self).create_execution_result(
                cursor,
                selected_data=rows,
                row_format="tuple",
                column_names=columns,
                data_row_count=len(rows),
                is_select_result=True,
            ),
        )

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
            request_id=self._next_request_id(),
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

    def _can_project(self, owner: type[Any]) -> bool:
        """Use the normal SQLSpec pipeline for observers, automatic transactions and custom drivers."""
        driver = cast("Any", self)
        self._check_open()
        return (
            type(self) is owner
            and driver.connection is driver._bound_connection
            and not driver._auto_begin_on_write
            and driver.observability.is_idle
        )

    @staticmethod
    def _raise_for_error(response: BrokerRPCResponse) -> None:
        """Raise typed exception when response.ok is False."""
        _raise_for_error(response)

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
        with cursor:
            pa = import_optional("pyarrow")
            if pa is not None:
                return cursor.to_arrow_table()
            with cursor.buffer_view() as view:
                payload = bytes(view)
            rows = [tuple(r.get(c) for c in columns) for r in cursor.to_pylist()]
        return ArrowCursor(payload, rows=rows, columns=columns)

    @staticmethod
    def _read_arrow_ipc_table(ipc_bytes: bytes, row_count: int, columns: Sequence[str]) -> Any:
        """Decode an inline Arrow IPC stream payload preserving its exact schema."""
        cursor = ArrowCursor(ipc_bytes, columns=columns, used_shm=False, row_count=row_count)
        if import_optional("pyarrow") is not None:
            with cursor:
                return cursor.to_arrow_table()
        return cursor

    @staticmethod
    def _coerce_inline_arrow_table(
        dict_rows: list[dict[str, Any]],
        *,
        columns: Sequence[str] | None = None,
    ) -> Any:
        """Coerce inline RPC rows into a PyArrow Table when available or an ArrowCursor otherwise."""
        pa = import_optional("pyarrow")
        if pa is not None:
            if not dict_rows:
                if columns:
                    return pa.table([pa.array([]) for _ in columns], names=list(columns))
                return pa.table({})
            table = _coerce_pyarrow_table(pa, dict_rows, columns=columns)
            if (
                columns
                and list(table.schema.names) != list(columns)
                and len(set(columns)) == len(columns)
                and all(col in table.schema.names for col in columns)
            ):
                return table.select(list(columns))
            return table
        cols = tuple(columns) if columns else (tuple(dict_rows[0].keys()) if dict_rows else ())
        tuple_rows = [tuple(row.get(c) for c in cols) for row in dict_rows]
        return ArrowCursor(b"", rows=tuple_rows, columns=cols)

    @staticmethod
    def _wrap_arrow_result(
        statement: Any,
        compiled_sql: str,
        table: Any,
        *,
        statement_config: StatementConfig | None = None,
        return_format: "ArrowReturnFormat" = "table",
        batch_size: int | None = None,
        arrow_schema: Any = None,
    ) -> ArrowResult:
        """Wrap a PyArrow table in a sqlspec ``ArrowResult`` preserving schema, format, and row counts."""
        raw_format: object = return_format
        if raw_format not in {"table", "batch", "batches", "reader"}:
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

    @staticmethod
    def _rows_to_dicts(
        rows: Sequence[Mapping[str, Any] | tuple[Any, ...] | list[Any]],
        columns: Sequence[str],
    ) -> list[dict[str, Any]]:
        """Convert a sequence of dict or tuple rows into a list of dictionaries."""
        if not rows:
            return []
        first = rows[0]
        col_names = list(columns) if columns else [f"c{idx}" for idx in range(len(first))]
        unique_cols = bool(columns) and len(set(col_names)) == len(col_names)
        return [
            {col: row.get(col) for col in col_names}
            if isinstance(row, Mapping) and unique_cols
            else dict(row)
            if isinstance(row, Mapping)
            else dict(zip(col_names, row, strict=False))
            for row in rows
        ]


class _BaseProxySessionContext[DriverT]:
    """Shared session context wrapper forwarding attributes to an underlying proxy driver."""

    __slots__ = ("_driver",)

    def __init__(self, driver: DriverT) -> None:
        self._driver = driver

    @property
    def driver(self) -> DriverT:
        """Return the underlying proxy driver instance."""
        return self._driver

    def __getattr__(self, name: str) -> Any:
        """Forward direct driver method calls to the underlying proxy driver."""
        return getattr(self._driver, name)


_SQLSPEC_ERROR_MAP: dict[str, type[SQLSpecError]] = {
    name: cls
    for name, cls in vars(sqlspec_exceptions).items()
    if isinstance(cls, type) and issubclass(cls, SQLSpecError) and cls is not StackExecutionError
}
_VALIDATION_ERROR_MAP: dict[str, type[Exception]] = {
    "TypeError": TypeError,
    "ValueError": ValueError,
}


def _build_mapped_error(error_type: str, message: str) -> Exception:
    """Reconstruct a SQLSpec or validation exception from an RPC error type and message."""
    validation_cls = _VALIDATION_ERROR_MAP.get(error_type)
    if validation_cls is not None:
        return validation_cls(message)
    err_cls = _SQLSPEC_ERROR_MAP.get(error_type, SQLSpecError)
    try:
        return err_cls(message)
    except TypeError:
        inst = err_cls.__new__(err_cls)
        SQLSpecError.__init__(inst, message)
        return inst


def _validate_rpc_response(response: BrokerRPCResponse) -> None:
    """Check metadata supplied by external transports before attaching a segment or projecting rows."""
    if response.is_arrow_shm:
        if not _is_arrow_segment_name(response.arrow_shm_name) or response.arrow_byte_len < 0 or response.rowcount < 0:
            msg = "Malformed broker Arrow segment metadata"
            raise DataError(msg)
    elif response.arrow_ipc is not None:
        if response.arrow_byte_len < 0 or response.rowcount < 0:
            msg = "Malformed broker Arrow IPC metadata"
            raise DataError(msg)
    elif response.rows:
        mappings = isinstance(response.rows[0], Mapping)
        width = len(response.columns) or len(response.rows[0])
        if any(isinstance(row, Mapping) != mappings or (not mappings and len(row) != width) for row in response.rows):
            msg = "Malformed broker result row shape"
            raise DataError(msg)


def _raise_for_error(response: BrokerRPCResponse) -> None:
    """Raise a broker quarantine, StackExecutionError, or typed SQLSpec exception when response.ok is False."""
    if response.ok:
        return
    if response.error_type == "LeaseQuarantinedError":
        raise LeaseQuarantinedError(response.slot_idx, response.generation, response.error_message)
    if response.error_type == "StackExecutionError":
        msg = response.error_message or "StackExecutionError"
        try:
            payload = decode_json(msg)
        except (msgspec.DecodeError, TypeError, ValueError):
            payload = None
        if isinstance(payload, Mapping) and ("cause_type" in payload or "operation_index" in payload):
            raw_index = payload.get("operation_index", 0)
            op_index = raw_index if isinstance(raw_index, int) and not isinstance(raw_index, bool) else 0
            sql = str(payload.get("sql", ""))
            cause_type = str(payload.get("cause_type", ""))
            cause_message = str(payload.get("cause_message", "")) or cause_type or "StackExecutionError"
            cause = _build_mapped_error(cause_type, cause_message)
            raise StackExecutionError(op_index, sql, cause)
        raise StackExecutionError(0, "", SQLSpecError(msg))
    if response.error_type in _SQLSPEC_ERROR_MAP or response.error_type in _VALIDATION_ERROR_MAP:
        raise _build_mapped_error(response.error_type, response.error_message or response.error_type)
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
