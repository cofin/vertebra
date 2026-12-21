"""No-I/O host provider base managing lease bookkeeping, SQLResult normalization, and request routing."""

import threading
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any, ClassVar, NoReturn, cast

import msgspec
from sqlspec.config import (
    AsyncDatabaseConfig,
    NoPoolAsyncConfig,
    NoPoolSyncConfig,
    SyncDatabaseConfig,
)
from sqlspec.core import SQLResult
from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase
from sqlspec.exceptions import StackExecutionError

from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver import NotFoundError
from vertebra.extensions.broker.errors import LeaseQuarantinedError
from vertebra.extensions.sqlspec.leases import validate_broker_lease_source
from vertebra.extensions.sqlspec.provider.arrow import _ProviderStream
from vertebra.extensions.sqlspec.provider.rpc import BrokerRPCRequest, BrokerRPCResponse
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import (
    decode_json,
    decode_msgpack,
    encode_json_bytes,
    encode_msgpack_bytes,
)
from vertebra.utils.type_guards import is_msgspec_struct

__all__ = ("_BaseSQLSpecProvider",)

type SyncSQLSpecUpstream = SyncDatabaseConfig[Any, Any, Any] | NoPoolSyncConfig[Any, Any] | SyncDriverAdapterBase
type AsyncSQLSpecUpstream = AsyncDatabaseConfig[Any, Any, Any] | NoPoolAsyncConfig[Any, Any] | AsyncDriverAdapterBase


class _BaseSQLSpecProvider[UpstreamT]:
    """No-I/O host provider base managing lease bookkeeping, SQLResult normalization, and request routing."""

    __slots__ = (
        "_active_arrow_buffers",
        "_active_streams",
        "_broker_leases",
        "_lease_arrow_buffers",
        "_lease_streams",
        "_leased_contexts",
        "_leased_sessions",
        "_lock",
        "_next_generation",
        "_next_stream_seq",
        "_tx_states",
        "_upstreams",
        "arrow_threshold_bytes",
        "arrow_threshold_rows",
        "broker",
        "default_pool_name",
    )

    _ALLOWED_UPSTREAM_TYPES: ClassVar[tuple[type[Any], ...]] = (
        SyncDatabaseConfig,
        NoPoolSyncConfig,
        SyncDriverAdapterBase,
        AsyncDatabaseConfig,
        NoPoolAsyncConfig,
        AsyncDriverAdapterBase,
    )
    _UPSTREAM_TYPE_LABEL: ClassVar[str] = "SQLSpec database config or driver adapter"
    _REQUEST_OP_METHODS: ClassVar[dict[str, str]] = {
        "arrow_release": "_op_arrow_release",
        "acquire": "_op_acquire",
        "release": "_op_release",
        "commit": "_op_commit",
        "rollback": "_op_rollback",
        "stream_close": "_op_stream_close",
        "stream_fetch": "_op_stream_fetch",
        "begin": "_op_begin",
        "execute": "_op_execute",
        "execute_many": "_op_execute_many",
        "select": "_op_select",
        "select_one": "_op_select_one",
        "select_one_or_none": "_op_select_one_or_none",
        "select_value": "_op_select_value",
        "select_value_or_none": "_op_select_value_or_none",
        "select_to_arrow": "_op_select_to_arrow",
        "stream_open": "_op_stream_open",
    }
    _op_handlers: ClassVar[Mapping[str, Callable[..., Any]]] = {}

    def __init__(
        self,
        upstream: UpstreamT | Mapping[str, UpstreamT] | None = None,
        broker: Any = None,
        *,
        pool_name: str = "default",
        arrow_threshold_rows: int = 256,
        arrow_threshold_bytes: int = 65_536,
    ) -> None:
        """Initialize provider with a SQLSpec config or driver upstream and optional broker."""
        self.default_pool_name = pool_name
        self.broker = validate_broker_lease_source(broker) if broker is not None else None
        self.arrow_threshold_rows = arrow_threshold_rows
        self.arrow_threshold_bytes = arrow_threshold_bytes
        self._upstreams: dict[str, UpstreamT] = {}
        self._leased_sessions: dict[tuple[int, int], Any] = {}
        self._leased_contexts: dict[tuple[int, int], Any] = {}
        self._broker_leases: dict[tuple[int, int], Any] = {}
        self._tx_states: dict[tuple[int, int], bool] = {}
        self._active_arrow_buffers: dict[str, ArrowCursor] = {}
        self._lease_arrow_buffers: dict[tuple[int, int], set[str]] = {}
        self._active_streams: dict[str, _ProviderStream] = {}
        self._lease_streams: dict[tuple[int, int], set[str]] = {}
        self._next_generation: int = 1
        self._next_stream_seq: int = 1
        self._lock = threading.RLock()

        if isinstance(upstream, Mapping):
            for key, entry in upstream.items():
                if not isinstance(key, str):
                    msg = f"{type(self).__name__} upstream mapping keys must be str, got {type(key).__name__}"
                    raise TypeError(msg)
                self._upstreams[key] = self._validate_upstream(entry)
        elif upstream is not None:
            validated = self._validate_upstream(upstream)
            self._upstreams[pool_name] = validated
            self._upstreams.setdefault("default", validated)
            bind_key = getattr(validated, "bind_key", None)
            if isinstance(bind_key, str) and bind_key:
                self._upstreams[bind_key] = validated

    @property
    def active_leases(self) -> int:
        """Return the number of currently active leased sessions."""
        with self._lock:
            return len(self._leased_sessions)

    @property
    def active_arrow_buffers(self) -> frozenset[str]:
        """Return the set of currently active shared-memory Arrow buffer names."""
        with self._lock:
            return frozenset(self._active_arrow_buffers)

    @property
    def active_streams(self) -> frozenset[str]:
        """Return the set of currently active stream identifiers."""
        with self._lock:
            return frozenset(self._active_streams)

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """Build the request-operation dispatch dictionary once at subclass creation."""
        super().__init_subclass__(**kwargs)
        if all(hasattr(cls, method_name) for method_name in cls._REQUEST_OP_METHODS.values()):
            cls._op_handlers = {op: getattr(cls, method_name) for op, method_name in cls._REQUEST_OP_METHODS.items()}

    def register_pool(self, pool_name: str, upstream: UpstreamT) -> None:
        """Register a SQLSpec config or driver upstream under pool_name."""
        validated = self._validate_upstream(upstream)
        with self._lock:
            self._upstreams[pool_name] = validated

    def is_in_transaction(self, slot_idx: int, generation: int) -> bool:
        """Return True when the lease identified by (slot_idx, generation) is in an open transaction."""
        with self._lock:
            return self._tx_states.get((slot_idx, generation), False)

    def get_leased_session(self, slot_idx: int, generation: int) -> Any | None:
        """Return the pinned upstream session for (slot_idx, generation) if leased."""
        with self._lock:
            return self._leased_sessions.get((slot_idx, generation))

    def resolve_upstream_optional(self, pool_name: str) -> UpstreamT | None:
        """Return registered upstream config or driver for pool_name when present."""
        with self._lock:
            if pool_name in self._upstreams:
                return self._upstreams[pool_name]
            if self.default_pool_name in self._upstreams:
                return self._upstreams[self.default_pool_name]
            if "default" in self._upstreams:
                return self._upstreams["default"]
            if self._upstreams:
                return next(iter(self._upstreams.values()))
        return None

    @classmethod
    def _validate_upstream(cls, upstream: Any) -> Any:
        """Validate that upstream is an accepted SQLSpec config or driver instance."""
        if not isinstance(upstream, cls._ALLOWED_UPSTREAM_TYPES):
            msg = f"{cls.__name__} upstream must be a {cls._UPSTREAM_TYPE_LABEL}, got {type(upstream).__name__}"
            raise TypeError(msg)
        return upstream

    def _resolve_upstream(self, pool_name: str) -> UpstreamT:
        """Resolve the upstream SQLSpec config or driver for pool_name."""
        upstream = self.resolve_upstream_optional(pool_name)
        if upstream is not None:
            return upstream
        raise ImproperConfigurationError(f"No upstream SQLSpec config or driver registered for pool {pool_name!r}")

    def _tx_state_for(self, key: tuple[int, int], default: bool) -> bool:
        """Return tracked transaction state for key or default when untracked."""
        with self._lock:
            return self._tx_states.get(key, default)

    def _set_tx_state(self, key: tuple[int, int], in_tx: bool) -> None:
        """Record the transaction flag for key."""
        with self._lock:
            self._tx_states[key] = in_tx

    def _clear_tx_state_if_leased(self, key: tuple[int, int]) -> None:
        """Reset transaction state to False when key still holds an active leased session."""
        with self._lock:
            if key in self._leased_sessions:
                self._tx_states[key] = False

    def _allocate_generation(self) -> int:
        """Allocate and return the next monotonically increasing lease generation."""
        with self._lock:
            gen = self._next_generation
            self._next_generation += 1
            return gen

    def _record_broker_lease(self, key: tuple[int, int], lease: Any) -> None:
        """Track an acquired broker lease handle under key."""
        with self._lock:
            self._broker_leases[key] = lease

    def _pop_broker_lease(self, key: tuple[int, int]) -> Any:
        """Detach and return the tracked broker lease handle for key, if present."""
        with self._lock:
            return self._broker_leases.pop(key, None)

    def _record_leased_session(self, key: tuple[int, int], session: Any, ctx_mgr: Any) -> None:
        """Store a checked-out session and its optional context manager under key."""
        with self._lock:
            self._leased_sessions[key] = session
            if ctx_mgr is not None:
                self._leased_contexts[key] = ctx_mgr
            self._tx_states.setdefault(key, False)

    def _pop_leased_session(self, key: tuple[int, int], in_tx: bool) -> tuple[Any, Any, bool, Any]:
        """Detach and return (session, ctx_mgr, was_in_tx, broker_lease) for key."""
        with self._lock:
            session = self._leased_sessions.pop(key, None)
            ctx_mgr = self._leased_contexts.pop(key, None)
            was_in_tx = self._tx_states.pop(key, False) or in_tx
            lease = self._broker_leases.pop(key, None)
        return session, ctx_mgr, was_in_tx, lease

    def _drain_state_for_close(
        self,
    ) -> tuple[list[tuple[int, int]], list[tuple[str, ArrowCursor]], list[_ProviderStream]]:
        """Snapshot and clear active leases, Arrow buffers, and streams for provider shutdown."""
        with self._lock:
            keys = list(self._leased_sessions.keys())
            arrow_items = list(self._active_arrow_buffers.items())
            self._active_arrow_buffers.clear()
            self._lease_arrow_buffers.clear()
            remaining_streams = list(self._active_streams.values())
            self._active_streams.clear()
            self._lease_streams.clear()
        return keys, arrow_items, remaining_streams

    def _detach_arrow_buffer(self, shm_name: str, key: tuple[int, int]) -> ArrowCursor | None:
        """Detach only a segment owned by the requesting lease generation."""
        with self._lock:
            names = self._lease_arrow_buffers.get(key)
            if not names or shm_name not in names:
                return None
            names.remove(shm_name)
            if not names:
                del self._lease_arrow_buffers[key]
            return self._active_arrow_buffers.pop(shm_name, None)

    def _pop_lease_arrow_items(self, key: tuple[int, int]) -> list[tuple[str, ArrowCursor | None]]:
        """Detach and return all VTBARROW SHM buffers associated with a lease key."""
        with self._lock:
            names = self._lease_arrow_buffers.pop(key, None)
            if not names:
                return []
            return [(name, self._active_arrow_buffers.pop(name, None)) for name in names]

    def _track_arrow_cursor(
        self,
        cursor: ArrowCursor,
        key: tuple[int, int] | None = None,
    ) -> tuple[str, int, list[str], int]:
        """Record an active VTBARROW SHM cursor scoped to an optional lease key."""
        shm_name = cursor.shm_name
        cols = list(cursor._columns)
        with self._lock:
            self._active_arrow_buffers[shm_name] = cursor
            if key is not None:
                self._lease_arrow_buffers.setdefault(key, set()).add(shm_name)
        return shm_name, int(cursor.byte_len), cols, int(cursor.row_count)

    def _should_spill_select(self, rows: Sequence[Sequence[Any] | Mapping[str, Any]]) -> bool:
        """Stop estimating the payload as soon as either spill threshold is reached."""
        if not rows:
            return False
        if len(rows) >= self.arrow_threshold_rows:
            return True
        remaining = self.arrow_threshold_bytes
        if remaining <= 0:
            return False
        for row in rows:
            remaining -= _estimate_value_bytes(row, remaining)
            if remaining <= 0:
                return True
        return False

    @staticmethod
    def _cursor_positional_rows(
        cursor: ArrowCursor, columns: Sequence[str] | None = None
    ) -> tuple[list[list[Any]], list[str]]:
        """Materialize an inline ArrowCursor into positional rows and column names."""
        with cursor:
            rows, names = ArrowCursor._table_to_rows_and_cols(cursor, list(columns) if columns else None)
            resolved_cols = list(columns) if columns else list(names)
            return [list(row) for row in rows], resolved_cols

    def _build_spilled_select_response(
        self,
        request: BrokerRPCRequest,
        in_tx: bool,
        columns: Sequence[str],
        row_count: int | None,
        cursor: ArrowCursor,
        key: tuple[int, int] | None = None,
        json_positions: list[int] | None = None,
        rows: list[list[Any]] | None = None,
    ) -> BrokerRPCResponse:
        """Record an active VTBARROW SHM cursor or emit an inline response on SHM fallback."""
        if not cursor.used_shm:
            if rows is not None:
                resolved_cols = list(columns) if columns else list(cursor.columns)
                return self._ok_response(
                    request,
                    in_tx=in_tx,
                    rows=rows,
                    columns=resolved_cols,
                    rowcount=len(rows) if row_count is None else row_count,
                    is_arrow_shm=False,
                    json_positions=json_positions,
                )
            with cursor.buffer_view() as view:
                ipc_bytes = bytes(view) if view else b""
            if ipc_bytes:
                resolved_cols = list(columns) if columns else list(cursor.columns)
                cursor_rows = int(cursor.row_count)
                cursor.release()
                return self._ok_response(
                    request,
                    in_tx=in_tx,
                    columns=resolved_cols,
                    rowcount=cursor_rows if row_count is None else row_count,
                    is_arrow_shm=False,
                    arrow_byte_len=len(ipc_bytes),
                    arrow_ipc=ipc_bytes,
                    json_positions=json_positions,
                )
            inline_rows, resolved_cols = self._cursor_positional_rows(cursor, columns)
            return self._ok_response(
                request,
                in_tx=in_tx,
                rows=inline_rows,
                columns=resolved_cols,
                rowcount=len(inline_rows) if row_count is None else row_count,
                is_arrow_shm=False,
                json_positions=json_positions,
            )
        shm_name, byte_len, tracked_cols, cursor_rows = self._track_arrow_cursor(cursor, key=key)
        resolved_cols = list(columns) if columns else tracked_cols
        return self._ok_response(
            request,
            in_tx=in_tx,
            columns=resolved_cols,
            rowcount=cursor_rows if row_count is None else row_count,
            is_arrow_shm=True,
            arrow_shm_name=shm_name,
            arrow_byte_len=byte_len,
            json_positions=json_positions,
        )

    def _ok_stream_response(
        self,
        request: BrokerRPCRequest,
        key: tuple[int, int],
        *,
        stream_id: str,
        has_more: bool,
        rows: list[list[Any] | dict[str, Any]] | None = None,
        columns: list[str] | None = None,
    ) -> BrokerRPCResponse:
        """Build a successful BrokerRPCResponse for stream operations."""
        if rows is None:
            return self._ok_response(
                request, in_tx=self._tx_state_for(key, request.in_tx), stream_id=stream_id, has_more=has_more
            )
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            rows=rows,
            columns=columns or [],
            rowcount=len(rows),
            stream_id=stream_id,
            has_more=has_more,
        )

    @staticmethod
    def _format_quarantine_error(cleanup_exc: BaseException, quarantine_exc: BaseException) -> RuntimeError | None:
        """Build a contextual RuntimeError when lease quarantine fails after a cleanup error."""
        if isinstance(cleanup_exc, Exception) and isinstance(quarantine_exc, Exception):
            msg = (
                f"quarantine failed ({type(quarantine_exc).__name__}: {quarantine_exc}) "
                f"after cleanup error: {cleanup_exc}"
            )
            return RuntimeError(msg)
        return None

    def _allocate_stream_id(self) -> str:
        """Allocate a unique provider stream identifier."""
        with self._lock:
            seq = self._next_stream_seq
            self._next_stream_seq += 1
            return f"stream-{seq}"

    def _register_stream(self, stream: _ProviderStream) -> None:
        """Register an active stream under self._lock scoped to its lease key."""
        with self._lock:
            self._active_streams[stream.stream_id] = stream
            self._lease_streams.setdefault(stream.lease_key, set()).add(stream.stream_id)

    def _get_stream(self, lease_key: tuple[int, int], stream_id: str) -> _ProviderStream:
        """Return an active stream for (lease_key, stream_id) or raise NotFoundError."""
        if not stream_id:
            msg = "Stream identifier is required"
            raise NotFoundError(msg)
        with self._lock:
            stream = self._active_streams.get(stream_id)
            if stream is None or stream.lease_key != lease_key or stream.closed:
                msg = f"Unknown or closed stream {stream_id!r} for slot {lease_key}"
                raise NotFoundError(msg)
            return stream

    def _remove_stream(self, lease_key: tuple[int, int], stream_id: str) -> _ProviderStream | None:
        """Detach and return an active stream for (lease_key, stream_id) if registered."""
        if not stream_id:
            return None
        with self._lock:
            stream = self._active_streams.get(stream_id)
            if stream is None or stream.lease_key != lease_key:
                return None
            self._active_streams.pop(stream_id, None)
            lease_ids = self._lease_streams.get(lease_key)
            if lease_ids is not None:
                lease_ids.discard(stream_id)
                if not lease_ids:
                    self._lease_streams.pop(lease_key, None)
            return stream

    def _pop_lease_streams(self, lease_key: tuple[int, int]) -> list[_ProviderStream]:
        """Detach and return all active streams registered for lease_key."""
        with self._lock:
            stream_ids = self._lease_streams.pop(lease_key, None)
            if not stream_ids:
                return []
            streams: list[_ProviderStream] = []
            for sid in stream_ids:
                stream = self._active_streams.pop(sid, None)
                if stream is not None:
                    streams.append(stream)
            return streams

    @staticmethod
    def _finalize_stream_rows(
        stream: _ProviderStream,
        raw_rows: list[Any],
        *,
        exhausted: bool,
        batch_size: int,
    ) -> tuple[list[list[Any] | dict[str, Any]], list[str], bool]:
        """Keep one column order across all chunks of a stream."""
        if not stream.columns:
            if raw_rows and isinstance(raw_rows[0], Mapping):
                stream.columns = list(raw_rows[0])
            elif stream.stream_obj is not None:
                col_types = stream.stream_obj.column_types
                if isinstance(col_types, Mapping):
                    stream.columns = [str(col) for col in col_types]
        rows: list[list[Any] | dict[str, Any]] = [_positional_row(row, stream.columns) for row in raw_rows]
        return rows, stream.columns, not exhausted and len(rows) >= batch_size

    @staticmethod
    def _decode_raw_frame(payload: bytes | bytearray | memoryview) -> tuple[BrokerRPCRequest, bool]:
        """Decode a MessagePack or JSON RPC request frame and report whether JSON was used."""
        raw_bytes = bytes(payload)
        if raw_bytes.lstrip().startswith(b"{"):
            decoded_dict = decode_json(raw_bytes)
            return msgspec.convert(decoded_dict, type=BrokerRPCRequest), True
        return decode_msgpack(raw_bytes, type=BrokerRPCRequest), False

    @staticmethod
    def _encode_raw_response(response: BrokerRPCResponse, *, is_json: bool) -> bytes:
        """Encode a BrokerRPCResponse as JSON or MessagePack bytes."""
        return encode_json_bytes(response) if is_json else encode_msgpack_bytes(response)

    @staticmethod
    def _format_error_message(exc: BaseException) -> str:
        """Format an exception message including chained cause or context details."""
        msg = str(exc)
        chained = exc.__cause__ or exc.__context__
        if chained is not None:
            detail = f"{type(chained).__name__}: {chained}"
            if detail not in msg and str(chained) not in msg:
                return f"{msg} (caused by {detail})" if msg else detail
        return msg

    @staticmethod
    def _ok_response(
        request: BrokerRPCRequest,
        *,
        slot_idx: int | None = None,
        generation: int | None = None,
        in_tx: bool = False,
        **extra: Any,
    ) -> BrokerRPCResponse:
        """Build a successful BrokerRPCResponse echoing request metadata."""
        return BrokerRPCResponse(
            request_id=request.request_id,
            ok=True,
            slot_idx=request.slot_idx if slot_idx is None else slot_idx,
            generation=request.generation if generation is None else generation,
            in_tx=in_tx,
            **extra,
        )

    def _ok_select_one_response(
        self,
        request: BrokerRPCRequest,
        key: tuple[int, int],
        row: Any,
        columns: Sequence[str] | None = None,
    ) -> BrokerRPCResponse:
        """Return zero or one positional row with its column names."""
        cols = list(columns or ())
        if not cols and row is not None:
            cols = _row_columns(row)
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            rows=[] if row is None else [_positional_row(row, cols)],
            columns=cols,
            rowcount=int(row is not None),
        )

    def _ok_select_value_response(
        self,
        request: BrokerRPCRequest,
        key: tuple[int, int],
        scalar: Any,
    ) -> BrokerRPCResponse:
        """Build a successful BrokerRPCResponse for select_value and select_value_or_none."""
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            scalar=scalar,
            rowcount=1 if scalar is not None else 0,
        )

    def _error_response(self, request: BrokerRPCRequest, key: tuple[int, int], exc: Exception) -> BrokerRPCResponse:
        """Build a failed BrokerRPCResponse capturing the exception type and formatted message."""
        if isinstance(exc, StackExecutionError):
            original = exc.original_error
            payload = {
                "operation_index": exc.operation_index,
                "sql": exc.sql,
                "cause_type": type(original).__name__,
                "cause_message": self._format_error_message(original),
            }
            return BrokerRPCResponse(
                request_id=request.request_id,
                ok=False,
                slot_idx=request.slot_idx,
                generation=request.generation,
                in_tx=self._tx_state_for(key, request.in_tx),
                error_type="StackExecutionError",
                error_message=encode_json_bytes(payload).decode("utf-8"),
            )
        return BrokerRPCResponse(
            request_id=request.request_id,
            ok=False,
            slot_idx=request.slot_idx,
            generation=request.generation,
            in_tx=self._tx_state_for(key, request.in_tx),
            error_type=type(exc).__name__,
            error_message=self._format_error_message(exc),
        )

    @staticmethod
    def _raise_cleanup_error(key: tuple[int, int], cleanup_exc: BaseException) -> NoReturn:
        """Raise LeaseQuarantinedError or re-raise cleanup_exc after lease quarantine succeeds."""
        if isinstance(cleanup_exc, Exception) and not isinstance(cleanup_exc, LeaseQuarantinedError):
            raise LeaseQuarantinedError(key[0], key[1], str(cleanup_exc)) from cleanup_exc
        raise cleanup_exc

    @staticmethod
    def _prepare_sql_args(sql: str, params: Any) -> tuple[Any, ...]:
        """Resolve positional arguments for SQLSpec driver execution methods."""
        if params is None or params in ((), []):
            return (sql,)
        if isinstance(params, Mapping):
            return (sql, params)
        if isinstance(params, Sequence) and not isinstance(params, str | bytes | bytearray):
            return (sql, *params)
        return (sql, params)

    @staticmethod
    def _encode_json_cells(rows: list[list[Any]]) -> list[int]:
        """Keep raw JSON as UTF-8 text in both MessagePack and Arrow IPC."""
        positions: list[int] = []
        for index, row in enumerate(rows):
            for column, value in enumerate(row):
                if isinstance(value, msgspec.Raw):
                    positions.append(index * len(row) + column)
                    row[column] = bytes(value).decode("utf-8")
        return positions

    @staticmethod
    def _extract_sql_result(result: SQLResult) -> tuple[list[list[Any]], list[str], int]:
        """Extract normalized (rows, columns, rowcount) from a SQLSpec SQLResult."""
        if not result.data:
            return [], list(result.column_names or ()), max(0, result.rows_affected)
        raw_rows, raw_columns = result.raw_data
        columns = list(raw_columns or result.column_names or ())
        if not columns and raw_rows:
            columns = _row_columns(raw_rows[0])
        is_select = getattr(result, "is_select_result", None)
        if is_select is None:
            is_select = result.operation_type == "SELECT"
        if is_select:
            rowcount = len(raw_rows)
        elif result.rows_affected >= 0:
            rowcount = result.rows_affected or len(raw_rows)
        else:
            rowcount = len(raw_rows)
        return [_positional_row(row, columns) for row in raw_rows], columns, rowcount

    @staticmethod
    def _extract_arrow_data(arrow_res: Any) -> tuple[Any, list[str]]:
        """Extract an Arrow table payload and column names from an ArrowResult."""
        to_arrow = getattr(arrow_res, "to_arrow", None)
        data: Any = to_arrow() if callable(to_arrow) else arrow_res.get_data()
        read_all = getattr(data, "read_all", None)
        if callable(read_all):
            data = read_all()
        raw_columns = getattr(arrow_res, "column_names", None)
        columns: list[str] = [str(col) for col in cast("Iterable[Any]", raw_columns)] if raw_columns else []
        if not columns:
            data_columns = getattr(data, "column_names", None)
            if data_columns:
                columns = [str(col) for col in cast("Iterable[Any]", data_columns)]
        if data is None:
            data = []
        return data, columns


def _row_columns(row: Any) -> list[str]:
    """Infer column names from a mapping, Row object, or msgspec.Struct."""
    if isinstance(row, Mapping):
        return [str(col) for col in row]
    mapping = getattr(row, "_mapping", None)
    if isinstance(mapping, Mapping):
        return [str(col) for col in mapping]
    keys_fn = getattr(row, "keys", None)
    if callable(keys_fn):
        return [str(col) for col in cast("Iterable[Any]", keys_fn())]
    if is_msgspec_struct(row):
        return list(msgspec.structs.asdict(row))
    return []


def _positional_row(row: Any, columns: Sequence[str]) -> list[Any]:
    """Normalize a Mapping, Row, msgspec.Struct, or Sequence row into positional cell values."""
    if isinstance(row, Mapping):
        return [row.get(col) for col in columns] if columns else list(row.values())
    mapping = getattr(row, "_mapping", None)
    if isinstance(mapping, Mapping):
        return [mapping.get(col) for col in columns] if columns else list(mapping.values())
    if is_msgspec_struct(row):
        row_dict = msgspec.structs.asdict(row)
        return [row_dict.get(col) for col in columns] if columns else list(row_dict.values())
    keys_fn = getattr(row, "keys", None)
    if callable(keys_fn):
        raw_keys = [str(col) for col in cast("Iterable[Any]", keys_fn())]
        if columns and list(columns) != raw_keys and len(set(columns)) == len(columns):
            return [row[col] for col in columns]
        return list(row)
    return list(row)


def _estimate_value_bytes(value: Any, remaining: int, depth: int = 0) -> int:
    """Estimate MessagePack size with bounded work for nested values."""
    if value is None or isinstance(value, bool):
        return 1
    if isinstance(value, (int, float)):
        return 9
    if isinstance(value, (str, bytes, bytearray)):
        return len(value) + 5
    if isinstance(value, memoryview):
        return value.nbytes + 5
    if depth >= 4:
        return 64
    total = 5
    if total >= remaining:
        return total
    if isinstance(value, (list, tuple)):
        for item in value:
            total += _estimate_value_bytes(item, remaining - total, depth + 1)
            if total >= remaining:
                break
    elif isinstance(value, Mapping):
        for key, item in value.items():
            total += _estimate_value_bytes(key, remaining - total, depth + 1)
            if total >= remaining:
                break
            total += _estimate_value_bytes(item, remaining - total, depth + 1)
            if total >= remaining:
                break
    else:
        return 32
    return total
