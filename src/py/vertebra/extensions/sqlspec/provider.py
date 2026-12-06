"""Shared-memory RPC provider host and zero-copy Arrow IPC buffer for SQLSpec drivers."""

from __future__ import annotations

import contextlib
import threading
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any, ClassVar, NoReturn, cast

import msgspec
from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase

from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver import CommonDriverMixin, NotFoundError
from vertebra.extensions.broker import (
    AsyncBrokerLeaseSource,
    SyncBrokerLeaseSource,
)
from vertebra.extensions.broker.errors import LeaseQuarantinedError
from vertebra.extensions.sqlspec._leases import (
    acquire_lease,
    acquire_lease_async,
    extract_lease_coords,
    quarantine_lease,
    quarantine_lease_async,
    release_lease,
    release_lease_async,
)
from vertebra.typing import ImproperConfigurationError, MissingDependencyError, VertebraError
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import (
    decode_json,
    decode_msgpack,
    encode_json_bytes,
    encode_msgpack_bytes,
)
from vertebra.utils.sync_tools import SyncPool
from vertebra.utils.type_guards import is_msgspec_struct

__all__ = (
    "ArrowCursor",
    "AsyncBrokerLeaseSource",
    "BrokerRpcRequest",
    "BrokerRpcResponse",
    "SQLSpecAsyncProvider",
    "SQLSpecSyncProvider",
    "SyncBrokerLeaseSource",
)


class BrokerRpcRequest(msgspec.Struct, frozen=True):
    """RPC request frame dispatched from a worker proxy driver to SQLSpecSyncProvider or SQLSpecAsyncProvider."""

    request_id: int = 0
    op: str = "execute"
    pool_name: str = "default"
    worker_pid: int = 0
    slot_idx: int = 0
    generation: int = 0
    sql: str = ""
    params: list[Any] | dict[str, Any] = msgspec.field(default_factory=list)
    many_params: list[list[Any] | dict[str, Any]] = msgspec.field(default_factory=list)
    in_tx: bool = False
    arrow_shm_name: str = ""
    stream_id: str = ""
    chunk_rows: int = 0


class BrokerRpcResponse(msgspec.Struct, frozen=True):
    """RPC response frame returned from SQLSpecSyncProvider or SQLSpecAsyncProvider to a worker proxy driver."""

    request_id: int = 0
    ok: bool = True
    slot_idx: int = 0
    generation: int = 0
    rows: list[dict[str, Any] | list[Any]] = msgspec.field(default_factory=list)
    columns: list[str] = msgspec.field(default_factory=list)
    rowcount: int = 0
    scalar: Any = None
    in_tx: bool = False
    is_arrow_shm: bool = False
    arrow_shm_name: str = ""
    arrow_byte_len: int = 0
    error_type: str = ""
    error_message: str = ""
    stream_id: str = ""
    has_more: bool = False


class _BaseSQLSpecProvider:
    """No-I/O host provider base managing lease bookkeeping, row normalization, and request routing."""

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

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """Build the request-operation dispatch dictionary once at subclass creation."""
        super().__init_subclass__(**kwargs)
        if all(hasattr(cls, method_name) for method_name in cls._REQUEST_OP_METHODS.values()):
            cls._op_handlers = {op: getattr(cls, method_name) for op, method_name in cls._REQUEST_OP_METHODS.items()}

    def __init__(
        self,
        upstream: Any = None,
        broker: Any = None,
        *,
        pool_name: str = "default",
        arrow_threshold_rows: int = 256,
        arrow_threshold_bytes: int = 65_536,
    ) -> None:
        """Initialize provider with an upstream config/driver/factory and optional broker."""
        self.default_pool_name = pool_name
        self.broker = broker
        self.arrow_threshold_rows = arrow_threshold_rows
        self.arrow_threshold_bytes = arrow_threshold_bytes
        self._upstreams: dict[str, Any] = {}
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

        if isinstance(upstream, dict):
            self._upstreams.update(upstream)
        elif upstream is not None:
            self._upstreams[pool_name] = upstream
            self._upstreams.setdefault("default", upstream)
            bind_key = getattr(upstream, "bind_key", None)
            if isinstance(bind_key, str) and bind_key:
                self._upstreams[bind_key] = upstream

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

    def register_pool(self, pool_name: str, upstream: Any) -> None:
        """Register an upstream configuration, driver, or session factory under pool_name."""
        with self._lock:
            self._upstreams[pool_name] = upstream

    def is_in_transaction(self, slot_idx: int, generation: int) -> bool:
        """Return True when the lease identified by (slot_idx, generation) is in an open transaction."""
        with self._lock:
            return self._tx_states.get((slot_idx, generation), False)

    def get_leased_session(self, slot_idx: int, generation: int) -> Any | None:
        """Return the pinned upstream session for (slot_idx, generation) if leased."""
        with self._lock:
            return self._leased_sessions.get((slot_idx, generation))

    def resolve_upstream_optional(self, pool_name: str) -> Any:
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

    def _resolve_upstream(self, pool_name: str) -> Any:
        """Resolve the upstream config, driver, or factory for pool_name."""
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

    def _detach_arrow_buffer(self, shm_name: str, key: tuple[int, int] | None = None) -> ArrowCursor | None:
        """Remove an Arrow SHM segment from provider bookkeeping and return its cursor if tracked."""
        with self._lock:
            cursor = self._active_arrow_buffers.pop(shm_name, None)
            if key is not None:
                lease_names = self._lease_arrow_buffers.get(key)
                if lease_names is not None:
                    lease_names.discard(shm_name)
                    if not lease_names:
                        self._lease_arrow_buffers.pop(key, None)
            else:
                empty_keys: list[tuple[int, int]] = []
                for lease_key, lease_names in self._lease_arrow_buffers.items():
                    lease_names.discard(shm_name)
                    if not lease_names:
                        empty_keys.append(lease_key)
                for empty_key in empty_keys:
                    self._lease_arrow_buffers.pop(empty_key, None)
        return cursor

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

    def _should_spill_select(self, rows: list[dict[str, Any] | list[Any]]) -> bool:
        """Return True when result rows exceed row-count or byte thresholds for SHM Arrow spill."""
        row_count = len(rows)
        if row_count >= self.arrow_threshold_rows:
            return True
        if row_count > 0 and self.arrow_threshold_bytes > 0:
            encoded = encode_msgpack_bytes(rows)
            return len(encoded) >= self.arrow_threshold_bytes
        return False

    def _build_spilled_select_response(
        self,
        request: BrokerRpcRequest,
        in_tx: bool,
        columns: list[str],
        row_count: int,
        cursor: ArrowCursor,
        key: tuple[int, int] | None = None,
    ) -> BrokerRpcResponse:
        """Record an active VTBARROW SHM cursor and return its Arrow SHM BrokerRpcResponse."""
        shm_name, byte_len, tracked_cols, _ = self._track_arrow_cursor(cursor, key=key)
        resolved_cols = list(columns) if columns else tracked_cols
        return self._ok_response(
            request,
            in_tx=in_tx,
            columns=resolved_cols,
            rowcount=row_count,
            is_arrow_shm=True,
            arrow_shm_name=shm_name,
            arrow_byte_len=byte_len,
        )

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
    def _read_buffered_stream_chunk(
        stream: _ProviderStream,
        batch_size: int,
    ) -> tuple[list[dict[str, Any] | list[Any]], list[str], bool]:
        """Slice the next batch_size rows from an in-memory buffered stream."""
        start = stream.rows_offset
        end = start + batch_size
        chunk = list(stream.rows_buffer[start:end])
        stream.rows_offset = min(end, len(stream.rows_buffer))
        has_more = stream.rows_offset < len(stream.rows_buffer)
        return chunk, list(stream.columns), has_more

    def _coerce_cursor_rows(
        self,
        stream: _ProviderStream,
        fetched: Iterable[Any],
        batch_size: int,
    ) -> tuple[list[dict[str, Any] | list[Any]], list[str], bool]:
        """Normalize rows fetched from a DB-API cursor and compute columns and has_more."""
        desc = getattr(stream.cursor, "description", None)
        if desc is not None and not stream.columns:
            stream.columns = [str(col[0]) for col in desc]
        rows: list[dict[str, Any] | list[Any]] = [self._coerce_single_row(row, stream.columns) for row in fetched]
        if not stream.columns and rows and isinstance(rows[0], dict):
            stream.columns = list(rows[0].keys())
        has_more = len(rows) >= batch_size
        return rows, list(stream.columns), has_more

    def _finalize_stream_rows(
        self,
        stream: _ProviderStream,
        raw_rows: list[Any],
        *,
        exhausted: bool,
        batch_size: int,
    ) -> tuple[list[dict[str, Any] | list[Any]], list[str], bool]:
        """Normalize streamed row objects and compute column names and has_more."""
        if raw_rows:
            rows, columns, _ = self._normalize_collection_result(raw_rows)
            if not stream.columns and columns:
                stream.columns = list(columns)
        else:
            rows = []
            columns = list(stream.columns)
        if not stream.columns:
            col_types = getattr(stream.stream_obj, "column_types", None)
            if isinstance(col_types, Mapping):
                stream.columns = [str(col) for col in col_types]
        resolved_cols = list(stream.columns) if stream.columns else columns
        has_more = (not exhausted) and (len(rows) >= batch_size)
        return rows, resolved_cols, has_more

    @staticmethod
    def _decode_raw_frame(payload: bytes | bytearray | memoryview) -> tuple[BrokerRpcRequest, bool]:
        """Decode a MessagePack or JSON RPC request frame and report whether JSON was used."""
        raw_bytes = bytes(payload)
        if raw_bytes.lstrip().startswith(b"{"):
            decoded_dict = decode_json(raw_bytes)
            return msgspec.convert(decoded_dict, type=BrokerRpcRequest), True
        return decode_msgpack(raw_bytes, type=BrokerRpcRequest), False

    @staticmethod
    def _encode_raw_response(response: BrokerRpcResponse, *, is_json: bool) -> bytes:
        """Encode a BrokerRpcResponse as JSON or MessagePack bytes."""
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
        request: BrokerRpcRequest,
        *,
        slot_idx: int | None = None,
        generation: int | None = None,
        in_tx: bool = False,
        **extra: Any,
    ) -> BrokerRpcResponse:
        """Build a successful BrokerRpcResponse echoing request metadata."""
        return BrokerRpcResponse(
            request_id=request.request_id,
            ok=True,
            slot_idx=request.slot_idx if slot_idx is None else slot_idx,
            generation=request.generation if generation is None else generation,
            in_tx=in_tx,
            **extra,
        )

    def _ok_select_one_response(
        self,
        request: BrokerRpcRequest,
        key: tuple[int, int],
        row: dict[str, Any] | None,
        columns: list[str],
    ) -> BrokerRpcResponse:
        """Build a successful BrokerRpcResponse for select_one and select_one_or_none."""
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            rows=[row] if row is not None else [],
            columns=columns,
            rowcount=1 if row is not None else 0,
        )

    def _ok_select_value_response(
        self,
        request: BrokerRpcRequest,
        key: tuple[int, int],
        scalar: Any,
    ) -> BrokerRpcResponse:
        """Build a successful BrokerRpcResponse for select_value and select_value_or_none."""
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            scalar=scalar,
            rowcount=1 if scalar is not None else 0,
        )

    def _error_response(self, request: BrokerRpcRequest, key: tuple[int, int], exc: Exception) -> BrokerRpcResponse:
        """Build a failed BrokerRpcResponse capturing the exception type and formatted message."""
        return BrokerRpcResponse(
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

    @classmethod
    def _native_sqlite_driver_types(cls) -> tuple[type[Any], ...]:
        """Resolve native SQLite driver classes when available without importing stdlib sqlite3."""
        sqlite_mod = import_optional("vertebra.db.adapters.sqlite")
        if sqlite_mod is None:
            return ()
        return tuple(
            candidate
            for candidate in (
                getattr(sqlite_mod, "SyncSQLiteDriver", None),
                getattr(sqlite_mod, "AsyncSQLiteDriver", None),
            )
            if isinstance(candidate, type)
        )

    @classmethod
    def _prepare_sql_args(cls, session: Any, sql: str, params: Any) -> tuple[tuple[Any, ...], bool]:
        """Resolve positional arguments and single-arg fallback flag for SQL execution."""
        if params is None or params == () or params == []:
            return (sql,), False
        if isinstance(params, Mapping):
            return (sql, params), False
        if isinstance(params, Sequence) and not isinstance(params, str | bytes | bytearray):
            if isinstance(session, CommonDriverMixin):
                return (sql, params), False
            sqlite_types = cls._native_sqlite_driver_types()
            if sqlite_types and isinstance(session, sqlite_types):
                return (sql, params), False
            if isinstance(session, (SyncDriverAdapterBase, AsyncDriverAdapterBase)):
                return (sql, *params), False
            if hasattr(session, "cursor") or hasattr(session, "fetchmany"):
                return (sql, params), False
            if getattr(type(session), "dialect", None) is not None and not hasattr(session, "execute_many"):
                return (sql, params), False
            return (sql, *params), True
        return (sql, params), False

    @staticmethod
    def _extract_many_rowcount(res: Any, batch_len: int) -> int:
        """Extract affected rowcount from a batch execute_many return value."""
        if isinstance(res, int):
            return res
        rowcount = getattr(res, "rowcount", getattr(res, "rows_affected", None))
        if isinstance(rowcount, int) and rowcount >= 0:
            return rowcount
        return batch_len

    def _finalize_direct_select_one(
        self,
        res: Any,
        *,
        allow_none: bool,
    ) -> tuple[dict[str, Any] | None, list[str]]:
        """Validate and coerce a direct select_one or select_one_or_none result."""
        if res is None:
            if not allow_none:
                msg = "No row found for select_one"
                raise ValueError(msg)
            return None, []
        row_dict = self._coerce_single_row(res)
        return row_dict, list(row_dict.keys())

    def _finalize_rows_select_one(
        self,
        rows: list[dict[str, Any] | list[Any]],
        columns: list[str],
        *,
        allow_none: bool,
    ) -> tuple[dict[str, Any] | None, list[str]]:
        """Validate and coerce a row collection for select_one or select_one_or_none."""
        if not rows:
            if not allow_none:
                msg = "No row found for select_one"
                raise ValueError(msg)
            return None, columns
        if len(rows) > 1:
            msg = f"Expected at most 1 row, got {len(rows)}"
            raise ValueError(msg)
        row_dict = self._coerce_single_row(rows[0], columns)
        return row_dict, columns or list(row_dict.keys())

    def _finalize_rows_select_value(
        self,
        rows: list[dict[str, Any] | list[Any]],
        *,
        allow_none: bool,
    ) -> Any:
        """Validate a row collection and extract a scalar for select_value or select_value_or_none."""
        if not rows:
            if allow_none:
                return None
            msg = "No row found for select_value"
            raise ValueError(msg)
        if len(rows) > 1:
            msg = f"Expected at most 1 row, got {len(rows)}"
            raise ValueError(msg)
        return self._extract_scalar(rows)

    def _normalize_collection_result(
        self,
        raw_res: Any,
    ) -> tuple[list[dict[str, Any] | list[Any]], list[str], int]:
        """Normalize a SQLResult, list of dicts, or list of tuples into (rows, columns, rowcount)."""
        to_dicts_fn = getattr(raw_res, "to_dicts", None)
        if callable(to_dicts_fn):
            items = list(cast("Iterable[Any]", to_dicts_fn()))
        elif hasattr(raw_res, "data") and isinstance(raw_res.data, list):
            items = list(raw_res.data)
        elif hasattr(raw_res, "rows") and isinstance(raw_res.rows, list):
            items = list(raw_res.rows)
        elif isinstance(raw_res, (list, tuple)):
            items = list(raw_res)
        else:
            rc = getattr(raw_res, "rowcount", getattr(raw_res, "rows_affected", 0))
            return [], [], max(0, int(rc)) if isinstance(rc, int) else 0

        raw_cols = getattr(raw_res, "column_names", getattr(raw_res, "columns", None))
        columns: list[str] = [str(c) for c in raw_cols] if isinstance(raw_cols, (list, tuple)) else []
        if not items:
            rc = getattr(raw_res, "rowcount", getattr(raw_res, "rows_affected", 0))
            return [], columns, max(0, int(rc)) if isinstance(rc, int) else 0

        first = items[0]
        if isinstance(first, dict):
            dict_rows: list[dict[str, Any] | list[Any]] = [dict(r) for r in items]
            if not columns and dict_rows and isinstance(dict_rows[0], dict):
                columns = list(dict_rows[0].keys())
            return dict_rows, columns, len(dict_rows)
        if is_msgspec_struct(first):
            struct_rows: list[dict[str, Any] | list[Any]] = [msgspec.structs.asdict(r) for r in items]
            if not columns and struct_rows and isinstance(struct_rows[0], dict):
                columns = list(struct_rows[0].keys())
            return struct_rows, columns, len(struct_rows)
        if isinstance(first, (tuple, list)):
            if not columns:
                columns = [f"c{idx}" for idx in range(len(first))]
            mapped_rows: list[dict[str, Any] | list[Any]] = [dict(zip(columns, r, strict=False)) for r in items]
            return mapped_rows, columns, len(mapped_rows)
        if hasattr(first, "keys"):
            keyed_rows: list[dict[str, Any] | list[Any]] = [dict(r) for r in items]
            if not columns and keyed_rows and isinstance(keyed_rows[0], dict):
                columns = list(keyed_rows[0].keys())
            return keyed_rows, columns, len(keyed_rows)
        scalar_rows: list[dict[str, Any] | list[Any]] = [{"value": r} for r in items]
        return scalar_rows, columns or ["value"], len(scalar_rows)

    @staticmethod
    def _coerce_single_row(row: Any, columns: Sequence[str] | None = None) -> dict[str, Any]:
        """Coerce a single row object (dict, struct, tuple, or mapping) into a dictionary."""
        if isinstance(row, dict):
            return dict(row)
        if is_msgspec_struct(row):
            return msgspec.structs.asdict(row)
        if isinstance(row, (tuple, list)):
            col_names = list(columns) if columns else [f"c{idx}" for idx in range(len(row))]
            return dict(zip(col_names, row, strict=False))
        if hasattr(row, "keys"):
            return dict(row)
        return {"value": row}

    @staticmethod
    def _extract_scalar(rows: Sequence[Any]) -> Any:
        """Extract the first scalar column value from the first row of a result sequence."""
        if not rows:
            return None
        first = rows[0]
        if isinstance(first, dict):
            return next(iter(first.values()), None)
        if isinstance(first, (tuple, list)):
            return first[0] if first else None
        return first


class SQLSpecSyncProvider(_BaseSQLSpecProvider):
    """Synchronous host provider executing SQLSpec driver operations over pinned broker leases and Arrow SHM."""

    __slots__ = ()

    _op_handlers: ClassVar[
        Mapping[str, Callable[[SQLSpecSyncProvider, BrokerRpcRequest, tuple[int, int]], BrokerRpcResponse]]
    ]

    def handle_request(self, request: BrokerRpcRequest) -> BrokerRpcResponse:
        """Execute a synchronous BrokerRpcRequest and return a BrokerRpcResponse."""
        key = (request.slot_idx, request.generation)
        try:
            handler = self._op_handlers.get(request.op)
            if handler is None:
                msg = f"Unsupported BrokerRpcRequest operation: {request.op!r}"
                raise VertebraError(msg)
            return handler(self, request, key)
        except Exception as exc:
            return self._error_response(request, key, exc)

    def handle_raw_frame(self, frame: bytes | bytearray | memoryview) -> bytes:
        """Decode a msgpack or JSON BrokerRpcRequest frame, execute synchronously, and encode the response."""
        req, is_json = self._decode_raw_frame(frame)
        resp = self.handle_request(req)
        return self._encode_raw_response(resp, is_json=is_json)

    def close(self) -> None:
        """Release all leased sessions, close open streams, and unlink remaining Arrow buffers."""
        keys, arrow_items, remaining_streams = self._drain_state_for_close()
        for stream in remaining_streams:
            self._close_stream_handle(stream)
        for key in keys:
            self._release_session(key, in_tx=self._tx_state_for(key, False))
        for name, cursor in arrow_items:
            _unlink_arrow_shm(name, cursor)

    def _op_arrow_release(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Release and unlink an active VTBARROW SHM segment referenced by request."""
        if request.arrow_shm_name:
            self._release_arrow_buffer(request.arrow_shm_name, key=key)
        return self._ok_response(request, in_tx=self._tx_state_for(key, request.in_tx))

    def _op_acquire(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Acquire a lease slot and check out an upstream session."""
        slot_idx, generation = self._acquire_slot(request)
        lease_key = (slot_idx, generation)
        try:
            self._ensure_session(lease_key, request.pool_name)
        except BaseException:
            lease = self._pop_broker_lease(lease_key)
            if lease is not None:
                release_lease(
                    self.broker,
                    lease,
                    slot_idx=lease_key[0],
                    generation=lease_key[1],
                    in_tx=False,
                )
            raise
        return self._ok_response(request, slot_idx=slot_idx, generation=generation, in_tx=False)

    def _op_release(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Release the pinned session and associated resources for key."""
        self._release_session(key, request.in_tx)
        return self._ok_response(request, in_tx=False)

    def _op_commit(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Commit an active transaction on the leased session for key."""
        session = self.get_leased_session(key[0], key[1])
        if session is None:
            msg = f"Cannot commit without an active leased session for slot {key}"
            raise RuntimeError(msg)
        commit_fn = getattr(session, "commit", None)
        if callable(commit_fn):
            commit_fn()
        elif hasattr(session, "execute"):
            session.execute("COMMIT")
        self._clear_tx_state_if_leased(key)
        return self._ok_response(request, in_tx=False)

    def _op_rollback(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Roll back an active transaction and close open streams for key."""
        self._close_lease_streams(key)
        session = self.get_leased_session(key[0], key[1])
        if session is None:
            self._set_tx_state(key, False)
            return self._ok_response(request, in_tx=False)
        self._exec_rollback(session, key)
        return self._ok_response(request, in_tx=False)

    def _op_stream_close(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Close and unregister a specific stream for key."""
        stream = self._remove_stream(key, request.stream_id)
        if stream is not None:
            self._close_stream_handle(stream)
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            stream_id=request.stream_id,
            has_more=False,
        )

    def _op_stream_fetch(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Fetch the next chunk from an active stream, closing on exhaustion or error."""
        if request.chunk_rows < 0:
            msg = "chunk_rows must be greater than 0"
            raise ValueError(msg)
        stream = self._get_stream(key, request.stream_id)
        batch_size = request.chunk_rows if request.chunk_rows > 0 else stream.chunk_rows
        try:
            rows, columns, has_more = self._read_stream_chunk(stream, batch_size)
        except BaseException:
            removed = self._remove_stream(key, request.stream_id)
            if removed is not None:
                self._close_stream_handle(removed)
            raise
        if not has_more:
            removed = self._remove_stream(key, request.stream_id)
            if removed is not None:
                self._close_stream_handle(removed)
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            rows=rows,
            columns=columns,
            rowcount=len(rows),
            stream_id=request.stream_id,
            has_more=has_more,
        )

    def _op_begin(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Begin a transaction on the leased session for key."""
        session = self._ensure_session(key, request.pool_name)
        begin_fn = getattr(session, "begin", None)
        if callable(begin_fn):
            begin_fn()
        elif hasattr(session, "execute") and not getattr(session, "in_transaction", False):
            session.execute("BEGIN")
        self._set_tx_state(key, True)
        return self._ok_response(request, in_tx=True)

    def _op_execute(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute a SQL statement synchronously and return rows, columns, and rowcount."""
        session = self._ensure_session(key, request.pool_name)
        raw_res = self._invoke(session, ("execute",), request.sql, request.params)
        rows, columns, rowcount = self._extract_result(raw_res)
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            rows=rows,
            columns=columns,
            rowcount=rowcount,
        )

    def _op_execute_many(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute a batch DML operation synchronously and return the affected row count."""
        session = self._ensure_session(key, request.pool_name)
        for attr in ("execute_many", "executemany"):
            fn = getattr(session, attr, None)
            if callable(fn):
                res = fn(request.sql, list(request.many_params))
                rowcount = self._extract_many_rowcount(res, len(request.many_params))
                return self._ok_response(request, in_tx=self._tx_state_for(key, request.in_tx), rowcount=rowcount)
        total = 0
        for item in request.many_params:
            res = self._invoke(session, ("execute",), request.sql, item)
            _, _, rc = self._extract_result(res)
            total += rc if rc > 0 else 1
        return self._ok_response(request, in_tx=self._tx_state_for(key, request.in_tx), rowcount=total)

    def _op_select(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute a select query synchronously, spilling to Arrow SHM when thresholds are met."""
        session = self._ensure_session(key, request.pool_name)
        raw_res = self._invoke(session, ("select", "fetch", "execute"), request.sql, request.params)
        rows, columns, _ = self._extract_result(raw_res)
        return self._build_select_response(request, key, rows, columns)

    def _op_select_one(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute select_one synchronously and return the single row."""
        session = self._ensure_session(key, request.pool_name)
        row, columns = self._exec_select_one(session, request.sql, request.params, allow_none=False)
        return self._ok_select_one_response(request, key, row, columns)

    def _op_select_one_or_none(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute select_one_or_none synchronously and return zero or one row."""
        session = self._ensure_session(key, request.pool_name)
        row, columns = self._exec_select_one(session, request.sql, request.params, allow_none=True)
        return self._ok_select_one_response(request, key, row, columns)

    def _op_select_value(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute select_value synchronously and return a scalar value."""
        session = self._ensure_session(key, request.pool_name)
        scalar = self._exec_select_value(session, request.sql, request.params, allow_none=False)
        return self._ok_select_value_response(request, key, scalar)

    def _op_select_value_or_none(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute select_value_or_none synchronously and return an optional scalar value."""
        session = self._ensure_session(key, request.pool_name)
        scalar = self._exec_select_value(session, request.sql, request.params, allow_none=True)
        return self._ok_select_value_response(request, key, scalar)

    def _op_select_to_arrow(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute select_to_arrow synchronously and spill the result table into a VTBARROW ArrowCursor."""
        session = self._ensure_session(key, request.pool_name)
        arrow_fn = getattr(session, "select_to_arrow", None)
        if callable(arrow_fn):
            raw_arrow = self._dispatch_sql(session, arrow_fn, request.sql, request.params)
            cursor = _write_vtbarrow_cursor(raw_arrow)
            shm_name, byte_len, columns, rowcount = self._track_arrow_cursor(cursor, key=key)
        else:
            raw_res = self._invoke(session, ("select", "fetch", "execute"), request.sql, request.params)
            rows, columns, _ = self._extract_result(raw_res)
            cursor = _write_vtbarrow_cursor(rows, columns=columns)
            shm_name, byte_len, tracked_cols, rowcount = self._track_arrow_cursor(cursor, key=key)
            if not columns:
                columns = tracked_cols
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            columns=columns,
            rowcount=rowcount,
            is_arrow_shm=True,
            arrow_shm_name=shm_name,
            arrow_byte_len=byte_len,
        )

    def _op_stream_open(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Validate chunk_rows, open a paged synchronous stream, and return the first chunk."""
        if request.chunk_rows <= 0:
            msg = "chunk_rows must be greater than 0"
            raise ValueError(msg)
        session = self._ensure_session(key, request.pool_name)
        stream_id, rows, columns, has_more = self._exec_stream_open(
            session, key, request.sql, request.params, request.chunk_rows
        )
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            rows=rows,
            columns=columns,
            rowcount=len(rows),
            stream_id=stream_id,
            has_more=has_more,
        )

    def _acquire_slot(self, request: BrokerRpcRequest) -> tuple[int, int]:
        """Acquire a (slot_idx, generation) pair synchronously from broker or internal counter."""
        if request.generation > 0:
            return request.slot_idx, request.generation
        if self.broker is not None:
            lease = acquire_lease(self.broker, request.pool_name, request.worker_pid)
            slot_idx, generation = extract_lease_coords(lease, next_generation=self._allocate_generation)
            self._record_broker_lease((slot_idx, generation), lease)
            return slot_idx, generation
        return request.slot_idx, self._allocate_generation()

    def _ensure_session(self, key: tuple[int, int], pool_name: str) -> Any:
        """Return the existing leased session for key or checkout a new session synchronously."""
        existing = self.get_leased_session(key[0], key[1])
        if existing is not None:
            return existing

        upstream = self._resolve_upstream(pool_name)
        candidate = (
            upstream.provide_session()
            if hasattr(upstream, "provide_session")
            else (upstream() if callable(upstream) else upstream)
        )
        ctx_mgr = None
        enter_fn = getattr(candidate, "__enter__", None)
        if callable(enter_fn) and candidate is not upstream:
            ctx_mgr = candidate
            session = enter_fn()
        else:
            session = candidate

        self._record_leased_session(key, session, ctx_mgr)
        return session

    def _release_arrow_buffer(self, shm_name: str, key: tuple[int, int] | None = None) -> None:
        """Release and unlink an active VTBARROW SHM cursor synchronously."""
        if not shm_name:
            return
        cursor = self._detach_arrow_buffer(shm_name, key=key)
        _unlink_arrow_shm(shm_name, cursor)

    def _release_lease_arrow_buffers(self, key: tuple[int, int]) -> None:
        """Synchronously release and unlink every VTBARROW SHM segment tied to a lease."""
        for shm_name, cursor in self._pop_lease_arrow_items(key):
            _unlink_arrow_shm(shm_name, cursor)

    def _release_session(self, key: tuple[int, int], in_tx: bool) -> None:
        """Release a pinned session synchronously, quarantining on rollback or context-exit error."""
        self._close_lease_streams(key)
        self._release_lease_arrow_buffers(key)
        session, ctx_mgr, was_in_tx, lease = self._pop_leased_session(key, in_tx)

        cleanup_exc: BaseException | None = None
        try:
            if session is not None and was_in_tx:
                self._exec_rollback(session, key)
        except BaseException as exc:
            cleanup_exc = exc
        finally:
            if ctx_mgr is not None and hasattr(ctx_mgr, "__exit__"):
                try:
                    ctx_mgr.__exit__(None, None, None)
                except BaseException as exit_exc:
                    if cleanup_exc is None:
                        cleanup_exc = exit_exc

        if cleanup_exc is not None:
            try:
                quarantine_lease(self.broker, lease, key=key)
            except BaseException as quarantine_exc:
                if isinstance(cleanup_exc, Exception) and isinstance(quarantine_exc, Exception):
                    msg = (
                        f"quarantine failed ({type(quarantine_exc).__name__}: {quarantine_exc}) "
                        f"after cleanup error: {cleanup_exc}"
                    )
                    raise RuntimeError(msg) from cleanup_exc
                raise
            self._raise_cleanup_error(key, cleanup_exc)

        if lease is not None:
            release_lease(self.broker, lease, slot_idx=key[0], generation=key[1], in_tx=False)

    def _exec_rollback(self, session: Any, key: tuple[int, int]) -> None:
        """Roll back an active transaction on session synchronously and clear transaction state."""
        self._close_lease_streams(key)
        rollback_fn = getattr(session, "rollback", None)
        if callable(rollback_fn):
            rollback_fn()
        elif hasattr(session, "execute"):
            session.execute("ROLLBACK")
        self._clear_tx_state_if_leased(key)

    def _exec_select_one(
        self,
        session: Any,
        sql: str,
        params: Any,
        *,
        allow_none: bool,
    ) -> tuple[dict[str, Any] | None, list[str]]:
        """Execute select_one or select_one_or_none synchronously."""
        method_name = "select_one_or_none" if allow_none else "select_one"
        direct_fn = getattr(session, method_name, None)
        if callable(direct_fn):
            res = self._dispatch_sql(session, direct_fn, sql, params)
            return self._finalize_direct_select_one(res, allow_none=allow_none)
        raw_res = self._invoke(session, ("select", "fetch", "execute"), sql, params)
        rows, columns, _ = self._extract_result(raw_res)
        return self._finalize_rows_select_one(rows, columns, allow_none=allow_none)

    def _exec_select_value(
        self,
        session: Any,
        sql: str,
        params: Any,
        *,
        allow_none: bool = False,
    ) -> Any:
        """Execute select_value or select_value_or_none synchronously and return a scalar value."""
        attrs = ("select_value_or_none",) if allow_none else ("select_value", "fetch_val")
        for attr in attrs:
            fn = getattr(session, attr, None)
            if callable(fn):
                return self._dispatch_sql(session, fn, sql, params)
        raw_res = self._invoke(session, ("select", "fetch", "execute"), sql, params)
        rows, _, _ = self._extract_result(raw_res)
        return self._finalize_rows_select_value(rows, allow_none=allow_none)

    def _build_select_response(
        self,
        request: BrokerRpcRequest,
        key: tuple[int, int],
        rows: list[dict[str, Any] | list[Any]],
        columns: list[str],
    ) -> BrokerRpcResponse:
        """Construct a BrokerRpcResponse for select, spilling to a VTBARROW ArrowCursor when thresholds are met."""
        in_tx = self._tx_state_for(key, request.in_tx)
        row_count = len(rows)
        if rows and self._should_spill_select(rows):
            cursor = _write_vtbarrow_cursor(rows, columns=columns)
            return self._build_spilled_select_response(request, in_tx, columns, row_count, cursor, key=key)
        return self._ok_response(request, in_tx=in_tx, rows=rows, columns=columns, rowcount=row_count)

    def _dispatch_sql(self, session: Any, fn: Any, sql: str, params: Any) -> Any:
        """Dispatch synchronous SQL execution across parameter forms."""
        args, fallback_single = self._prepare_sql_args(session, sql, params)
        if fallback_single:
            try:
                return fn(*args)
            except TypeError:
                return fn(sql, params)
        return fn(*args)

    def _dispatch_select_stream(
        self,
        session: Any,
        select_stream_fn: Any,
        sql: str,
        params: Any,
        chunk_rows: int,
    ) -> Any:
        """Dispatch synchronous session.select_stream with chunk_size when supported."""

        def _call_with_chunk_size(*call_args: Any) -> Any:
            try:
                return select_stream_fn(*call_args, chunk_size=chunk_rows)
            except TypeError as exc:
                if "chunk_size" in str(exc):
                    return select_stream_fn(*call_args)
                raise

        return self._dispatch_sql(session, _call_with_chunk_size, sql, params)

    def _invoke(self, session: Any, method_names: tuple[str, ...], sql: str, params: Any) -> Any:
        """Invoke the first available method in method_names on session synchronously."""
        for name in method_names:
            fn = getattr(session, name, None)
            if callable(fn):
                return self._dispatch_sql(session, fn, sql, params)
        msg = f"Upstream session {type(session).__name__!r} does not implement any of {method_names}"
        raise AttributeError(msg)

    @staticmethod
    def _close_stream_handle(stream: _ProviderStream) -> None:
        """Close underlying stream or cursor handles synchronously without raising."""
        stream.closed = True
        for handle in (stream.stream_obj, stream.cursor):
            if handle is None:
                continue
            close_fn = getattr(handle, "close", None)
            if callable(close_fn):
                with contextlib.suppress(Exception):
                    close_fn()

    def _close_lease_streams(self, lease_key: tuple[int, int]) -> None:
        """Close and remove every active stream registered for lease_key synchronously."""
        for stream in self._pop_lease_streams(lease_key):
            self._close_stream_handle(stream)

    def _read_stream_chunk(
        self,
        stream: _ProviderStream,
        batch_size: int,
    ) -> tuple[list[dict[str, Any] | list[Any]], list[str], bool]:
        """Read the next batch_size chunk from an open synchronous stream."""
        if stream.kind == "buffered":
            return self._read_buffered_stream_chunk(stream, batch_size)
        if stream.kind == "cursor":
            fetched = stream.cursor.fetchmany(batch_size)
            return self._coerce_cursor_rows(stream, fetched, batch_size)
        raw_rows, exhausted = _consume_sync_iterator_chunk(stream.iterator, batch_size)
        return self._finalize_stream_rows(stream, raw_rows, exhausted=exhausted, batch_size=batch_size)

    def _prime_stream(
        self,
        stream: _ProviderStream,
        chunk_rows: int,
    ) -> tuple[str, list[dict[str, Any] | list[Any]], list[str], bool]:
        """Read the initial chunk from a newly opened synchronous stream and register or close it."""
        try:
            rows, columns, has_more = self._read_stream_chunk(stream, chunk_rows)
        except BaseException:
            self._close_stream_handle(stream)
            raise
        if has_more:
            self._register_stream(stream)
        else:
            self._close_stream_handle(stream)
        return stream.stream_id, rows, columns, has_more

    def _exec_stream_open(
        self,
        session: Any,
        key: tuple[int, int],
        sql: str,
        params: Any,
        chunk_rows: int,
    ) -> tuple[str, list[dict[str, Any] | list[Any]], list[str], bool]:
        """Open a paged synchronous row stream or native cursor and return the first chunk."""
        stream_id = self._allocate_stream_id()
        select_stream_fn = getattr(session, "select_stream", None)
        if callable(select_stream_fn):
            stream_obj = self._dispatch_select_stream(session, select_stream_fn, sql, params, chunk_rows)
            stream = _ProviderStream(
                stream_id=stream_id,
                lease_key=key,
                chunk_rows=chunk_rows,
                kind="stream",
                stream_obj=stream_obj,
                iterator=iter(stream_obj),
            )
            return self._prime_stream(stream, chunk_rows)

        cursor_fn = getattr(session, "cursor", None)
        if callable(cursor_fn):
            cur: Any = cursor_fn()
            stream = _ProviderStream(
                stream_id=stream_id, lease_key=key, chunk_rows=chunk_rows, kind="cursor", cursor=cur
            )
            try:
                exec_res = self._dispatch_sql(cur, cur.execute, sql, params)
                if exec_res is not None and hasattr(exec_res, "fetchmany"):
                    stream.cursor = exec_res
            except BaseException:
                self._close_stream_handle(stream)
                raise
            return self._prime_stream(stream, chunk_rows)

        raw_res = self._invoke(session, ("select", "fetch", "execute"), sql, params)
        if hasattr(raw_res, "fetchmany") and callable(raw_res.fetchmany):
            stream = _ProviderStream(
                stream_id=stream_id, lease_key=key, chunk_rows=chunk_rows, kind="cursor", cursor=raw_res
            )
            return self._prime_stream(stream, chunk_rows)

        all_rows, columns, _ = self._extract_result(raw_res)
        stream = _ProviderStream(
            stream_id=stream_id,
            lease_key=key,
            chunk_rows=chunk_rows,
            kind="buffered",
            columns=columns,
            rows_buffer=all_rows,
        )
        return self._prime_stream(stream, chunk_rows)

    def _extract_result(
        self,
        raw_res: Any,
    ) -> tuple[list[dict[str, Any] | list[Any]], list[str], int]:
        """Extract normalized (rows, columns, rowcount) synchronously from a driver result."""
        if raw_res is None:
            return [], [], 0
        if isinstance(raw_res, int) and not isinstance(raw_res, bool):
            return [], [], raw_res
        fetchall_fn = getattr(raw_res, "fetchall", None)
        if callable(fetchall_fn):
            desc: Any = getattr(raw_res, "description", None)
            if desc is not None:
                columns = [str(col[0]) for col in cast("Iterable[Any]", desc)]
                fetched: Any = fetchall_fn()
                rows: list[dict[str, Any] | list[Any]] = [
                    self._coerce_single_row(row, columns) for row in cast("Iterable[Any]", fetched)
                ]
                return rows, columns, len(rows)
            rc = getattr(raw_res, "rowcount", 0)
            return [], [], max(0, int(rc)) if isinstance(rc, int) else 0
        return self._normalize_collection_result(raw_res)


class SQLSpecAsyncProvider(_BaseSQLSpecProvider):
    """Asynchronous host provider executing SQLSpec driver operations over pinned broker leases and Arrow SHM."""

    __slots__ = ()

    _op_handlers: ClassVar[
        Mapping[str, Callable[[SQLSpecAsyncProvider, BrokerRpcRequest, tuple[int, int]], Awaitable[BrokerRpcResponse]]]
    ]

    async def handle_request(self, request: BrokerRpcRequest) -> BrokerRpcResponse:
        """Execute an asynchronous BrokerRpcRequest without event-loop thread blocking."""
        key = (request.slot_idx, request.generation)
        try:
            handler = self._op_handlers.get(request.op)
            if handler is None:
                msg = f"Unsupported BrokerRpcRequest operation: {request.op!r}"
                raise VertebraError(msg)
            return await handler(self, request, key)
        except Exception as exc:
            return self._error_response(request, key, exc)

    async def handle_raw_frame(self, frame: bytes | bytearray | memoryview) -> bytes:
        """Decode a msgpack or JSON BrokerRpcRequest frame, execute asynchronously, and encode the response."""
        req, is_json = self._decode_raw_frame(frame)
        resp = await self.handle_request(req)
        return self._encode_raw_response(resp, is_json=is_json)

    async def close(self) -> None:
        """Asynchronously release all leased sessions, close open streams, and unlink Arrow buffers."""
        keys, arrow_items, remaining_streams = self._drain_state_for_close()
        for stream in remaining_streams:
            await self._close_stream_handle(stream)
        for key in keys:
            await self._release_session(key, in_tx=self._tx_state_for(key, False))
        for name, cursor in arrow_items:
            await SyncPool.default().submit_async(_unlink_arrow_shm, name, cursor)

    async def _op_arrow_release(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Release and unlink an active VTBARROW SHM segment referenced by request."""
        if request.arrow_shm_name:
            await self._release_arrow_buffer(request.arrow_shm_name, key=key)
        return self._ok_response(request, in_tx=self._tx_state_for(key, request.in_tx))

    async def _op_acquire(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Acquire a lease slot and check out an upstream session asynchronously."""
        slot_idx, generation = await self._acquire_slot(request)
        lease_key = (slot_idx, generation)
        try:
            await self._ensure_session(lease_key, request.pool_name)
        except BaseException:
            lease = self._pop_broker_lease(lease_key)
            if lease is not None:
                await release_lease_async(
                    self.broker,
                    lease,
                    slot_idx=lease_key[0],
                    generation=lease_key[1],
                    in_tx=False,
                )
            raise
        return self._ok_response(request, slot_idx=slot_idx, generation=generation, in_tx=False)

    async def _op_release(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Release the pinned session and associated resources for key asynchronously."""
        await self._release_session(key, request.in_tx)
        return self._ok_response(request, in_tx=False)

    async def _op_commit(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Commit an active transaction on the leased session for key asynchronously."""
        session = self.get_leased_session(key[0], key[1])
        if session is None:
            msg = f"Cannot commit without an active leased session for slot {key}"
            raise RuntimeError(msg)
        commit_fn = getattr(session, "commit", None)
        if callable(commit_fn):
            res = commit_fn()
            if isinstance(res, Awaitable):
                await res
        elif hasattr(session, "execute"):
            res = session.execute("COMMIT")
            if isinstance(res, Awaitable):
                await res
        self._clear_tx_state_if_leased(key)
        return self._ok_response(request, in_tx=False)

    async def _op_rollback(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Roll back an active transaction and close open streams for key asynchronously."""
        await self._close_lease_streams(key)
        session = self.get_leased_session(key[0], key[1])
        if session is None:
            self._set_tx_state(key, False)
            return self._ok_response(request, in_tx=False)
        await self._exec_rollback(session, key)
        return self._ok_response(request, in_tx=False)

    async def _op_stream_close(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Close and unregister a specific stream for key asynchronously."""
        stream = self._remove_stream(key, request.stream_id)
        if stream is not None:
            await self._close_stream_handle(stream)
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            stream_id=request.stream_id,
            has_more=False,
        )

    async def _op_stream_fetch(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Fetch the next chunk from an active stream asynchronously, closing on exhaustion or error."""
        if request.chunk_rows < 0:
            msg = "chunk_rows must be greater than 0"
            raise ValueError(msg)
        stream = self._get_stream(key, request.stream_id)
        batch_size = request.chunk_rows if request.chunk_rows > 0 else stream.chunk_rows
        try:
            rows, columns, has_more = await self._read_stream_chunk(stream, batch_size)
        except BaseException:
            removed = self._remove_stream(key, request.stream_id)
            if removed is not None:
                await self._close_stream_handle(removed)
            raise
        if not has_more:
            removed = self._remove_stream(key, request.stream_id)
            if removed is not None:
                await self._close_stream_handle(removed)
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            rows=rows,
            columns=columns,
            rowcount=len(rows),
            stream_id=request.stream_id,
            has_more=has_more,
        )

    async def _op_begin(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Begin a transaction on the leased session for key asynchronously."""
        session = await self._ensure_session(key, request.pool_name)
        begin_fn = getattr(session, "begin", None)
        if callable(begin_fn):
            res = begin_fn()
            if isinstance(res, Awaitable):
                await res
        elif hasattr(session, "execute") and not getattr(session, "in_transaction", False):
            res = session.execute("BEGIN")
            if isinstance(res, Awaitable):
                await res
        self._set_tx_state(key, True)
        return self._ok_response(request, in_tx=True)

    async def _op_execute(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute a SQL statement asynchronously and return rows, columns, and rowcount."""
        session = await self._ensure_session(key, request.pool_name)
        raw_res = await self._invoke(session, ("execute",), request.sql, request.params)
        rows, columns, rowcount = await self._extract_result(raw_res)
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            rows=rows,
            columns=columns,
            rowcount=rowcount,
        )

    async def _op_execute_many(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute a batch DML operation asynchronously and return the affected row count."""
        session = await self._ensure_session(key, request.pool_name)
        for attr in ("execute_many", "executemany"):
            fn = getattr(session, attr, None)
            if callable(fn):
                res = fn(request.sql, list(request.many_params))
                if isinstance(res, Awaitable):
                    res = await res
                rowcount = self._extract_many_rowcount(res, len(request.many_params))
                return self._ok_response(request, in_tx=self._tx_state_for(key, request.in_tx), rowcount=rowcount)
        total = 0
        for item in request.many_params:
            res = await self._invoke(session, ("execute",), request.sql, item)
            _, _, rc = await self._extract_result(res)
            total += rc if rc > 0 else 1
        return self._ok_response(request, in_tx=self._tx_state_for(key, request.in_tx), rowcount=total)

    async def _op_select(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute a select query asynchronously, offloading Arrow SHM spills when thresholds are met."""
        session = await self._ensure_session(key, request.pool_name)
        raw_res = await self._invoke(session, ("select", "fetch", "execute"), request.sql, request.params)
        rows, columns, _ = await self._extract_result(raw_res)
        return await self._build_select_response(request, key, rows, columns)

    async def _op_select_one(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute select_one asynchronously and return the single row."""
        session = await self._ensure_session(key, request.pool_name)
        row, columns = await self._exec_select_one(session, request.sql, request.params, allow_none=False)
        return self._ok_select_one_response(request, key, row, columns)

    async def _op_select_one_or_none(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute select_one_or_none asynchronously and return zero or one row."""
        session = await self._ensure_session(key, request.pool_name)
        row, columns = await self._exec_select_one(session, request.sql, request.params, allow_none=True)
        return self._ok_select_one_response(request, key, row, columns)

    async def _op_select_value(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute select_value asynchronously and return a scalar value."""
        session = await self._ensure_session(key, request.pool_name)
        scalar = await self._exec_select_value(session, request.sql, request.params, allow_none=False)
        return self._ok_select_value_response(request, key, scalar)

    async def _op_select_value_or_none(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute select_value_or_none asynchronously and return an optional scalar value."""
        session = await self._ensure_session(key, request.pool_name)
        scalar = await self._exec_select_value(session, request.sql, request.params, allow_none=True)
        return self._ok_select_value_response(request, key, scalar)

    async def _op_select_to_arrow(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Execute select_to_arrow asynchronously and spill the result table into a VTBARROW ArrowCursor."""
        session = await self._ensure_session(key, request.pool_name)
        arrow_fn = getattr(session, "select_to_arrow", None)
        if callable(arrow_fn):
            raw_arrow = await self._dispatch_sql(session, arrow_fn, request.sql, request.params)
            cursor = await SyncPool.default().submit_async(_write_vtbarrow_cursor, raw_arrow)
            shm_name, byte_len, columns, rowcount = self._track_arrow_cursor(cursor, key=key)
        else:
            raw_res = await self._invoke(session, ("select", "fetch", "execute"), request.sql, request.params)
            rows, columns, _ = await self._extract_result(raw_res)
            cursor = await SyncPool.default().submit_async(_write_vtbarrow_cursor, rows, columns=columns)
            shm_name, byte_len, tracked_cols, rowcount = self._track_arrow_cursor(cursor, key=key)
            if not columns:
                columns = tracked_cols
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            columns=columns,
            rowcount=rowcount,
            is_arrow_shm=True,
            arrow_shm_name=shm_name,
            arrow_byte_len=byte_len,
        )

    async def _op_stream_open(self, request: BrokerRpcRequest, key: tuple[int, int]) -> BrokerRpcResponse:
        """Validate chunk_rows, open a paged asynchronous stream, and return the first chunk."""
        if request.chunk_rows <= 0:
            msg = "chunk_rows must be greater than 0"
            raise ValueError(msg)
        session = await self._ensure_session(key, request.pool_name)
        stream_id, rows, columns, has_more = await self._exec_stream_open(
            session, key, request.sql, request.params, request.chunk_rows
        )
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            rows=rows,
            columns=columns,
            rowcount=len(rows),
            stream_id=stream_id,
            has_more=has_more,
        )

    async def _acquire_slot(self, request: BrokerRpcRequest) -> tuple[int, int]:
        """Acquire a (slot_idx, generation) pair asynchronously from broker or internal counter."""
        if request.generation > 0:
            return request.slot_idx, request.generation
        if self.broker is not None:
            lease = await acquire_lease_async(self.broker, request.pool_name, request.worker_pid)
            slot_idx, generation = extract_lease_coords(lease, next_generation=self._allocate_generation)
            self._record_broker_lease((slot_idx, generation), lease)
            return slot_idx, generation
        return request.slot_idx, self._allocate_generation()

    async def _ensure_session(self, key: tuple[int, int], pool_name: str) -> Any:
        """Return the existing leased session for key or checkout a new session asynchronously."""
        existing = self.get_leased_session(key[0], key[1])
        if existing is not None:
            return existing

        upstream = self._resolve_upstream(pool_name)
        if hasattr(upstream, "provide_session"):
            candidate = upstream.provide_session()
        elif callable(upstream):
            candidate = upstream()
        else:
            candidate = upstream

        if isinstance(candidate, Awaitable):
            candidate = await candidate

        ctx_mgr = None
        aenter_fn = getattr(candidate, "__aenter__", None)
        enter_fn = getattr(candidate, "__enter__", None)
        if callable(aenter_fn) and candidate is not upstream:
            ctx_mgr = candidate
            session = await cast("Awaitable[Any]", aenter_fn())
        elif callable(enter_fn) and candidate is not upstream:
            ctx_mgr = candidate
            session = await SyncPool.default().submit_async(cast("Callable[[], Any]", enter_fn))
        else:
            session = candidate

        self._record_leased_session(key, session, ctx_mgr)
        return session

    async def _release_arrow_buffer(self, shm_name: str, key: tuple[int, int] | None = None) -> None:
        """Release and unlink an active VTBARROW SHM cursor asynchronously."""
        if not shm_name:
            return
        cursor = self._detach_arrow_buffer(shm_name, key=key)
        await SyncPool.default().submit_async(_unlink_arrow_shm, shm_name, cursor)

    async def _release_lease_arrow_buffers(self, key: tuple[int, int]) -> None:
        """Asynchronously release and unlink every VTBARROW SHM segment tied to a lease."""
        items = self._pop_lease_arrow_items(key)
        for shm_name, cursor in items:
            await SyncPool.default().submit_async(_unlink_arrow_shm, shm_name, cursor)

    async def _release_session(self, key: tuple[int, int], in_tx: bool) -> None:
        """Release a pinned session asynchronously, quarantining on rollback or context-exit error."""
        await self._close_lease_streams(key)
        await self._release_lease_arrow_buffers(key)
        session, ctx_mgr, was_in_tx, lease = self._pop_leased_session(key, in_tx)

        cleanup_exc: BaseException | None = None
        try:
            if session is not None and was_in_tx:
                await self._exec_rollback(session, key)
        except BaseException as exc:
            cleanup_exc = exc
        finally:
            if ctx_mgr is not None:
                try:
                    if hasattr(ctx_mgr, "__aexit__"):
                        await ctx_mgr.__aexit__(None, None, None)
                    elif hasattr(ctx_mgr, "__exit__"):
                        await SyncPool.default().submit_async(ctx_mgr.__exit__, None, None, None)
                except BaseException as exit_exc:
                    if cleanup_exc is None:
                        cleanup_exc = exit_exc

        if cleanup_exc is not None:
            try:
                await quarantine_lease_async(self.broker, lease, key=key)
            except BaseException as quarantine_exc:
                if isinstance(cleanup_exc, Exception) and isinstance(quarantine_exc, Exception):
                    msg = (
                        f"quarantine failed ({type(quarantine_exc).__name__}: {quarantine_exc}) "
                        f"after cleanup error: {cleanup_exc}"
                    )
                    raise RuntimeError(msg) from cleanup_exc
                raise
            self._raise_cleanup_error(key, cleanup_exc)

        if lease is not None:
            await release_lease_async(self.broker, lease, slot_idx=key[0], generation=key[1], in_tx=False)

    async def _exec_rollback(self, session: Any, key: tuple[int, int]) -> None:
        """Roll back an active transaction on session asynchronously and clear transaction state."""
        await self._close_lease_streams(key)
        rollback_fn = getattr(session, "rollback", None)
        if callable(rollback_fn):
            res = rollback_fn()
            if isinstance(res, Awaitable):
                await res
        elif hasattr(session, "execute"):
            res = session.execute("ROLLBACK")
            if isinstance(res, Awaitable):
                await res
        self._clear_tx_state_if_leased(key)

    async def _exec_select_one(
        self,
        session: Any,
        sql: str,
        params: Any,
        *,
        allow_none: bool,
    ) -> tuple[dict[str, Any] | None, list[str]]:
        """Execute select_one or select_one_or_none asynchronously."""
        method_name = "select_one_or_none" if allow_none else "select_one"
        direct_fn = getattr(session, method_name, None)
        if callable(direct_fn):
            res = await self._dispatch_sql(session, direct_fn, sql, params)
            return self._finalize_direct_select_one(res, allow_none=allow_none)
        raw_res = await self._invoke(session, ("select", "fetch", "execute"), sql, params)
        rows, columns, _ = await self._extract_result(raw_res)
        return self._finalize_rows_select_one(rows, columns, allow_none=allow_none)

    async def _exec_select_value(
        self,
        session: Any,
        sql: str,
        params: Any,
        *,
        allow_none: bool = False,
    ) -> Any:
        """Execute select_value or select_value_or_none asynchronously and return a scalar value."""
        attrs = ("select_value_or_none",) if allow_none else ("select_value", "fetch_val")
        for attr in attrs:
            fn = getattr(session, attr, None)
            if callable(fn):
                return await self._dispatch_sql(session, fn, sql, params)
        raw_res = await self._invoke(session, ("select", "fetch", "execute"), sql, params)
        rows, _, _ = await self._extract_result(raw_res)
        return self._finalize_rows_select_value(rows, allow_none=allow_none)

    async def _build_select_response(
        self,
        request: BrokerRpcRequest,
        key: tuple[int, int],
        rows: list[dict[str, Any] | list[Any]],
        columns: list[str],
    ) -> BrokerRpcResponse:
        """Construct a select BrokerRpcResponse inline when small, offloading only VTBARROW Arrow spills."""
        in_tx = self._tx_state_for(key, request.in_tx)
        row_count = len(rows)
        if rows and self._should_spill_select(rows):
            cursor = await SyncPool.default().submit_async(_write_vtbarrow_cursor, rows, columns=columns)
            return self._build_spilled_select_response(request, in_tx, columns, row_count, cursor, key=key)
        return self._ok_response(request, in_tx=in_tx, rows=rows, columns=columns, rowcount=row_count)

    async def _dispatch_sql(self, session: Any, fn: Any, sql: str, params: Any) -> Any:
        """Dispatch asynchronous SQL execution across parameter forms and await awaitable results."""
        args, fallback_single = self._prepare_sql_args(session, sql, params)
        if fallback_single:
            try:
                res = fn(*args)
            except TypeError:
                res = fn(sql, params)
        else:
            res = fn(*args)
        if isinstance(res, Awaitable):
            return await res
        return res

    async def _dispatch_select_stream(
        self,
        session: Any,
        select_stream_fn: Any,
        sql: str,
        params: Any,
        chunk_rows: int,
    ) -> Any:
        """Dispatch asynchronous session.select_stream with chunk_size when supported."""

        def _call_with_chunk_size(*call_args: Any) -> Any:
            try:
                return select_stream_fn(*call_args, chunk_size=chunk_rows)
            except TypeError as exc:
                if "chunk_size" in str(exc):
                    return select_stream_fn(*call_args)
                raise

        return await self._dispatch_sql(session, _call_with_chunk_size, sql, params)

    async def _invoke(self, session: Any, method_names: tuple[str, ...], sql: str, params: Any) -> Any:
        """Invoke the first available method in method_names on session asynchronously."""
        for name in method_names:
            fn = getattr(session, name, None)
            if callable(fn):
                return await self._dispatch_sql(session, fn, sql, params)
        msg = f"Upstream session {type(session).__name__!r} does not implement any of {method_names}"
        raise AttributeError(msg)

    @staticmethod
    async def _close_stream_handle(stream: _ProviderStream) -> None:
        """Close underlying stream or cursor handles asynchronously without raising."""
        stream.closed = True
        for handle in (stream.stream_obj, stream.cursor):
            if handle is None:
                continue
            aclose_fn = getattr(handle, "aclose", None)
            if callable(aclose_fn):
                with contextlib.suppress(Exception):
                    res = aclose_fn()
                    if isinstance(res, Awaitable):
                        await res
                continue
            close_fn = getattr(handle, "close", None)
            if callable(close_fn):
                with contextlib.suppress(Exception):
                    res = close_fn()
                    if isinstance(res, Awaitable):
                        await res

    async def _close_lease_streams(self, lease_key: tuple[int, int]) -> None:
        """Close and remove every active stream registered for lease_key asynchronously."""
        for stream in self._pop_lease_streams(lease_key):
            await self._close_stream_handle(stream)

    async def _read_stream_chunk(
        self,
        stream: _ProviderStream,
        batch_size: int,
    ) -> tuple[list[dict[str, Any] | list[Any]], list[str], bool]:
        """Read the next batch_size chunk from an open asynchronous stream."""
        if stream.kind == "buffered":
            return self._read_buffered_stream_chunk(stream, batch_size)
        if stream.kind == "cursor":
            fetched = stream.cursor.fetchmany(batch_size)
            if isinstance(fetched, Awaitable):
                fetched = await fetched
            return self._coerce_cursor_rows(stream, fetched, batch_size)
        if hasattr(stream.iterator, "__anext__"):
            raw_rows: list[Any] = []
            exhausted = False
            for _ in range(batch_size):
                try:
                    raw_rows.append(await stream.iterator.__anext__())
                except StopAsyncIteration:
                    exhausted = True
                    break
        else:
            raw_rows, exhausted = await SyncPool.default().submit_async(
                _consume_sync_iterator_chunk, stream.iterator, batch_size
            )
        return self._finalize_stream_rows(stream, raw_rows, exhausted=exhausted, batch_size=batch_size)

    async def _prime_stream(
        self,
        stream: _ProviderStream,
        chunk_rows: int,
    ) -> tuple[str, list[dict[str, Any] | list[Any]], list[str], bool]:
        """Read the initial chunk from a newly opened asynchronous stream and register or close it."""
        try:
            rows, columns, has_more = await self._read_stream_chunk(stream, chunk_rows)
        except BaseException:
            await self._close_stream_handle(stream)
            raise
        if has_more:
            self._register_stream(stream)
        else:
            await self._close_stream_handle(stream)
        return stream.stream_id, rows, columns, has_more

    async def _exec_stream_open(
        self,
        session: Any,
        key: tuple[int, int],
        sql: str,
        params: Any,
        chunk_rows: int,
    ) -> tuple[str, list[dict[str, Any] | list[Any]], list[str], bool]:
        """Open a paged asynchronous row stream or native cursor and return the first chunk."""
        stream_id = self._allocate_stream_id()
        select_stream_fn = getattr(session, "select_stream", None)
        if callable(select_stream_fn):
            stream_obj = await self._dispatch_select_stream(session, select_stream_fn, sql, params, chunk_rows)
            iterator = stream_obj.__aiter__() if hasattr(stream_obj, "__aiter__") else iter(stream_obj)
            stream = _ProviderStream(
                stream_id=stream_id,
                lease_key=key,
                chunk_rows=chunk_rows,
                kind="stream",
                stream_obj=stream_obj,
                iterator=iterator,
            )
            return await self._prime_stream(stream, chunk_rows)

        cursor_fn = getattr(session, "cursor", None)
        if callable(cursor_fn):
            cur: Any = cursor_fn()
            if isinstance(cur, Awaitable):
                cur = await cur
            stream = _ProviderStream(
                stream_id=stream_id, lease_key=key, chunk_rows=chunk_rows, kind="cursor", cursor=cur
            )
            try:
                exec_res = await self._dispatch_sql(cur, cur.execute, sql, params)
                if exec_res is not None and hasattr(exec_res, "fetchmany"):
                    stream.cursor = exec_res
            except BaseException:
                await self._close_stream_handle(stream)
                raise
            return await self._prime_stream(stream, chunk_rows)

        raw_res = await self._invoke(session, ("select", "fetch", "execute"), sql, params)
        if hasattr(raw_res, "fetchmany") and callable(raw_res.fetchmany):
            stream = _ProviderStream(
                stream_id=stream_id, lease_key=key, chunk_rows=chunk_rows, kind="cursor", cursor=raw_res
            )
            return await self._prime_stream(stream, chunk_rows)

        all_rows, columns, _ = await self._extract_result(raw_res)
        stream = _ProviderStream(
            stream_id=stream_id,
            lease_key=key,
            chunk_rows=chunk_rows,
            kind="buffered",
            columns=columns,
            rows_buffer=all_rows,
        )
        return await self._prime_stream(stream, chunk_rows)

    async def _extract_result(
        self,
        raw_res: Any,
    ) -> tuple[list[dict[str, Any] | list[Any]], list[str], int]:
        """Extract normalized (rows, columns, rowcount) asynchronously from a driver result."""
        if raw_res is None:
            return [], [], 0
        if isinstance(raw_res, int) and not isinstance(raw_res, bool):
            return [], [], raw_res
        fetchall_fn = getattr(raw_res, "fetchall", None)
        if callable(fetchall_fn):
            desc: Any = getattr(raw_res, "description", None)
            if desc is not None:
                columns = [str(col[0]) for col in cast("Iterable[Any]", desc)]
                fetched: Any = fetchall_fn()
                if isinstance(fetched, Awaitable):
                    fetched = await fetched
                rows: list[dict[str, Any] | list[Any]] = [
                    self._coerce_single_row(row, columns) for row in cast("Iterable[Any]", fetched)
                ]
                return rows, columns, len(rows)
            rc = getattr(raw_res, "rowcount", 0)
            return [], [], max(0, int(rc)) if isinstance(rc, int) else 0
        return self._normalize_collection_result(raw_res)


class _ProviderStream:
    """Active paged stream state held by SQLSpecSyncProvider or SQLSpecAsyncProvider."""

    __slots__ = (
        "chunk_rows",
        "closed",
        "columns",
        "cursor",
        "iterator",
        "kind",
        "lease_key",
        "rows_buffer",
        "rows_offset",
        "stream_id",
        "stream_obj",
    )

    def __init__(
        self,
        *,
        stream_id: str,
        lease_key: tuple[int, int],
        chunk_rows: int,
        kind: str,
        columns: list[str] | None = None,
        stream_obj: Any = None,
        iterator: Any = None,
        cursor: Any = None,
        rows_buffer: list[dict[str, Any] | list[Any]] | None = None,
    ) -> None:
        """Initialize stream state for an open provider cursor or row iterator."""
        self.stream_id = stream_id
        self.lease_key = lease_key
        self.chunk_rows = chunk_rows
        self.kind = kind
        self.columns: list[str] = list(columns) if columns else []
        self.stream_obj = stream_obj
        self.iterator = iterator
        self.cursor = cursor
        self.rows_buffer: list[dict[str, Any] | list[Any]] = rows_buffer if rows_buffer is not None else []
        self.rows_offset: int = 0
        self.closed: bool = False


def _consume_sync_iterator_chunk(iterator: Any, batch_size: int) -> tuple[list[Any], bool]:
    """Pull up to batch_size items from a synchronous iterator and report exhaustion."""
    raw_rows: list[Any] = []
    exhausted = False
    for _ in range(batch_size):
        try:
            raw_rows.append(next(iterator))
        except StopIteration:
            exhausted = True
            break
    return raw_rows, exhausted


def _coerce_dict_rows(
    data: Any,
    columns: Sequence[str] | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Coerce tabular objects or sequences into normalized (dict_rows, column_names)."""
    if isinstance(data, ArrowCursor):
        py_rows = data.to_pylist()
        cols = list(data._columns) if data._columns else list(columns or ())
        if not cols and py_rows:
            cols = list(py_rows[0].keys())
        return py_rows, cols
    to_pylist_fn = getattr(data, "to_pylist", None)
    if callable(to_pylist_fn):
        py_rows = list(cast("Iterable[Any]", to_pylist_fn()))
        raw_cols = getattr(data, "column_names", getattr(data, "columns", columns))
        cols = [str(c) for c in raw_cols] if isinstance(raw_cols, (list, tuple)) else []
        if not cols and py_rows and isinstance(py_rows[0], dict):
            cols = list(py_rows[0].keys())
        return [dict(r) for r in py_rows], cols
    for arrow_attr in ("to_arrow_table", "to_pyarrow", "to_arrow"):
        arrow_fn = getattr(data, arrow_attr, None)
        if callable(arrow_fn):
            converted = arrow_fn()
            if converted is not data:
                return _coerce_dict_rows(converted, columns=columns)
    items = data if isinstance(data, list) else list(data)
    if not items:
        return [], list(columns) if columns else []
    first = items[0]
    if isinstance(first, dict):
        dict_rows = [dict(r) for r in items]
        cols = list(columns) if columns else list(dict_rows[0].keys())
        return dict_rows, cols
    if is_msgspec_struct(first):
        struct_rows = [msgspec.structs.asdict(item) for item in items]
        cols = list(columns) if columns else list(struct_rows[0].keys())
        return struct_rows, cols
    if isinstance(first, (tuple, list)):
        cols = list(columns) if columns else [f"c{idx}" for idx in range(len(first))]
        return [dict(zip(cols, row, strict=False)) for row in items], cols
    return [{"value": item} for item in items], list(columns) if columns else ["value"]


def _coerce_pyarrow_table(pa: Any, data: Any, columns: Sequence[str] | None = None) -> Any:
    """Coerce an Arrow object or row collection into a pyarrow.Table."""
    if hasattr(data, "schema") and hasattr(data, "num_rows"):
        if isinstance(data, pa.RecordBatch):
            return pa.Table.from_batches([data])
        return data
    for arrow_attr in ("to_arrow", "to_arrow_table", "to_pyarrow"):
        arrow_fn = getattr(data, arrow_attr, None)
        if callable(arrow_fn):
            converted = arrow_fn()
            if converted is data:
                continue
            if hasattr(converted, "schema") and hasattr(converted, "num_rows"):
                if isinstance(converted, pa.RecordBatch):
                    return pa.Table.from_batches([converted])
                return converted
            return _coerce_pyarrow_table(pa, converted, columns=columns)
    dict_rows, cols = _coerce_dict_rows(data, columns=columns)
    if not dict_rows:
        if cols:
            return pa.Table.from_pydict({col: [] for col in cols})
        return pa.table({})
    return pa.Table.from_pylist(dict_rows)


def _write_vtbarrow_cursor(
    data: Any,
    *,
    columns: Sequence[str] | None = None,
) -> ArrowCursor:
    """Write a PyArrow table or row sequence into a VTBARROW POSIX SHM ArrowCursor."""
    native_mod = import_optional("vertebra._vertebra")
    native_arrow_cls = getattr(native_mod, "ArrowCursor", None) if native_mod is not None else None
    if native_arrow_cls is None or not hasattr(native_arrow_cls, "write_ipc_to_shm"):
        raise MissingDependencyError("vertebra._vertebra.ArrowCursor", install_package="vertebra-core")
    pa = import_optional("pyarrow")
    if pa is not None:
        table = _coerce_pyarrow_table(pa, data, columns=columns)
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        ipc_bytes = sink.getvalue().to_pybytes()
        shm_name = ArrowCursor._next_shm_segment_name()
        row_count = int(table.num_rows)
        native_cur = native_arrow_cls.write_ipc_to_shm(shm_name, ipc_bytes, row_count)
        return ArrowCursor(
            native_cur,
            columns=tuple(str(c) for c in table.column_names),
            used_shm=True,
            row_count=row_count,
        )
    dict_rows, cols = _coerce_dict_rows(data, columns=columns)
    json_bytes = encode_json_bytes(dict_rows)
    shm_name = ArrowCursor._next_shm_segment_name()
    native_cur = native_arrow_cls.write_ipc_to_shm(shm_name, json_bytes, len(dict_rows))
    return ArrowCursor(
        native_cur,
        columns=tuple(cols),
        used_shm=True,
        row_count=len(dict_rows),
    )


def _unlink_arrow_shm(shm_name: str, cursor: ArrowCursor | None = None) -> bool:
    """Release an active VTBARROW ArrowCursor and ensure its POSIX SHM segment is unlinked."""
    if not shm_name:
        return False
    released = False
    if cursor is not None:
        with contextlib.suppress(Exception):
            released = bool(cursor.release())
    native_mod = import_optional("vertebra._vertebra")
    native_cls = getattr(native_mod, "ArrowCursor", None) if native_mod is not None else None
    shm_path = Path("/dev/shm") / shm_name.lstrip("/")
    if native_cls is not None and shm_path.exists():
        with contextlib.suppress(Exception):
            released = bool(native_cls(shm_name, 0).release()) or released
    if shm_path.exists():
        with contextlib.suppress(OSError):
            shm_path.unlink()
            released = True
    return released
