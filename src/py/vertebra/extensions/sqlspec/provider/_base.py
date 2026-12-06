"""No-I/O host provider base managing lease bookkeeping, row normalization, and request routing."""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, NoReturn, cast

import msgspec
from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase

from vertebra.db.driver import CommonDriverMixin, NotFoundError
from vertebra.extensions.broker.errors import LeaseQuarantinedError
from vertebra.extensions.sqlspec.provider.rpc import BrokerRpcRequest, BrokerRpcResponse
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import (
    decode_json,
    decode_msgpack,
    encode_json_bytes,
    encode_msgpack_bytes,
)
from vertebra.utils.type_guards import is_msgspec_struct

if TYPE_CHECKING:
    from vertebra.db.arrow import ArrowCursor
    from vertebra.extensions.sqlspec.provider.arrow import _ProviderStream

__all__ = ()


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

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """Build the request-operation dispatch dictionary once at subclass creation."""
        super().__init_subclass__(**kwargs)
        if all(hasattr(cls, method_name) for method_name in cls._REQUEST_OP_METHODS.values()):
            cls._op_handlers = {op: getattr(cls, method_name) for op, method_name in cls._REQUEST_OP_METHODS.items()}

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
