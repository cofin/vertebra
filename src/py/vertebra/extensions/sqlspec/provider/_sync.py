"""Synchronous host provider executing SQLSpec driver operations over pinned broker leases and Arrow SHM."""

import contextlib
import logging
from collections.abc import Callable, Mapping
from typing import Any, ClassVar

from sqlspec.config import NoPoolSyncConfig, SyncDatabaseConfig
from sqlspec.driver import SyncDriverAdapterBase

from vertebra.extensions.sqlspec.driver.projection import SyncProjection
from vertebra.extensions.sqlspec.leases import (
    acquire_lease,
    extract_lease_coords,
    quarantine_lease,
    release_lease,
)
from vertebra.extensions.sqlspec.provider._common import SyncSQLSpecUpstream, _BaseSQLSpecProvider
from vertebra.extensions.sqlspec.provider.arrow import (
    _consume_sync_iterator_chunk,
    _ProviderStream,
    _unlink_arrow_shm,
    _write_vtbarrow_cursor,
)
from vertebra.extensions.sqlspec.provider.rpc import BrokerRPCRequest, BrokerRPCResponse
from vertebra.typing import VertebraError
from vertebra.utils.module_loader import import_optional

__all__ = ("SQLSpecSyncProvider",)

_logger = logging.getLogger(__name__)


class SQLSpecSyncProvider(_BaseSQLSpecProvider[SyncSQLSpecUpstream]):
    """Synchronous host provider executing SQLSpec driver operations over pinned broker leases and Arrow SHM.

    Args:
        upstream: A synchronous SQLSpec database configuration
            (``SyncDatabaseConfig`` or ``NoPoolSyncConfig``), a synchronous
            SQLSpec driver adapter (``SyncDriverAdapterBase``), a mapping of
            pool names to those types, or ``None`` to register pools later via
            ``register_pool()``. Non-SQLSpec upstreams raise ``TypeError``.
        broker: Optional synchronous broker lease source for lease tracking.
        pool_name: Default pool name registered for a single upstream.
        arrow_threshold_rows: Minimum row count that triggers VTBARROW SHM spill.
        arrow_threshold_bytes: Estimated payload size in bytes that
            triggers VTBARROW SHM spill.
    """

    __slots__ = ()

    _ALLOWED_UPSTREAM_TYPES: ClassVar[tuple[type[Any], ...]] = (
        SyncDatabaseConfig,
        NoPoolSyncConfig,
        SyncDriverAdapterBase,
    )
    _UPSTREAM_TYPE_LABEL: ClassVar[str] = "SyncDatabaseConfig, NoPoolSyncConfig, or SyncDriverAdapterBase"
    _op_handlers: ClassVar[
        Mapping[str, Callable[["SQLSpecSyncProvider", BrokerRPCRequest, tuple[int, int]], BrokerRPCResponse]]
    ]

    def __init__(
        self,
        upstream: SyncSQLSpecUpstream | Mapping[str, SyncSQLSpecUpstream] | None = None,
        broker: Any = None,
        *,
        pool_name: str = "default",
        arrow_threshold_rows: int = 256,
        arrow_threshold_bytes: int = 65_536,
    ) -> None:
        """Initialize a synchronous provider with a SQLSpec sync config or driver and optional broker."""
        super().__init__(
            upstream=upstream,
            broker=broker,
            pool_name=pool_name,
            arrow_threshold_rows=arrow_threshold_rows,
            arrow_threshold_bytes=arrow_threshold_bytes,
        )

    def handle_request(self, request: BrokerRPCRequest) -> BrokerRPCResponse:
        """Execute a synchronous BrokerRPCRequest and return a BrokerRPCResponse."""
        key = (request.slot_idx, request.generation)
        handler = self._op_handlers.get(request.op)
        if handler is None:
            msg = f"Unsupported BrokerRPCRequest operation: {request.op!r}"
            return self._error_response(request, key, VertebraError(msg))
        try:
            return handler(self, request, key)
        except Exception as exc:
            _logger.debug("SQLSpecSyncProvider RPC handler raised exception", exc_info=True)
            return self._error_response(request, key, exc)

    def handle_raw_frame(self, frame: bytes | bytearray | memoryview) -> bytes:
        """Decode a msgpack or JSON BrokerRPCRequest frame, execute synchronously, and encode the response."""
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

    def _op_arrow_release(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Release and unlink an active VTBARROW SHM segment referenced by request."""
        if request.arrow_shm_name:
            self._release_arrow_buffer(request.arrow_shm_name, key=key)
        return self._ok_response(request, in_tx=self._tx_state_for(key, request.in_tx))

    def _op_acquire(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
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
                )
            raise
        return self._ok_response(request, slot_idx=slot_idx, generation=generation, in_tx=False)

    def _op_release(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Release the pinned session and associated resources for key."""
        self._release_session(key, request.in_tx)
        return self._ok_response(request, in_tx=False)

    def _op_commit(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Commit an active transaction on the leased session for key."""
        session: SyncDriverAdapterBase | None = self.get_leased_session(key[0], key[1])
        if session is None:
            msg = f"Cannot commit without an active leased session for slot {key}"
            raise RuntimeError(msg)
        session.commit()
        self._clear_tx_state_if_leased(key)
        return self._ok_response(request, in_tx=False)

    def _op_rollback(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Roll back an active transaction and close open streams for key."""
        self._close_lease_streams(key)
        session: SyncDriverAdapterBase | None = self.get_leased_session(key[0], key[1])
        if session is None:
            self._set_tx_state(key, False)
            return self._ok_response(request, in_tx=False)
        self._exec_rollback(session, key)
        return self._ok_response(request, in_tx=False)

    def _op_stream_close(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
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

    def _op_stream_fetch(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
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

    def _op_begin(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Begin a transaction on the leased session for key."""
        session = self._ensure_session(key, request.pool_name)
        session.begin()
        self._set_tx_state(key, True)
        return self._ok_response(request, in_tx=True)

    def _op_execute(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute a SQL statement synchronously and return rows, columns, and rowcount."""
        session = self._ensure_session(key, request.pool_name)
        raw_res = session.execute(*self._prepare_sql_args(request.sql, request.params))
        rows, columns, rowcount = self._extract_sql_result(raw_res)
        if rows:
            return self._build_select_response(request, key, rows, columns, rowcount=rowcount)
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            rows=rows,
            columns=columns,
            rowcount=rowcount,
        )

    def _op_execute_many(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute a batch DML operation synchronously and return the affected row count."""
        session = self._ensure_session(key, request.pool_name)
        res = session.execute_many(request.sql, list(request.many_params))
        affected = res.rows_affected
        rowcount = int(affected) if affected >= 0 else len(request.many_params)
        return self._ok_response(request, in_tx=self._tx_state_for(key, request.in_tx), rowcount=rowcount)

    def _op_select(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute a select query synchronously, spilling to Arrow SHM when thresholds are met."""
        session = self._ensure_session(key, request.pool_name)
        args = self._prepare_sql_args(request.sql, request.params)
        if (
            request.json_projection is not None
            and isinstance(session, SyncProjection)
            and callable(getattr(session.connection, "fetch_raw_json_value", None))
        ):
            result = session.execute(*args, json_decode_mode="raw")
            rows, columns, _ = self._extract_sql_result(result)
            positions = self._encode_json_cells(rows)
            return self._build_select_response(request, key, rows, columns, json_positions=positions)
        result = session.execute(*args)
        rows, columns, _ = self._extract_sql_result(result)
        return self._build_select_response(request, key, rows, columns)

    def _op_select_one(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute select_one synchronously and return the single row."""
        session = self._ensure_session(key, request.pool_name)
        row = session.select_one(*self._prepare_sql_args(request.sql, request.params))
        return self._ok_select_one_response(request, key, row)

    def _op_select_one_or_none(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute select_one_or_none synchronously and return zero or one row."""
        session = self._ensure_session(key, request.pool_name)
        row = session.select_one_or_none(*self._prepare_sql_args(request.sql, request.params))
        return self._ok_select_one_response(request, key, row)

    def _op_select_value(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute select_value synchronously and return a scalar value."""
        session = self._ensure_session(key, request.pool_name)
        scalar = session.select_value(*self._prepare_sql_args(request.sql, request.params))
        return self._ok_select_value_response(request, key, scalar)

    def _op_select_value_or_none(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute select_value_or_none synchronously and return an optional scalar value."""
        session = self._ensure_session(key, request.pool_name)
        scalar = session.select_value_or_none(*self._prepare_sql_args(request.sql, request.params))
        return self._ok_select_value_response(request, key, scalar)

    def _op_select_to_arrow(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute select_to_arrow synchronously and spill the result table into a VTBARROW ArrowCursor."""
        session = self._ensure_session(key, request.pool_name)
        arrow_res = session.select_to_arrow(*self._prepare_sql_args(request.sql, request.params))
        arrow_data, arrow_columns = self._extract_arrow_data(arrow_res)
        cursor = _write_vtbarrow_cursor(arrow_data, columns=arrow_columns)
        shm_name, byte_len, columns, rowcount = self._track_arrow_cursor(cursor, key=key)
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            columns=columns,
            rowcount=rowcount,
            is_arrow_shm=True,
            arrow_shm_name=shm_name,
            arrow_byte_len=byte_len,
        )

    def _op_stream_open(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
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

    def _acquire_slot(self, request: BrokerRPCRequest) -> tuple[int, int]:
        """Acquire a (slot_idx, generation) pair synchronously from broker or internal counter."""
        if request.generation > 0:
            return request.slot_idx, request.generation
        if self.broker is not None:
            lease = acquire_lease(self.broker, request.pool_name, request.worker_pid)
            slot_idx, generation = extract_lease_coords(lease, next_generation=self._allocate_generation)
            self._record_broker_lease((slot_idx, generation), lease)
            return slot_idx, generation
        return request.slot_idx, self._allocate_generation()

    def _ensure_session(self, key: tuple[int, int], pool_name: str) -> SyncDriverAdapterBase:
        """Return the existing leased session for key or check out a new SQLSpec sync driver."""
        existing: SyncDriverAdapterBase | None = self.get_leased_session(key[0], key[1])
        if existing is not None:
            return existing

        upstream = self._resolve_upstream(pool_name)
        if isinstance(upstream, SyncDriverAdapterBase):
            session: SyncDriverAdapterBase = upstream
            ctx_mgr: Any = None
        else:
            ctx_mgr = upstream.provide_session()
            session = ctx_mgr.__enter__()

        self._record_leased_session(key, session, ctx_mgr)
        return session

    def _release_arrow_buffer(self, shm_name: str, key: tuple[int, int]) -> None:
        """Release and unlink an active VTBARROW SHM cursor synchronously."""
        if not shm_name:
            return
        cursor = self._detach_arrow_buffer(shm_name, key=key)
        if cursor is None:
            return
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
            _logger.debug("SQLSpecSyncProvider rollback cleanup failed", exc_info=True)
            cleanup_exc = exc
        finally:
            if ctx_mgr is not None:
                try:
                    ctx_mgr.__exit__(None, None, None)
                except BaseException as exit_exc:
                    _logger.debug("SQLSpecSyncProvider context exit cleanup failed", exc_info=True)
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
            release_lease(self.broker, lease, slot_idx=key[0], generation=key[1])

    def _exec_rollback(self, session: SyncDriverAdapterBase, key: tuple[int, int]) -> None:
        """Roll back an active transaction on session synchronously and clear transaction state."""
        self._close_lease_streams(key)
        session.rollback()
        self._clear_tx_state_if_leased(key)

    def _build_select_response(
        self,
        request: BrokerRPCRequest,
        key: tuple[int, int],
        rows: list[list[Any]],
        columns: list[str],
        *,
        rowcount: int | None = None,
        json_positions: list[int] | None = None,
    ) -> BrokerRPCResponse:
        """Construct a BrokerRPCResponse for select, spilling to a VTBARROW ArrowCursor when thresholds are met."""
        in_tx = self._tx_state_for(key, request.in_tx)
        row_count = len(rows) if rowcount is None else rowcount
        if self._should_spill_select(rows) and import_optional("pyarrow") is not None:
            cursor = _write_vtbarrow_cursor(rows, columns=columns)
            return self._build_spilled_select_response(
                request, in_tx, columns, len(rows), cursor, key=key, json_positions=json_positions
            )
        return self._ok_response(
            request, in_tx=in_tx, rows=rows, columns=columns, rowcount=row_count, json_positions=json_positions
        )

    @staticmethod
    def _close_stream_handle(stream: _ProviderStream) -> None:
        """Close the underlying synchronous stream handle without raising."""
        stream.closed = True
        if stream.stream_obj is not None:
            with contextlib.suppress(Exception):
                stream.stream_obj.close()

    def _close_lease_streams(self, lease_key: tuple[int, int]) -> None:
        """Close and remove every active stream registered for lease_key synchronously."""
        for stream in self._pop_lease_streams(lease_key):
            self._close_stream_handle(stream)

    def _read_stream_chunk(
        self,
        stream: _ProviderStream,
        batch_size: int,
    ) -> tuple[list[list[Any] | dict[str, Any]], list[str], bool]:
        """Read the next batch_size chunk from an open synchronous stream."""
        raw_rows, exhausted = _consume_sync_iterator_chunk(stream.iterator, batch_size)
        return self._finalize_stream_rows(stream, raw_rows, exhausted=exhausted, batch_size=batch_size)

    def _prime_stream(
        self,
        stream: _ProviderStream,
        chunk_rows: int,
    ) -> tuple[str, list[list[Any] | dict[str, Any]], list[str], bool]:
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
        session: SyncDriverAdapterBase,
        key: tuple[int, int],
        sql: str,
        params: Any,
        chunk_rows: int,
    ) -> tuple[str, list[list[Any] | dict[str, Any]], list[str], bool]:
        """Open a paged synchronous SQLSpec row stream and return the first chunk."""
        stream_id = self._allocate_stream_id()
        stream_obj = session.select_stream(*self._prepare_sql_args(sql, params), chunk_size=chunk_rows)
        stream = _ProviderStream(
            stream_id=stream_id,
            lease_key=key,
            chunk_rows=chunk_rows,
            stream_obj=stream_obj,
            iterator=iter(stream_obj),
        )
        return self._prime_stream(stream, chunk_rows)
