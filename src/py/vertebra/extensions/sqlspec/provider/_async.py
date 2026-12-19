"""Asynchronous host provider executing SQLSpec driver operations over pinned broker leases and Arrow SHM."""

import contextlib
import logging
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, ClassVar

from sqlspec.config import AsyncDatabaseConfig, NoPoolAsyncConfig
from sqlspec.driver import AsyncDriverAdapterBase

from vertebra.extensions.sqlspec.driver.projection import AsyncProjection
from vertebra.extensions.sqlspec.leases import (
    acquire_lease_async,
    extract_lease_coords,
    quarantine_lease_async,
    release_lease_async,
)
from vertebra.extensions.sqlspec.provider._common import AsyncSQLSpecUpstream, _BaseSQLSpecProvider
from vertebra.extensions.sqlspec.provider.arrow import (
    _ProviderStream,
    _unlink_arrow_shm,
    _write_vtbarrow_cursor,
)
from vertebra.extensions.sqlspec.provider.rpc import BrokerRPCRequest, BrokerRPCResponse
from vertebra.typing import VertebraError
from vertebra.utils.concurrency import SyncPool
from vertebra.utils.module_loader import import_optional

__all__ = ("SQLSpecAsyncProvider",)

_logger = logging.getLogger(__name__)


class SQLSpecAsyncProvider(_BaseSQLSpecProvider[AsyncSQLSpecUpstream]):
    """Asynchronous host provider executing SQLSpec driver operations over pinned broker leases and Arrow SHM.

    Args:
        upstream: An asynchronous SQLSpec database configuration
            (``AsyncDatabaseConfig`` or ``NoPoolAsyncConfig``), an asynchronous
            SQLSpec driver adapter (``AsyncDriverAdapterBase``), a mapping of
            pool names to those types, or ``None`` to register pools later via
            ``register_pool()``. Non-SQLSpec upstreams raise ``TypeError``.
        broker: Optional asynchronous or synchronous broker lease source for
            lease tracking.
        pool_name: Default pool name registered for a single upstream.
        arrow_threshold_rows: Minimum row count that triggers VTBARROW SHM spill.
        arrow_threshold_bytes: Estimated payload size in bytes that
            triggers VTBARROW SHM spill.
    """

    __slots__ = ()

    _ALLOWED_UPSTREAM_TYPES: ClassVar[tuple[type[Any], ...]] = (
        AsyncDatabaseConfig,
        NoPoolAsyncConfig,
        AsyncDriverAdapterBase,
    )
    _UPSTREAM_TYPE_LABEL: ClassVar[str] = "AsyncDatabaseConfig, NoPoolAsyncConfig, or AsyncDriverAdapterBase"
    _op_handlers: ClassVar[
        Mapping[
            str, Callable[["SQLSpecAsyncProvider", BrokerRPCRequest, tuple[int, int]], Awaitable[BrokerRPCResponse]]
        ]
    ]

    def __init__(
        self,
        upstream: AsyncSQLSpecUpstream | Mapping[str, AsyncSQLSpecUpstream] | None = None,
        broker: Any = None,
        *,
        pool_name: str = "default",
        arrow_threshold_rows: int = 256,
        arrow_threshold_bytes: int = 65_536,
    ) -> None:
        """Initialize an asynchronous provider with a SQLSpec async config or driver and optional broker."""
        super().__init__(
            upstream=upstream,
            broker=broker,
            pool_name=pool_name,
            arrow_threshold_rows=arrow_threshold_rows,
            arrow_threshold_bytes=arrow_threshold_bytes,
        )

    async def handle_request(self, request: BrokerRPCRequest) -> BrokerRPCResponse:
        """Execute an asynchronous BrokerRPCRequest without event-loop thread blocking."""
        key = (request.slot_idx, request.generation)
        handler = self._op_handlers.get(request.op)
        if handler is None:
            msg = f"Unsupported BrokerRPCRequest operation: {request.op!r}"
            return self._error_response(request, key, VertebraError(msg))
        try:
            return await handler(self, request, key)
        except Exception as exc:
            _logger.debug("SQLSpecAsyncProvider RPC handler raised exception", exc_info=True)
            return self._error_response(request, key, exc)

    async def handle_raw_frame(self, frame: bytes | bytearray | memoryview) -> bytes:
        """Decode a msgpack or JSON BrokerRPCRequest frame, execute asynchronously, and encode the response."""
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

    async def _op_arrow_release(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Release and unlink an active VTBARROW SHM segment referenced by request."""
        if request.arrow_shm_name:
            await self._release_arrow_buffer(request.arrow_shm_name, key=key)
        return self._ok_response(request, in_tx=self._tx_state_for(key, request.in_tx))

    async def _op_acquire(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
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
                )
            raise
        return self._ok_response(request, slot_idx=slot_idx, generation=generation, in_tx=False)

    async def _op_release(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Release the pinned session and associated resources for key asynchronously."""
        await self._release_session(key, request.in_tx)
        return self._ok_response(request, in_tx=False)

    async def _op_commit(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Commit an active transaction on the leased session for key asynchronously."""
        session: AsyncDriverAdapterBase | None = self.get_leased_session(key[0], key[1])
        if session is None:
            msg = f"Cannot commit without an active leased session for slot {key}"
            raise RuntimeError(msg)
        await session.commit()
        self._clear_tx_state_if_leased(key)
        return self._ok_response(request, in_tx=False)

    async def _op_rollback(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Roll back an active transaction and close open streams for key asynchronously."""
        await self._close_lease_streams(key)
        session: AsyncDriverAdapterBase | None = self.get_leased_session(key[0], key[1])
        if session is None:
            self._set_tx_state(key, False)
            return self._ok_response(request, in_tx=False)
        await self._exec_rollback(session, key)
        return self._ok_response(request, in_tx=False)

    async def _op_stream_close(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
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

    async def _op_stream_fetch(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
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

    async def _op_begin(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Begin a transaction on the leased session for key asynchronously."""
        session = await self._ensure_session(key, request.pool_name)
        await session.begin()
        self._set_tx_state(key, True)
        return self._ok_response(request, in_tx=True)

    async def _op_execute(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute a SQL statement asynchronously and return rows, columns, and rowcount."""
        session = await self._ensure_session(key, request.pool_name)
        raw_res = await session.execute(*self._prepare_sql_args(request.sql, request.params))
        rows, columns, rowcount = self._extract_sql_result(raw_res)
        if rows:
            return await self._build_select_response(request, key, rows, columns, rowcount=rowcount)
        return self._ok_response(
            request,
            in_tx=self._tx_state_for(key, request.in_tx),
            rows=rows,
            columns=columns,
            rowcount=rowcount,
        )

    async def _op_execute_many(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute a batch DML operation asynchronously and return the affected row count."""
        session = await self._ensure_session(key, request.pool_name)
        res = await session.execute_many(request.sql, list(request.many_params))
        affected = res.rows_affected
        rowcount = int(affected) if affected >= 0 else len(request.many_params)
        return self._ok_response(request, in_tx=self._tx_state_for(key, request.in_tx), rowcount=rowcount)

    async def _op_select(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute a select query asynchronously, offloading Arrow SHM spills when thresholds are met."""
        session = await self._ensure_session(key, request.pool_name)
        args = self._prepare_sql_args(request.sql, request.params)
        if (
            request.json_projection is not None
            and isinstance(session, AsyncProjection)
            and callable(getattr(session.connection, "fetch_raw_json_value", None))
        ):
            result = await session.execute(*args, json_decode_mode="raw")
            rows, columns, _ = self._extract_sql_result(result)
            positions = self._encode_json_cells(rows)
            return await self._build_select_response(request, key, rows, columns, json_positions=positions)
        result = await session.execute(*args)
        rows, columns, _ = self._extract_sql_result(result)
        return await self._build_select_response(request, key, rows, columns)

    async def _op_select_one(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute select_one asynchronously and return the single row."""
        session = await self._ensure_session(key, request.pool_name)
        row = await session.select_one(*self._prepare_sql_args(request.sql, request.params))
        return self._ok_select_one_response(request, key, row)

    async def _op_select_one_or_none(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute select_one_or_none asynchronously and return zero or one row."""
        session = await self._ensure_session(key, request.pool_name)
        row = await session.select_one_or_none(*self._prepare_sql_args(request.sql, request.params))
        return self._ok_select_one_response(request, key, row)

    async def _op_select_value(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute select_value asynchronously and return a scalar value."""
        session = await self._ensure_session(key, request.pool_name)
        scalar = await session.select_value(*self._prepare_sql_args(request.sql, request.params))
        return self._ok_select_value_response(request, key, scalar)

    async def _op_select_value_or_none(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute select_value_or_none asynchronously and return an optional scalar value."""
        session = await self._ensure_session(key, request.pool_name)
        scalar = await session.select_value_or_none(*self._prepare_sql_args(request.sql, request.params))
        return self._ok_select_value_response(request, key, scalar)

    async def _op_select_to_arrow(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
        """Execute select_to_arrow asynchronously and spill the result table into a VTBARROW ArrowCursor."""
        session = await self._ensure_session(key, request.pool_name)
        arrow_res = await session.select_to_arrow(*self._prepare_sql_args(request.sql, request.params))
        arrow_data, arrow_columns = self._extract_arrow_data(arrow_res)
        cursor = await SyncPool.default().submit_async(_write_vtbarrow_cursor, arrow_data, columns=arrow_columns)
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

    async def _op_stream_open(self, request: BrokerRPCRequest, key: tuple[int, int]) -> BrokerRPCResponse:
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

    async def _acquire_slot(self, request: BrokerRPCRequest) -> tuple[int, int]:
        """Acquire a (slot_idx, generation) pair asynchronously from broker or internal counter."""
        if request.generation > 0:
            return request.slot_idx, request.generation
        if self.broker is not None:
            lease = await acquire_lease_async(self.broker, request.pool_name, request.worker_pid)
            slot_idx, generation = extract_lease_coords(lease, next_generation=self._allocate_generation)
            self._record_broker_lease((slot_idx, generation), lease)
            return slot_idx, generation
        return request.slot_idx, self._allocate_generation()

    async def _ensure_session(self, key: tuple[int, int], pool_name: str) -> AsyncDriverAdapterBase:
        """Return the existing leased session for key or check out a new SQLSpec async driver."""
        existing: AsyncDriverAdapterBase | None = self.get_leased_session(key[0], key[1])
        if existing is not None:
            return existing

        upstream = self._resolve_upstream(pool_name)
        if isinstance(upstream, AsyncDriverAdapterBase):
            session: AsyncDriverAdapterBase = upstream
            ctx_mgr: Any = None
        else:
            ctx_mgr = upstream.provide_session()
            session = await ctx_mgr.__aenter__()

        self._record_leased_session(key, session, ctx_mgr)
        return session

    async def _release_arrow_buffer(self, shm_name: str, key: tuple[int, int]) -> None:
        """Release and unlink an active VTBARROW SHM cursor asynchronously."""
        if not shm_name:
            return
        cursor = self._detach_arrow_buffer(shm_name, key=key)
        if cursor is None:
            return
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
            _logger.debug("SQLSpecAsyncProvider rollback cleanup failed", exc_info=True)
            cleanup_exc = exc
        finally:
            if ctx_mgr is not None:
                try:
                    await ctx_mgr.__aexit__(None, None, None)
                except BaseException as exit_exc:
                    _logger.debug("SQLSpecAsyncProvider context exit cleanup failed", exc_info=True)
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
            await release_lease_async(self.broker, lease, slot_idx=key[0], generation=key[1])

    async def _exec_rollback(self, session: AsyncDriverAdapterBase, key: tuple[int, int]) -> None:
        """Roll back an active transaction on session asynchronously and clear transaction state."""
        await self._close_lease_streams(key)
        await session.rollback()
        self._clear_tx_state_if_leased(key)

    async def _build_select_response(
        self,
        request: BrokerRPCRequest,
        key: tuple[int, int],
        rows: list[list[Any]],
        columns: list[str],
        *,
        rowcount: int | None = None,
        json_positions: list[int] | None = None,
    ) -> BrokerRPCResponse:
        """Construct a select BrokerRPCResponse inline when small, offloading only VTBARROW Arrow spills."""
        in_tx = self._tx_state_for(key, request.in_tx)
        row_count = len(rows) if rowcount is None else rowcount
        if self._should_spill_select(rows) and import_optional("pyarrow") is not None:
            cursor = await SyncPool.default().submit_async(_write_vtbarrow_cursor, rows, columns=columns)
            return self._build_spilled_select_response(
                request, in_tx, columns, len(rows), cursor, key=key, json_positions=json_positions
            )
        return self._ok_response(
            request, in_tx=in_tx, rows=rows, columns=columns, rowcount=row_count, json_positions=json_positions
        )

    @staticmethod
    async def _close_stream_handle(stream: _ProviderStream) -> None:
        """Close the underlying asynchronous stream handle without raising."""
        stream.closed = True
        if stream.stream_obj is not None:
            with contextlib.suppress(Exception):
                await stream.stream_obj.aclose()

    async def _close_lease_streams(self, lease_key: tuple[int, int]) -> None:
        """Close and remove every active stream registered for lease_key asynchronously."""
        for stream in self._pop_lease_streams(lease_key):
            await self._close_stream_handle(stream)

    async def _read_stream_chunk(
        self,
        stream: _ProviderStream,
        batch_size: int,
    ) -> tuple[list[list[Any] | dict[str, Any]], list[str], bool]:
        """Read the next batch_size chunk from an open asynchronous stream."""
        raw_rows: list[Any] = []
        exhausted = False
        for _ in range(batch_size):
            try:
                raw_rows.append(await stream.iterator.__anext__())
            except StopAsyncIteration:
                exhausted = True
                break
        return self._finalize_stream_rows(stream, raw_rows, exhausted=exhausted, batch_size=batch_size)

    async def _prime_stream(
        self,
        stream: _ProviderStream,
        chunk_rows: int,
    ) -> tuple[str, list[list[Any] | dict[str, Any]], list[str], bool]:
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
        session: AsyncDriverAdapterBase,
        key: tuple[int, int],
        sql: str,
        params: Any,
        chunk_rows: int,
    ) -> tuple[str, list[list[Any] | dict[str, Any]], list[str], bool]:
        """Open a paged asynchronous SQLSpec row stream and return the first chunk."""
        stream_id = self._allocate_stream_id()
        stream_obj = session.select_stream(*self._prepare_sql_args(sql, params), chunk_size=chunk_rows)
        stream = _ProviderStream(
            stream_id=stream_id,
            lease_key=key,
            chunk_rows=chunk_rows,
            stream_obj=stream_obj,
            iterator=stream_obj.__aiter__(),
        )
        return await self._prime_stream(stream, chunk_rows)
