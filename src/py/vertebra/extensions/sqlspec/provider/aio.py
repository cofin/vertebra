"""Asynchronous host provider executing SQLSpec driver operations over pinned broker leases and Arrow SHM."""

from __future__ import annotations

import contextlib
from collections.abc import Awaitable, Callable, Iterable, Mapping
from typing import Any, ClassVar, cast

from vertebra.extensions.sqlspec._leases import (
    acquire_lease_async,
    extract_lease_coords,
    quarantine_lease_async,
    release_lease_async,
)
from vertebra.extensions.sqlspec.provider._base import _BaseSQLSpecProvider
from vertebra.extensions.sqlspec.provider.arrow import (
    _consume_sync_iterator_chunk,
    _ProviderStream,
    _unlink_arrow_shm,
    _write_vtbarrow_cursor,
)
from vertebra.extensions.sqlspec.provider.rpc import BrokerRpcRequest, BrokerRpcResponse
from vertebra.typing import VertebraError
from vertebra.utils.sync_tools import SyncPool

__all__ = ("SQLSpecAsyncProvider",)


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
