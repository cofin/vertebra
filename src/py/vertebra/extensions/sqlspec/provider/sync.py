"""Synchronous host provider executing SQLSpec driver operations over pinned broker leases and Arrow SHM."""

from __future__ import annotations

import contextlib
from collections.abc import Callable, Iterable, Mapping
from typing import Any, ClassVar, cast

from vertebra.extensions.sqlspec._leases import (
    acquire_lease,
    extract_lease_coords,
    quarantine_lease,
    release_lease,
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

__all__ = ("SQLSpecSyncProvider",)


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
