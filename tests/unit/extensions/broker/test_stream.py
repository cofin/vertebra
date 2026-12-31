"""Unit tests for SyncBrokerStream and AsyncBrokerStream DBRPC v2 streaming."""

from __future__ import annotations

import asyncio
import threading
from types import SimpleNamespace
from typing import Any

import pytest

from vertebra._vertebra import DataError, OperationalError, ProgrammingError
from vertebra.extensions.broker import (
    AsyncBrokerTransport,
    BrokerConfig,
    DBRPCOp,
    DBRPCResponse,
    LeaseQuarantinedError,
    SyncBrokerTransport,
)
from vertebra.extensions.broker import _stream as broker_stream_mod
from vertebra.extensions.broker import transport as broker_transport_mod
from vertebra.extensions.broker.dbrpc import (
    DBRPC_VERSION,
    decode_dbrpc_request,
    encode_dbrpc_response,
)
from vertebra.utils.concurrency import SyncPool


def _ok_frame(
    request_id: int,
    *,
    rows: tuple[tuple[Any, ...], ...] | None = None,
    columns: tuple[str, ...] | None = None,
    arrow_shm: str | None = None,
    rowcount: int = 0,
    has_more: bool = False,
) -> bytes:
    return encode_dbrpc_response(
        DBRPCResponse(
            request_id=request_id,
            status=0,
            rowcount=rowcount,
            columns=columns,
            rows=rows,
            arrow_shm=arrow_shm,
            version=DBRPC_VERSION,
            has_more=has_more,
        )
    )


def test_sync_stream_consumes_short_empty_exact_and_multi_arrow_pages_with_named_params(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SyncBrokerStream preserves named params, reuses one request_id, follows has_more, and emits CLOSE once."""
    seen_ops: list[tuple[int, int, dict[str, Any] | None, tuple[Any, ...] | None]] = []
    pages: list[dict[str, Any]] = [
        {"rows": ((1,),), "rowcount": 1, "has_more": True},
        {"rows": (), "rowcount": 0, "has_more": True},
        {"arrow_shm": "/vtb-sq-page-1", "rowcount": 2, "has_more": True},
        {"arrow_shm": "/vtb-sq-page-2", "rowcount": 2, "has_more": False},
    ]
    page_idx = 0

    def _fake_execute(dialect_tag: int, engine_pool_id: int, frame: bytes) -> bytes:
        nonlocal page_idx
        hdr, req = decode_dbrpc_request(frame)
        seen_ops.append((hdr.op, hdr.request_id, req.named_params, req.params))
        if hdr.op in (int(DBRPCOp.EXECUTE), int(DBRPCOp.FETCH_CHUNK)):
            spec = pages[page_idx]
            page_idx += 1
            return _ok_frame(
                hdr.request_id,
                rows=spec.get("rows"),
                arrow_shm=spec.get("arrow_shm"),
                rowcount=spec["rowcount"],
                has_more=spec["has_more"],
            )
        if hdr.op == int(DBRPCOp.CLOSE):
            return _ok_frame(hdr.request_id, rowcount=0, has_more=False)
        raise AssertionError(f"unexpected op {hdr.op}")

    fake_reg = SimpleNamespace(execute=_fake_execute)
    monkeypatch.setattr(broker_transport_mod, "BrokerEngineRegistry", fake_reg)
    monkeypatch.setattr(broker_stream_mod, "BrokerEngineRegistry", fake_reg)

    transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    lease = transport.acquire(worker_id=41001)
    try:
        stream = transport.stream_dbrpc(
            3,
            1,
            "SELECT * FROM items WHERE b = :b AND a = :a",
            params={"b": 2, "a": 1},
            lease=lease,
            chunk_size=10,
        )
        received = list(stream)
        assert len(received) == 4
        assert received[0].rows == ((1,),)
        assert received[1].rows == ()
        assert received[2].arrow_shm == "/vtb-sq-page-1"
        assert received[3].arrow_shm == "/vtb-sq-page-2"

        stream.close()
        assert [op for op, _, _, _ in seen_ops] == [
            int(DBRPCOp.EXECUTE),
            int(DBRPCOp.FETCH_CHUNK),
            int(DBRPCOp.FETCH_CHUNK),
            int(DBRPCOp.FETCH_CHUNK),
            int(DBRPCOp.CLOSE),
        ]
        request_ids = {rid for _, rid, _, _ in seen_ops}
        assert len(request_ids) == 1
        assert seen_ops[0][2] == {"b": 2, "a": 1}
        assert seen_ops[0][3] is None
        assert lease.quarantined is False
    finally:
        lease.release()
        transport.close()


async def test_async_stream_consumes_all_pages_and_emits_close_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify AsyncBrokerStream consumes short/empty/Arrow pages in order and closes once after exhaustion."""
    seen_ops: list[tuple[int, int]] = []
    pages: list[dict[str, Any]] = [
        {"rows": ((10,),), "rowcount": 1, "has_more": True},
        {"rows": (), "rowcount": 0, "has_more": True},
        {"arrow_shm": "/vtb-sq-async-1", "rowcount": 3, "has_more": True},
        {"rows": ((20,), (30,)), "rowcount": 2, "has_more": False},
    ]
    page_idx = 0

    def _fake_execute(dialect_tag: int, engine_pool_id: int, frame: bytes) -> bytes:
        nonlocal page_idx
        hdr, _ = decode_dbrpc_request(frame)
        seen_ops.append((hdr.op, hdr.request_id))
        if hdr.op in (int(DBRPCOp.EXECUTE), int(DBRPCOp.FETCH_CHUNK)):
            spec = pages[page_idx]
            page_idx += 1
            return _ok_frame(
                hdr.request_id,
                rows=spec.get("rows"),
                arrow_shm=spec.get("arrow_shm"),
                rowcount=spec["rowcount"],
                has_more=spec["has_more"],
            )
        if hdr.op == int(DBRPCOp.CLOSE):
            return _ok_frame(hdr.request_id, has_more=False)
        raise AssertionError(f"unexpected op {hdr.op}")

    fake_reg = SimpleNamespace(execute=_fake_execute)
    monkeypatch.setattr(broker_transport_mod, "BrokerEngineRegistry", fake_reg)
    monkeypatch.setattr(broker_stream_mod, "BrokerEngineRegistry", fake_reg)

    transport = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    lease = await transport.acquire(worker_id=41002)
    try:
        stream = transport.stream_dbrpc(3, 1, "SELECT x", lease=lease, chunk_size=2)
        chunks = [chunk async for chunk in stream]
        assert len(chunks) == 4
        assert chunks[0].rows == ((10,),)
        assert chunks[1].rows == ()
        assert chunks[2].arrow_shm == "/vtb-sq-async-1"
        assert chunks[3].rows == ((20,), (30,))

        await stream.aclose()
        assert [op for op, _ in seen_ops] == [
            int(DBRPCOp.EXECUTE),
            int(DBRPCOp.FETCH_CHUNK),
            int(DBRPCOp.FETCH_CHUNK),
            int(DBRPCOp.FETCH_CHUNK),
            int(DBRPCOp.CLOSE),
        ]
        assert len({rid for _, rid in seen_ops}) == 1
        assert lease.quarantined is False
    finally:
        await lease.release()
        await transport.close()


async def test_chunk_source_correlation_premature_eof_and_raw_strings() -> None:
    """Verify chunk_source locks request_id on frame 1, rejects premature EOF, and ends raw strings on exhaustion."""
    sync_t = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    async_t = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    try:
        raw_stream = sync_t.stream_dbrpc(6, None, chunk_source=["/vtb-raw-1", "/vtb-raw-2"])
        raw_chunks = list(raw_stream)
        assert [c.arrow_shm for c in raw_chunks] == ["/vtb-raw-1", "/vtb-raw-2"]

        eof_stream = sync_t.stream_dbrpc(
            6,
            None,
            chunk_source=[_ok_frame(77, rows=((1,),), has_more=True)],
        )
        assert next(eof_stream).rows == ((1,),)
        with pytest.raises(DataError, match="premature EOF"):
            next(eof_stream)

        mismatch_stream = async_t.stream_dbrpc(
            6,
            None,
            chunk_source=[
                _ok_frame(77, rows=((1,),), has_more=True),
                _ok_frame(78, rows=((2,),), has_more=False),
            ],
        )
        assert (await anext(mismatch_stream)).rows == ((1,),)
        with pytest.raises(DataError, match="request_id mismatch"):
            await anext(mismatch_stream)
    finally:
        sync_t.close()
        await async_t.close()


async def test_stream_cancel_invokes_on_cancel_quarantines_and_surfaces_first_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify cancel() runs on_cancel even on dispatch failure, always quarantines, and surfaces the first error."""
    cancel_calls: list[int] = []

    def _failing_cancel(dialect_tag: int, engine_pool_id: int, frame: bytes) -> bytes:
        hdr, _ = decode_dbrpc_request(frame)
        if hdr.op == int(DBRPCOp.CANCEL):
            cancel_calls.append(hdr.request_id)
            return encode_dbrpc_response(
                DBRPCResponse(
                    request_id=hdr.request_id,
                    status=1,
                    error_class="OperationalError",
                    error_message="cancel rejected",
                    sqlstate="57014",
                )
            )
        return _ok_frame(hdr.request_id, rows=((1,),), has_more=True)

    fake_reg = SimpleNamespace(execute=_failing_cancel)
    monkeypatch.setattr(broker_transport_mod, "BrokerEngineRegistry", fake_reg)
    monkeypatch.setattr(broker_stream_mod, "BrokerEngineRegistry", fake_reg)

    sync_t = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    lease = sync_t.acquire(worker_id=41003)
    callback_called = []
    try:

        def _failing_cb() -> None:
            callback_called.append(True)
            raise ProgrammingError("callback error should be shadowed by first error")

        stream = sync_t.stream_dbrpc(3, 1, "SELECT 1", lease=lease, on_cancel=_failing_cb)
        assert next(stream).rows == ((1,),)
        with pytest.raises(OperationalError, match="cancel rejected") as exc_info:
            stream.cancel()
        assert exc_info.value.sqlstate == "57014"
        assert callback_called == [True]
        assert lease.quarantined is True
        assert len(cancel_calls) == 1

        stream.cancel()
        assert len(cancel_calls) == 1
        sync_t.dispose_quarantined(lease)
    finally:
        sync_t.close()


@pytest.mark.parametrize("pause_op", [DBRPCOp.EXECUTE, DBRPCOp.FETCH_CHUNK], ids=["execute", "fetch-chunk"])
async def test_async_stream_inflight_cancellation_retains_quarantine_and_releases_late_arrow(
    monkeypatch: pytest.MonkeyPatch,
    pause_op: DBRPCOp,
) -> None:
    """Pause EXECUTE and FETCH_CHUNK at a barrier, cancel consumer, verify lease stays unavailable and late Arrow is unlinked."""
    entered = threading.Event()
    release_barrier = threading.Event()
    worker_finished = threading.Event()
    unlinked_regions: list[str] = []
    cancel_count = 0
    close_count = 0

    def _fake_unlink(name: str) -> None:
        unlinked_regions.append(name)

    def _gated_execute(dialect_tag: int, engine_pool_id: int, frame: bytes) -> bytes:
        nonlocal cancel_count, close_count
        hdr, _ = decode_dbrpc_request(frame)
        if hdr.op == int(DBRPCOp.CANCEL):
            cancel_count += 1
            return _ok_frame(hdr.request_id, has_more=False)
        if hdr.op == int(DBRPCOp.CLOSE):
            close_count += 1
            return _ok_frame(hdr.request_id, has_more=False)
        if hdr.op == int(pause_op):
            entered.set()
            assert release_barrier.wait(timeout=5.0)
            try:
                return _ok_frame(hdr.request_id, arrow_shm="/vtb-late-arrow-region", rowcount=5, has_more=False)
            finally:
                worker_finished.set()
        return _ok_frame(hdr.request_id, rows=((1,),), rowcount=1, has_more=True)

    fake_reg = SimpleNamespace(execute=_gated_execute)
    monkeypatch.setattr(broker_transport_mod, "BrokerEngineRegistry", fake_reg)
    monkeypatch.setattr(broker_stream_mod, "BrokerEngineRegistry", fake_reg)
    monkeypatch.setattr(broker_stream_mod, "_release_arrow_shm", _fake_unlink)

    transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=50))
    lease = await transport.acquire(worker_id=41004)
    try:
        stream = transport.stream_dbrpc(3, 1, "SELECT 1", lease=lease, chunk_size=1)
        if pause_op is DBRPCOp.FETCH_CHUNK:
            first = await anext(stream)
            assert first.rows == ((1,),)

        consumer = asyncio.create_task(anext(stream))
        while not entered.is_set():
            await asyncio.sleep(0.005)

        consumer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await consumer

        assert lease.quarantined is True
        assert transport.quarantined_count() == 1
        with pytest.raises(TimeoutError):
            await transport.acquire(worker_id=41005, timeout_ms=20)
        assert cancel_count == 1
        assert close_count == 0

        release_barrier.set()
        assert worker_finished.wait(timeout=5.0)
        await asyncio.sleep(0.02)

        assert unlinked_regions == ["/vtb-late-arrow-region"]
        assert cancel_count == 1
        assert close_count == 1

        await stream.cancel()
        await stream.aclose()
        assert cancel_count == 1
        assert close_count == 1

        with pytest.raises(LeaseQuarantinedError):
            await anext(stream)

        await transport.dispose_quarantined(lease)
    finally:
        await transport.close()


async def test_async_stream_late_row_cursor_before_lock_handoff_and_chunk_iter_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify late Postgres row cursors, pre-lock completions, and chunk_iter cancellation all release resources."""
    entered = threading.Event()
    release_barrier = threading.Event()
    worker_finished = threading.Event()
    close_calls: list[int] = []
    unlinked_regions: list[str] = []

    def _fake_unlink(name: str) -> None:
        unlinked_regions.append(name)

    def _pg_row_cursor_execute(dialect_tag: int, engine_pool_id: int, frame: bytes) -> bytes:
        hdr, _ = decode_dbrpc_request(frame)
        if hdr.op == int(DBRPCOp.CANCEL):
            return _ok_frame(hdr.request_id, has_more=False)
        if hdr.op == int(DBRPCOp.CLOSE):
            close_calls.append(hdr.request_id)
            return _ok_frame(hdr.request_id, has_more=False)
        entered.set()
        assert release_barrier.wait(timeout=5.0)
        try:
            return _ok_frame(hdr.request_id, rows=((1,), (2,)), rowcount=2, has_more=True)
        finally:
            worker_finished.set()

    fake_pg_reg = SimpleNamespace(execute=_pg_row_cursor_execute)
    monkeypatch.setattr(broker_transport_mod, "BrokerEngineRegistry", fake_pg_reg)
    monkeypatch.setattr(broker_stream_mod, "BrokerEngineRegistry", fake_pg_reg)
    monkeypatch.setattr(broker_stream_mod, "_release_arrow_shm", _fake_unlink)

    transport = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=100))
    lease_after = await transport.acquire(worker_id=41010)
    try:
        pg_stream = transport.stream_dbrpc(1, 7, "SELECT id FROM items", lease=lease_after, chunk_size=2)
        consumer = asyncio.create_task(anext(pg_stream))
        while not entered.is_set():
            await asyncio.sleep(0.005)
        consumer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await consumer
        assert close_calls == []

        release_barrier.set()
        assert worker_finished.wait(timeout=5.0)
        await asyncio.sleep(0.02)
        assert close_calls == [pg_stream._request_id]
        assert unlinked_regions == []
        await transport.dispose_quarantined(lease_after)

        before_lock_closes: list[int] = []

        def _immediate_arrow_execute(dialect_tag: int, engine_pool_id: int, frame: bytes) -> bytes:
            hdr, _ = decode_dbrpc_request(frame)
            if hdr.op == int(DBRPCOp.CLOSE):
                before_lock_closes.append(hdr.request_id)
                return _ok_frame(hdr.request_id, has_more=False)
            if hdr.op == int(DBRPCOp.CANCEL):
                return _ok_frame(hdr.request_id, has_more=False)
            return _ok_frame(
                hdr.request_id,
                arrow_shm="/vtb-before-lock-arrow",
                rowcount=4,
                has_more=True,
            )

        fake_arrow_reg = SimpleNamespace(execute=_immediate_arrow_execute)
        monkeypatch.setattr(broker_transport_mod, "BrokerEngineRegistry", fake_arrow_reg)
        monkeypatch.setattr(broker_stream_mod, "BrokerEngineRegistry", fake_arrow_reg)

        real_pool = SyncPool.default()
        injected_cancel = False

        class _CancelAfterCompletePool:
            async def submit_async(self, fn: Any, *args: Any, **kwargs: Any) -> Any:
                nonlocal injected_cancel
                result = await real_pool.submit_async(fn, *args, **kwargs)
                if not injected_cancel and getattr(fn, "__name__", "") == "_execute_next_dbrpc_guarded":
                    injected_cancel = True
                    raise asyncio.CancelledError
                return result

        proxy_pool = _CancelAfterCompletePool()
        monkeypatch.setattr(broker_stream_mod, "SyncPool", SimpleNamespace(default=lambda: proxy_pool))
        lease_before = await transport.acquire(worker_id=41011)
        arrow_stream = transport.stream_dbrpc(3, 9, "SELECT x", lease=lease_before, chunk_size=2)
        with pytest.raises(asyncio.CancelledError):
            await anext(arrow_stream)
        assert lease_before.quarantined is True
        assert before_lock_closes == [arrow_stream._request_id]
        assert unlinked_regions == ["/vtb-before-lock-arrow"]
        assert arrow_stream._pending_late_resp is None
        await transport.dispose_quarantined(lease_before)

        monkeypatch.setattr(broker_stream_mod, "SyncPool", SyncPool)
        chunk_entered = threading.Event()
        chunk_release = threading.Event()
        chunk_closed = threading.Event()

        class _ClosableBlockingChunkIter:
            def __iter__(self) -> _ClosableBlockingChunkIter:
                return self

            def __next__(self) -> str:
                chunk_entered.set()
                chunk_release.wait(timeout=5.0)
                return "/vtb-chunk-after-cancel"

            def close(self) -> None:
                chunk_closed.set()
                raise RuntimeError("close error logged via debug")

        lease_chunk = await transport.acquire(worker_id=41012)
        chunk_stream = transport.stream_dbrpc(
            3,
            None,
            lease=lease_chunk,
            chunk_source=_ClosableBlockingChunkIter(),
        )
        chunk_task = asyncio.create_task(anext(chunk_stream))
        while not chunk_entered.is_set():
            await asyncio.sleep(0.005)
        chunk_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await chunk_task
        chunk_release.set()
        assert chunk_closed.is_set() is True
        assert chunk_stream._chunk_iter is None
        assert lease_chunk.quarantined is True
        await transport.dispose_quarantined(lease_chunk)
    finally:
        await transport.close()
