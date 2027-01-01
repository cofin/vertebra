"""Tests for the native FFI bridge."""

import asyncio
import base64
import contextvars
import gc
import importlib
import importlib.util
import io
import sys
import sysconfig
import threading
import time
import weakref
from pathlib import Path
from typing import Any, cast

import msgspec
import pytest

import vertebra._vertebra as _native
from vertebra._testing import TestResponseSink as _ResponseSink
from vertebra._testing import sse_capture, sse_captured
from vertebra._vertebra import (
    DISCOVERY_HANDLER_ID,
    MOUNT_HANDLER_BASE,
    STREAM_FLAG_ERROR,
    STREAM_FLAG_FINAL,
    STREAM_FLAG_HEADERS_SENT,
    STREAM_FLAG_STREAMING,
    STREAM_FLAG_TRAILERS,
    AsgiScopeIterator,
    GrpcResponseStream,
    Headers,
    HeadersIterator,
    ReadyAwaitable,
    Request,
    RequestBatch,
    RequestBatchIterator,
    RequestTask,
    Response,
    RouteMatchResult,
    Router,
    RsgiHttpProtocol,
    RsgiHttpReader,
    RsgiHttpWriter,
    RsgiSyncHttpReader,
    RsgiSyncHttpWriter,
    TaskAwaitable,
    TaskPanicError,
    TopicSubscription,
    WsgiEnviron,
    WsgiEnvironIterator,
    WsgiStartResponse,
    active_request_tasks,
    cancel_request_sleep,
    discovery_withdraw,
    drive_asgi_batch,
    drive_native_batch,
    drive_rsgi_batch,
    get_request_notify_fd,
    grpc_timeout_seconds,
    hydrate_one_vectorcall,
    init_transport,
    max_stream_frame_payload,
    normalize_request_path,
    prepare_request_sleep,
    set_stream_sink,
    sse_close_topic,
    sse_drain_detached,
    sse_end_topic,
    sse_hub_ready,
    sse_open_topic,
    sse_publish,
    sse_push_detached,
    submit_batch_raw,
    submit_stream_frame,
    submit_topic_subscription,
)
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig
from vertebra.server.dispatch.batch import (
    BatchDispatchPlan,
    dispatch_batch,
)
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.server.loops import EventLoopPool


def test_native_bridge_exports() -> None:
    exports = set(vars(_native))
    assert "_testing" not in _native.__all__
    assert {"encode_pg_jsonb", "uuid4_u128", "uuid7_u128", "submit_batch_raw"} <= exports
    assert not exports.intersection(
        {
            "SyntheticWebTransportPeer",
            "SyntheticWebTransportStreamPeer",
            "TestResponseSink",
            "decode_alloydb_metadata_response",
            "sse_capture",
            "sse_captured",
            "stream_file_chunks",
            "strip_pg_jsonb_header",
            "submit_results",
            "synthetic_webtransport_pair",
            "uuid4_hex",
            "uuid4_str",
            "uuid7_str",
        }
    )


@pytest.mark.parametrize(
    "symbol_name",
    [
        "SyntheticWebTransportPeer",
        "SyntheticWebTransportStreamPeer",
        "TestResponseSink",
        "sse_capture",
        "sse_captured",
        "synthetic_webtransport_pair",
    ],
)
def test_native_testing_helper_exports(symbol_name: str) -> None:
    testing_module = importlib.import_module("vertebra._testing")
    assert symbol_name in testing_module.__all__
    symbol = getattr(testing_module, symbol_name)
    assert symbol is getattr(vars(_native)["_testing"], symbol_name)
    assert symbol.__module__ == "vertebra._testing"


def test_vertebra_response_construct_basic() -> None:
    r = Response(status=200, body=b"ok")
    assert r.status == 200
    assert bytes(r.body) == b"ok"
    assert r.request_id == 0


def test_vertebra_response_construct_empty_body() -> None:
    r = Response(status=404)
    assert r.status == 404
    assert bytes(r.body) == b""


def test_vertebra_response_construct_with_headers_dict() -> None:
    r = Response(
        status=200,
        body=b"data",
        headers={"content-type": "text/plain"},
    )
    assert r.status == 200
    hdrs = list(r.headers)
    assert len(hdrs) == 1
    assert hdrs[0][0] == b"content-type"
    assert hdrs[0][1] == b"text/plain"


def test_vertebra_response_construct_with_headers_list() -> None:
    r = Response(
        status=200,
        headers=[("x-custom", "value")],
    )
    hdrs = list(r.headers)
    assert hdrs[0][0] == b"x-custom"


def test_vertebra_response_request_id_set() -> None:
    r = Response(status=200, request_id=42)
    assert r.request_id == 42


def test_vertebra_response_request_id_mutated_in_place() -> None:
    r = Response(status=200, body=b"ok", headers=[("x-test", "1")])
    assert r.request_id == 0
    r.request_id = 99
    assert r.request_id == 99
    assert list(r.headers) == [(b"x-test", b"1")]


def test_vertebra_response_repr() -> None:
    r = Response(status=200, body=b"hi", request_id=7)
    rep = repr(r)
    assert "200" in rep
    assert "7" in rep


def test_non_blocking_dispatch() -> None:
    init_transport()
    scheduler = EventLoopPool(size=1)

    async def slow_handler() -> bytes:
        await asyncio.sleep(0.1)
        return b"slow"

    spec = compile_handler_spec(slow_handler)
    assert isinstance(hash(spec), int)
    batch = [
        Request.from_parts("GET", "/slow/1", request_id=1, handler_id=1),
        Request.from_parts("GET", "/slow/2", request_id=2, handler_id=1),
    ]
    partitioned = BatchDispatchPlan(async_native=[(0, batch[0], spec), (1, batch[1], spec)])
    untyped_plan: Any = partitioned
    with pytest.raises(AttributeError):
        untyped_plan.async_native = []

    try:
        start = time.monotonic()
        dispatch_batch(partitioned, [], scheduler)
        elapsed = time.monotonic() - start

        assert elapsed < 0.05
    finally:
        scheduler.stop()


def test_dekker_request_sleep_helpers_roundtrip() -> None:
    """Verify prepare_request_sleep and cancel_request_sleep execute cleanly on a claimed worker thread."""
    init_transport()
    outcome: list[tuple[int, bool]] = []

    def _run_claimed() -> None:
        fd = get_request_notify_fd()
        should_sleep = prepare_request_sleep()
        cancel_request_sleep()
        outcome.append((fd, should_sleep))

    worker = threading.Thread(target=_run_claimed)
    worker.start()
    worker.join(timeout=5.0)
    assert len(outcome) == 1
    fd, should_sleep = outcome[0]
    assert isinstance(should_sleep, bool)
    if sys.platform == "win32":
        assert fd == -1
        assert should_sleep is False
    else:
        assert fd >= 0
        assert should_sleep is True


def test_async_bridge_exports_preserved() -> None:
    """Verify vertebra._vertebra exports ReadyAwaitable, TaskAwaitable, and TaskPanicError."""
    assert issubclass(TaskPanicError, RuntimeError)
    assert hasattr(TaskAwaitable, "__await__")
    assert hasattr(ReadyAwaitable, "__await__")
    assert hasattr(ReadyAwaitable, "__iter__")
    assert hasattr(ReadyAwaitable, "__next__")


@pytest.mark.parametrize(
    "invalid_flags",
    [
        0,
        STREAM_FLAG_FINAL,
        STREAM_FLAG_HEADERS_SENT,
        STREAM_FLAG_TRAILERS,
        STREAM_FLAG_ERROR,
    ],
)
def test_submit_stream_frame_rejects_missing_streaming_flag(invalid_flags: int) -> None:
    """Verify submit_stream_frame raises ValueError when STREAM_FLAG_STREAMING is absent."""
    init_transport()
    with pytest.raises(ValueError, match="STREAM_FLAG_STREAMING"):
        submit_stream_frame(1, 200, invalid_flags, None, b"chunk")


def test_submit_stream_frame_missing_sink_raises_runtime_error() -> None:
    """Verify submit_stream_frame raises RuntimeError when no stream sink is registered."""
    init_transport()
    set_stream_sink(None)
    with pytest.raises(RuntimeError, match="stream"):
        submit_stream_frame(
            1,
            200,
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
            [(b"content-type", b"text/plain")],
            b"chunk",
        )


@pytest.mark.parametrize(
    ("headers_in", "body_in", "flags_in", "accept", "expected_headers"),
    [
        (
            [("content-type", "text/event-stream"), (b"x-stream", b"1")],
            memoryview(b"data: hello\r\n\r\n"),
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
            True,
            [(b"content-type", b"text/event-stream"), (b"x-stream", b"1")],
        ),
        (
            None,
            b"final-chunk",
            STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL,
            True,
            [],
        ),
        (
            [(b"x-trailer", b"ok")],
            b"",
            STREAM_FLAG_STREAMING | STREAM_FLAG_TRAILERS | STREAM_FLAG_FINAL,
            False,
            [(b"x-trailer", b"ok")],
        ),
    ],
)
def test_submit_stream_frame_embedded_delivery_and_closed_client(
    headers_in: Any,
    body_in: bytes | memoryview,
    flags_in: int,
    accept: bool,
    expected_headers: list[tuple[bytes, bytes]],
) -> None:
    """Verify embedded stream sink delivery and ConnectionResetError on StreamDelivery::Closed."""
    init_transport()
    delivered: list[tuple[int, int, int, list[tuple[bytes, bytes]], bytes]] = []

    def sink(
        req_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]],
        body: bytes,
    ) -> bool:
        delivered.append((req_id, status, flags, headers, body))
        return accept

    set_stream_sink(sink)
    try:
        if accept:
            submit_stream_frame(55, 200, flags_in, headers_in, body_in)
            assert delivered == [(55, 200, flags_in, expected_headers, bytes(body_in))]
        else:
            with pytest.raises(ConnectionResetError):
                submit_stream_frame(55, 200, flags_in, headers_in, body_in)
            assert len(delivered) == 1
    finally:
        set_stream_sink(None)


def test_submit_stream_frame_splits_payload_above_max_stream_frame_payload() -> None:
    """Verify payloads exceeding max_stream_frame_payload split cleanly across consecutive frames."""
    init_transport()
    max_payload = max_stream_frame_payload()
    assert max_payload > 65536
    payload = b"x" * (max_payload * 2 + 29)
    delivered: list[tuple[int, int, int, list[tuple[bytes, bytes]], bytes]] = []

    def sink(
        req_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]],
        body: bytes,
    ) -> bool:
        delivered.append((req_id, status, flags, headers, body))
        return True

    set_stream_sink(sink)
    try:
        submit_stream_frame(
            88,
            200,
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT | STREAM_FLAG_FINAL,
            [("content-type", "application/octet-stream")],
            payload,
        )
        assert len(delivered) == 3
        assert delivered[0][2] == (STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT)
        assert delivered[0][3] == [(b"content-type", b"application/octet-stream")]
        assert delivered[1][2] == STREAM_FLAG_STREAMING
        assert delivered[1][3] == []
        assert delivered[2][2] == (STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL)
        assert delivered[2][3] == []
        assert b"".join(item[4] for item in delivered) == payload
    finally:
        set_stream_sink(None)


def test_msgspec_decoder_cache_collects_dynamic_struct_class() -> None:
    """Verify dynamic msgspec.Struct types cached by msgspec_bridge collect after gc.collect()."""

    def _decode_dynamic() -> weakref.ref[type[Any]]:
        class DynamicPayload(msgspec.Struct):
            value: int

        req = Request.from_parts("POST", "/dynamic", b'{"value": 42}')
        decoded = req.decode_msgspec(DynamicPayload, "json")
        assert decoded.value == 42
        hydrated = hydrate_one_vectorcall(DynamicPayload, (7,))
        assert hydrated.value == 7
        return weakref.ref(DynamicPayload)

    cls_ref = _decode_dynamic()
    gc.collect()
    assert cls_ref() is None

    generic_req = Request.from_parts("POST", "/generic", b"[1, 2, 3]")
    assert generic_req.decode_msgspec(list[int], "json") == [1, 2, 3]


def test_request_task_breaks_self_referential_cycle_on_gc() -> None:
    """Verify _RequestTask cyclic GC hooks collect unfinished self-referential tasks."""

    class _CycleMarker:
        coro: Any = None

    def _spawn_cyclic_request_task() -> weakref.ref[_CycleMarker]:
        loop = asyncio.new_event_loop()
        marker = _CycleMarker()
        marker_ref = weakref.ref(marker)

        async def _runner() -> None:
            fut = loop.create_future()

            async def _self_referential_handler() -> bytes:
                _ = marker
                await fut
                return b"unreachable"

            coro = _self_referential_handler()
            marker.coro = coro
            tasks_before = asyncio.all_tasks(loop)
            drive_native_batch([(77, coro)])
            for task in asyncio.all_tasks(loop) - tasks_before:
                cast("Any", task)._log_destroy_pending = False

        try:
            loop.run_until_complete(_runner())
        finally:
            loop.close()
        return marker_ref

    marker_ref = _spawn_cyclic_request_task()
    gc.collect()
    assert marker_ref() is None
    assert active_request_tasks() == 0


async def test_request_task_full_asyncio_contract() -> None:
    """Verify _RequestTask implements cancel before first wait, uncancel, await, stack inspection, callbacks, and repr."""
    init_transport()
    loop = asyncio.get_running_loop()
    gate = asyncio.Event()
    started = asyncio.Event()
    captured: list[Any] = []
    callback_events: list[str] = []

    async def _cancel_before_wait() -> bytes:
        task: object = asyncio.current_task()
        assert isinstance(task, RequestTask)
        captured.append(task)
        assert task.get_loop() is loop
        assert task.done() is False
        assert task.cancelled() is False
        with pytest.raises(asyncio.InvalidStateError):
            task.result()
        with pytest.raises(asyncio.InvalidStateError):
            task.exception()
        assert task.cancel("early-cancel") is True
        assert task.cancelling() == 1
        assert task.uncancel() == 0
        assert task.cancelling() == 0
        assert task.cancel("before-first-yield") is True
        assert task.cancelling() == 1
        try:
            await gate.wait()
        except asyncio.CancelledError as exc:
            assert exc.args == ("before-first-yield",)
            raise
        return b"unreachable"

    async def _inspect_and_finish() -> bytes:
        task: object = asyncio.current_task()
        assert isinstance(task, RequestTask)
        captured.append(task)
        task.set_name(12345)
        assert task.get_name() == "12345"
        assert "12345" in repr(task)
        assert weakref.ref(task)() is task

        def _removable(_done: Any) -> None:
            callback_events.append("removed")

        task.add_done_callback(_removable)
        assert task.remove_done_callback(_removable) == 1
        task.add_done_callback(lambda _done: callback_events.append("done"))
        started.set()
        await gate.wait()
        return b"ok"

    before = asyncio.all_tasks(loop)
    with _ResponseSink() as sink:
        drive_native_batch([(501, _cancel_before_wait(), 200), (502, _inspect_and_finish(), 200)], loop_obj=loop)
        await asyncio.wait_for(started.wait(), timeout=2.0)
        inspect_task = captured[1]
        assert active_request_tasks() >= 1
        assert inspect_task._get_snapshot() == (False, False, None, None)
        assert inspect_task in asyncio.all_tasks(loop) - before
        stack = inspect_task.get_stack()
        assert len(stack) >= 1
        buf = io.StringIO()
        inspect_task.print_stack(file=buf)
        assert "12345" in buf.getvalue()
        gate.set()
        cancel_task = captured[0]
        gathered = await asyncio.gather(cancel_task, return_exceptions=True)
        assert isinstance(gathered[0], asyncio.CancelledError)
        assert cancel_task.cancelled() is True
        assert cancel_task._cancel_message == "before-first-yield"
        assert cancel_task._get_snapshot() == (True, True, None, None)
        assert await asyncio.wait_for(inspect_task, timeout=2.0) == b"ok"
        assert inspect_task._get_snapshot() == (True, False, b"ok", None)
        assert inspect_task.done() is True
        assert inspect_task.exception() is None
    await asyncio.sleep(0)
    assert callback_events == ["done"]
    assert active_request_tasks() == 0
    responses = sink.raw_responses
    assert any(req_id == 502 and body == b"ok" for req_id, _, _, body in responses)


def test_request_task_cancelled_cycle_is_collected_by_gc() -> None:
    """Cancelled _RequestTask holding a local self-reference in its traceback frame is collected by GC."""
    init_transport()

    class _Marker:
        pass

    def _run_cancelled_cycle() -> tuple[weakref.ref[_Marker], weakref.ref[Any]]:
        loop = asyncio.new_event_loop()
        marker = _Marker()
        marker_ref = weakref.ref(marker)
        task_ref_box: list[weakref.ref[Any]] = []

        async def _driver() -> None:
            gate = asyncio.Event()

            async def _handler() -> bytes:
                self_task = asyncio.current_task()
                assert self_task is not None
                task_ref_box.append(weakref.ref(self_task))
                _ = (marker, self_task)
                await gate.wait()
                return b"never"

            with _ResponseSink():
                drive_native_batch([(901, _handler(), 200)], loop_obj=loop)
                await asyncio.sleep(0)
                t = task_ref_box[0]()
                assert t is not None
                t.cancel("gc-check")
                await asyncio.gather(t, return_exceptions=True)

        try:
            loop.run_until_complete(_driver())
        finally:
            loop.close()
        return marker_ref, task_ref_box[0]

    marker_ref, task_ref = _run_cancelled_cycle()
    gc.collect()
    assert marker_ref() is None
    assert task_ref() is None
    assert active_request_tasks() == 0


async def test_request_task_self_await_callback_context_and_remove_safety() -> None:
    """_RequestTask rejects self-await, preserves callback ContextVar, and survives __eq__ errors on removal."""
    init_transport()
    loop = asyncio.get_running_loop()
    var: contextvars.ContextVar[str] = contextvars.ContextVar("req_cb_ctx", default="root")
    gate = asyncio.Event()
    started = asyncio.Event()
    self_await_errors: list[str] = []
    cb_seen: list[tuple[str, str]] = []
    captured: list[Any] = []

    async def _self_awaiter() -> bytes:
        current: object = asyncio.current_task()
        assert isinstance(current, RequestTask)
        try:
            await current
        except RuntimeError as exc:
            self_await_errors.append(str(exc))
        return b"done"

    async def _callback_holder() -> bytes:
        current: object = asyncio.current_task()
        assert isinstance(current, RequestTask)
        captured.append(current)
        started.set()
        await gate.wait()
        return b"ok"

    class _ExplodingEq:
        def __call__(self, _done: Any) -> None:
            cb_seen.append(("exploding", var.get()))

        def __eq__(self, _other: object) -> bool:
            raise ValueError("eq boom")

    async def _inline_cancel() -> bytes:
        current: object = asyncio.current_task()
        assert isinstance(current, RequestTask)
        captured.append(current)
        current.cancel("inline-stop")
        return b"ignored"

    with _ResponseSink():
        drive_native_batch([(902, _self_awaiter(), 200), (903, _callback_holder(), 200)], loop_obj=loop)
        await asyncio.wait_for(started.wait(), timeout=2.0)
        holder = captured[0]

        ctx_token = var.set("caller-ctx")
        try:
            holder.add_done_callback(lambda _done: cb_seen.append(("first", var.get())))
            holder.add_done_callback(_ExplodingEq())
            holder.add_done_callback(lambda _done: cb_seen.append(("second", var.get())))
        finally:
            var.reset(ctx_token)

        with pytest.raises(ValueError, match="eq boom"):
            holder.remove_done_callback(object())

        gate.set()
        assert await holder == b"ok"
        await asyncio.sleep(0)

        drive_native_batch([(904, _inline_cancel(), 200)], loop_obj=loop)

    assert len(self_await_errors) == 1
    assert "Task cannot await on itself" in self_await_errors[0]
    assert cb_seen == [("first", "caller-ctx"), ("exploding", "caller-ctx"), ("second", "caller-ctx")]
    assert captured[1].cancelled() is True
    assert active_request_tasks() == 0


def test_drive_batches_on_stopped_loop_provide_current_task() -> None:
    """Stopped-loop calls to drive_native_batch, drive_asgi_batch, and drive_rsgi_batch run inside a task."""
    init_transport()
    loop = asyncio.new_event_loop()
    observed: list[tuple[str, bool]] = []
    try:

        async def _native_handler() -> bytes:
            async with asyncio.timeout(5.0):
                observed.append(("native", asyncio.current_task() is not None))
                await asyncio.sleep(0)
            return b"native"

        async def _asgi(scope: Any, _receive: Any, send: Any) -> None:
            _ = scope
            async with asyncio.timeout(5.0):
                observed.append(("asgi", asyncio.current_task() is not None))
                await asyncio.sleep(0)
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"asgi"})

        async def _rsgi(scope: Any, proto: Any) -> None:
            _ = scope
            async with asyncio.timeout(5.0):
                observed.append(("rsgi", asyncio.current_task() is not None))
                await asyncio.sleep(0)
            proto.write_bytes(200, [], b"rsgi")

        with _ResponseSink() as sink:
            drive_native_batch([(601, _native_handler(), 200)], loop_obj=loop)
            drive_asgi_batch(_asgi, [Request.from_parts("GET", "/a", b"", request_id=602)], loop_obj=loop)
            drive_rsgi_batch(_rsgi, [Request.from_parts("GET", "/r", b"", request_id=603)], loop_obj=loop)
        bodies = {req_id: body for req_id, _, _, body in sink.raw_responses}
        assert bodies == {601: b"native", 602: b"asgi", 603: b"rsgi"}
        assert observed == [("native", True), ("asgi", True), ("rsgi", True)]
        assert active_request_tasks() == 0
    finally:
        loop.close()


@pytest.mark.parametrize(
    ("offset", "length", "expected_body"),
    [
        (None, None, b"abcdefgh"),
        (None, 4, b"abcd"),
        (5, None, b"fgh"),
        (2, 4, b"cdef"),
        (2**64 - 4, 16, None),
    ],
)
def test_response_from_file_checks_range_overflow(
    tmp_path: Path,
    offset: int | None,
    length: int | None,
    expected_body: bytes | None,
) -> None:
    """Verify Response.from_file reads valid ranges and raises OverflowError on u64 overflow."""
    payload_path = tmp_path / "range_payload.bin"
    payload_path.write_bytes(b"abcdefgh")
    if expected_body is None:
        with pytest.raises(OverflowError):
            Response.from_file(str(payload_path), offset=offset, length=length)
    else:
        resp = Response.from_file(str(payload_path), offset=offset, length=length)
        assert resp.body == expected_body


@pytest.mark.parametrize(
    ("symbol_name", "expected_present"),
    [
        ("submit_results", False),
        ("submit_response", False),
        ("submit_response_raw", False),
        ("submit_raw_response", False),
        ("submit_batch_raw", True),
        ("submit_stream_frame", True),
        ("Router", True),
        ("RouteMatchResult", True),
        ("normalize_request_path", True),
        ("discovery_withdraw", True),
        ("DISCOVERY_HANDLER_ID", True),
        ("MOUNT_HANDLER_BASE", True),
    ],
)
def test_native_transport_and_router_surface_exports(symbol_name: str, expected_present: bool) -> None:
    """Verify legacy submit exports are absent and Chapter 01 native symbols are exported."""
    assert hasattr(_native, symbol_name) is expected_present


def test_init_transport_rejects_removed_sizing_arguments_and_router_sanity() -> None:
    """Verify init_transport rejects dead sizing args and Router/RouteMatchResult work at the public seam."""
    init_transport("inprocess")
    with pytest.raises(TypeError):
        cast("Any", init_transport)("inprocess", 4096)

    router = Router()
    router.add_route("GET", "/items/{item_id:int}", 7)
    result = router.resolve("GET", "//items//42/")
    assert isinstance(result, RouteMatchResult)
    assert result.kind == "found"
    assert result.handler_id == 7
    assert result.params == [("item_id", "42")]
    assert normalize_request_path("//items//42/") == "/items/42"
    assert isinstance(DISCOVERY_HANDLER_ID, int)
    assert isinstance(MOUNT_HANDLER_BASE, int)
    assert callable(discovery_withdraw)


@pytest.mark.parametrize("as_memoryview", [False, True])
def test_submit_stream_frame_and_batch_raw_copy_writable_buffer_before_mutation(as_memoryview: bool) -> None:
    """Verify submit_stream_frame and submit_batch_raw copy writable buffers so post-submit edits cannot leak."""
    init_transport()
    chunk_unit = b"initial-mutable-body"
    repeat_count = (max_stream_frame_payload() // len(chunk_unit)) + 16
    original = chunk_unit * repeat_count
    mutated = b"mutated-after-submit" * repeat_count
    mutable = bytearray(original)
    body_arg: bytearray | memoryview = memoryview(mutable) if as_memoryview else mutable
    delivered: list[tuple[int, int, int, list[tuple[bytes, bytes]], bytes]] = []

    def sink(
        req_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]],
        body: bytes,
    ) -> bool:
        delivered.append((req_id, status, flags, headers, body))
        mutable[:] = mutated
        return True

    set_stream_sink(sink)
    try:
        submit_stream_frame(
            901,
            200,
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT | STREAM_FLAG_FINAL,
            [("x-mode", "mutable")],
            body_arg,
        )
        mutable[:] = mutated
        assert len(delivered) >= 2
        assert delivered[0][0] == 901
        assert delivered[0][1] == 200
        assert delivered[0][3] == [(b"x-mode", b"mutable")]
        assert b"".join(item[4] for item in delivered) == original
    finally:
        set_stream_sink(None)

    batch_mutable = bytearray(b"batch-mutable-payload")
    batch_arg: bytearray | memoryview = memoryview(batch_mutable) if as_memoryview else batch_mutable
    submit_batch_raw([(902, 200, batch_arg)])
    batch_mutable[:] = b"X" * len(batch_mutable)


@pytest.mark.parametrize(
    "native_cls",
    [
        Request,
        Headers,
        HeadersIterator,
        RequestBatch,
        RequestBatchIterator,
        RouteMatchResult,
        AsgiScopeIterator,
        WsgiEnviron,
        WsgiEnvironIterator,
        WsgiStartResponse,
        RsgiHttpReader,
        RsgiHttpWriter,
        RsgiSyncHttpReader,
        RsgiSyncHttpWriter,
        ReadyAwaitable,
    ],
)
def test_internal_native_classes_reject_direct_instantiation(native_cls: type[Any]) -> None:
    """Verify internal native classes without constructors raise TypeError on instantiation."""
    with pytest.raises(TypeError):
        native_cls()


@pytest.mark.parametrize("as_memoryview", [False, True])
def test_rsgi_protocol_write_bytes_accepts_buffer(as_memoryview: bool) -> None:
    """Verify RsgiHttpProtocol.write_bytes accepts bytearray and memoryview buffers."""
    mutable = bytearray(b"rsgi-buffer-payload")
    body_arg: bytearray | memoryview = memoryview(mutable) if as_memoryview else mutable
    proto = RsgiHttpProtocol(body=b"", request_id=915)
    proto.write_bytes(200, [("content-type", "text/plain")], body_arg)
    mutable[:] = b"mutated-rsgi-buffer"
    resp = proto.take_response()
    assert resp.status == 200
    assert resp.request_id == 915
    assert resp.body == b"rsgi-buffer-payload"
    assert resp.headers == [(b"content-type", b"text/plain")]


type CapturedFrame = tuple[int, int, int, dict[bytes, bytes], bytes]


class StreamCapture:
    """Embedded stream sink that records frames and answers with ``accept``."""

    def __init__(self) -> None:
        self.frames: list[CapturedFrame] = []
        self.accept = True

    def __call__(
        self,
        req_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]],
        body: bytes,
    ) -> bool:
        self.frames.append((req_id, status, flags, dict(headers), body))
        return self.accept


@pytest.fixture
def stream_capture() -> Any:
    """Install a recording embedded stream sink for one test."""
    init_transport()
    capture = StreamCapture()
    set_stream_sink(capture)
    yield capture
    set_stream_sink(None)


def _lpm(payload: bytes) -> bytes:
    return b"\x00" + len(payload).to_bytes(4, "big") + payload


_FIRST = STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT
_END = STREAM_FLAG_STREAMING | STREAM_FLAG_TRAILERS | STREAM_FLAG_FINAL


@pytest.mark.parametrize("payload", [b"", b"x" * 512, memoryview(b"view-payload")])
def test_grpc_response_stream_reply_emits_headers_message_and_trailers(
    stream_capture: StreamCapture, payload: bytes | memoryview
) -> None:
    """``reply`` sends one headers+message frame and one OK trailers frame."""
    stream = GrpcResponseStream(7)
    stream.reply(payload)
    assert stream_capture.frames == [
        (7, 200, _FIRST, {b"content-type": b"application/grpc+proto"}, _lpm(bytes(payload))),
        (7, 200, _END, {b"grpc-status": b"0"}, b""),
    ]
    assert stream.finished
    assert stream.messages_sent == 1
    assert not stream.closed


def test_grpc_response_stream_streams_then_finishes_with_status(stream_capture: StreamCapture) -> None:
    """Three messages share one headers frame; ``finish`` carries status and message."""
    stream = GrpcResponseStream(8, "application/grpc")
    for item in (b"a", b"bb", b"ccc"):
        stream.send(item)
    stream.finish(5, "missing task")
    flags = [frame[2] for frame in stream_capture.frames]
    assert flags == [_FIRST, STREAM_FLAG_STREAMING, STREAM_FLAG_STREAMING, _END]
    assert stream_capture.frames[0][3] == {b"content-type": b"application/grpc"}
    assert [frame[4] for frame in stream_capture.frames[:3]] == [_lpm(b"a"), _lpm(b"bb"), _lpm(b"ccc")]
    assert stream_capture.frames[3][3] == {b"grpc-status": b"5", b"grpc-message": b"missing%20task"}
    assert stream.messages_sent == 3


def test_grpc_response_stream_concurrent_first_sends_put_headers_first(stream_capture: StreamCapture) -> None:
    """A send racing the first send waits until the headers frame is submitted."""
    stream = GrpcResponseStream(14)
    sending = threading.Event()

    def race() -> None:
        sending.set()
        stream.send(b"second")

    racer = threading.Thread(target=race)
    recorded = stream_capture.frames

    def sink(req_id: int, status: int, flags: int, headers: list[tuple[bytes, bytes]], body: bytes) -> bool:
        if flags == _FIRST:
            racer.start()
            assert sending.wait(5)
        recorded.append((req_id, status, flags, dict(headers), body))
        return True

    set_stream_sink(sink)
    stream.send(b"first")
    racer.join(5)
    assert [(frame[2], frame[4]) for frame in recorded] == [
        (_FIRST, _lpm(b"first")),
        (STREAM_FLAG_STREAMING, _lpm(b"second")),
    ]


def test_grpc_response_stream_finish_without_messages_sends_headers_first(stream_capture: StreamCapture) -> None:
    """An error before any message goes out as a headers frame, then trailers."""
    stream = GrpcResponseStream(9)
    stream.finish(3)
    assert stream_capture.frames == [
        (9, 200, _FIRST, {b"content-type": b"application/grpc+proto"}, b""),
        (9, 200, _END, {b"grpc-status": b"3"}, b""),
    ]


def test_grpc_response_stream_encodes_status_details(stream_capture: StreamCapture) -> None:
    """``details`` is sent as unpadded base64 in ``grpc-status-details-bin``."""
    details = b"\x08\x05\x12\x07missing"
    GrpcResponseStream(10).finish(5, "", details)
    encoded = stream_capture.frames[-1][3][b"grpc-status-details-bin"]
    assert b"=" not in encoded
    assert base64.b64decode(encoded + b"=" * (-len(encoded) % 4)) == details


def test_grpc_response_stream_rejects_oversize_and_reuse(stream_capture: StreamCapture) -> None:
    """Oversize messages and calls after ``finish`` raise without submitting frames."""
    stream = GrpcResponseStream(11, max_message_bytes=4)
    with pytest.raises(ValueError, match="max_message_bytes"):
        stream.send(b"12345")
    assert stream_capture.frames == []
    stream.reply(b"1234")
    with pytest.raises(RuntimeError, match="finished"):
        stream.send(b"x")
    with pytest.raises(RuntimeError, match="finished"):
        stream.finish()
    with pytest.raises(ValueError, match="outside 0 through 16"):
        GrpcResponseStream(12).finish(17)
    assert len(stream_capture.frames) == 2


def test_grpc_response_stream_reports_closed_peer(stream_capture: StreamCapture) -> None:
    """A closed delivery raises ``ConnectionResetError`` and ``finish`` stays silent."""
    stream_capture.accept = False
    stream = GrpcResponseStream(13)
    with pytest.raises(ConnectionResetError):
        stream.send(b"x")
    assert stream.closed
    assert not stream.finished
    stream.finish(2, "late")
    assert len(stream_capture.frames) == 1


def test_grpc_response_stream_closed_after_sink_reports_close(stream_capture: StreamCapture) -> None:
    """``closed`` probes the ingress in open and streaming states and caches a closed result."""
    stream = GrpcResponseStream(14)
    closed_initial = stream.closed
    assert not closed_initial
    assert stream_capture.frames == [(14, 200, STREAM_FLAG_STREAMING, {}, b"")]
    stream.send(b"x")
    closed_after_send = stream.closed
    assert not closed_after_send
    assert stream_capture.frames[-1] == (14, 200, STREAM_FLAG_STREAMING, {}, b"")
    stream_capture.accept = False
    assert stream.closed
    probes = len(stream_capture.frames)
    assert stream.closed
    assert len(stream_capture.frames) == probes
    with pytest.raises(ConnectionResetError):
        stream.send(b"y")

    stream_capture.accept = False
    open_closed_stream = GrpcResponseStream(15)
    assert open_closed_stream.closed
    with pytest.raises(ConnectionResetError):
        open_closed_stream.send(b"z")

    stream_capture.accept = True
    unbounded = GrpcResponseStream(16, max_message_bytes=None)
    unbounded.reply(b"a" * 32)
    assert unbounded.finished
    with pytest.raises(ValueError, match="max_message_bytes"):
        GrpcResponseStream(17, max_message_bytes=0)
    with pytest.raises(ValueError, match="max_message_bytes"):
        GrpcResponseStream(18, max_message_bytes=True)
    with pytest.raises(ValueError, match="max_message_bytes"):
        GrpcResponseStream(19, max_message_bytes=False)


def test_grpc_response_stream_closed_returns_false_when_finished_during_probe(
    stream_capture: StreamCapture,
) -> None:
    """Concurrent ``finish`` during a ``closed`` probe reports ``False`` rather than peer-closed."""
    stream = GrpcResponseStream(20)
    recorded = stream_capture.frames

    def finish_on_probe(req_id: int, status: int, flags: int, headers: list[tuple[bytes, bytes]], body: bytes) -> bool:
        recorded.append((req_id, status, flags, dict(headers), body))
        if flags == STREAM_FLAG_STREAMING and not headers and not body:
            stream.finish(0)
            return False
        return True

    set_stream_sink(finish_on_probe)
    assert not stream.closed
    assert stream.finished
    assert not stream.closed


@pytest.mark.parametrize(
    ("value", "seconds"),
    [("250m", 0.25), ("2S", 2.0), ("1M", 60.0), ("1H", 3600.0), ("1500u", 0.0015), ("10n", 1e-8)],
)
def test_grpc_timeout_seconds_units(value: str, seconds: float) -> None:
    """``grpc_timeout_seconds`` converts every unit and rejects malformed values."""
    assert grpc_timeout_seconds(value) == pytest.approx(seconds)


@pytest.mark.parametrize("value", ["10X", "", "S", "123456789S"])
def test_grpc_timeout_seconds_rejects_malformed(value: str) -> None:
    """Malformed ``grpc-timeout`` values raise ``ValueError``."""
    with pytest.raises(ValueError, match="grpc-timeout"):
        grpc_timeout_seconds(value)


def test_topic_subscription_is_frozen_and_exposes_fields() -> None:
    """``TopicSubscription`` copies its buffers, exposes read-only fields, and rejects unknown replay modes."""
    prelude = bytearray(b"data: hi\n\n")
    subscription = TopicSubscription("mcp:s1", replay="cursor", cursor="evt-3", prelude=prelude, resume_seq=4)
    prelude[:4] = b"XXXX"
    assert (subscription.topic, subscription.replay, subscription.cursor) == ("mcp:s1", "cursor", "evt-3")
    assert subscription.prelude == b"data: hi\n\n"
    assert subscription.resume_seq == 4
    with pytest.raises(AttributeError):
        cast("Any", subscription).topic = "other"
    with pytest.raises(ValueError, match="replay"):
        TopicSubscription("t", replay=cast("Any", "everything"))
    with pytest.raises(ValueError, match="topic"):
        TopicSubscription("x" * 201)
    with pytest.raises(OverflowError):
        TopicSubscription("t", max_owner_streams=70_000)


@pytest.mark.parametrize("data", [b"payload", "payload", memoryview(b"payload"), bytearray(b"payload")])
def test_sse_publish_accepts_str_bytes_and_memoryview(data: str | bytes | bytearray | memoryview) -> None:
    """``sse_publish`` sends one flagged stream frame whose control block decodes to the call."""
    init_transport()
    sse_capture()
    try:
        assert sse_hub_ready()
        sse_publish("a2a:t1", "", "status", data, pause=True, assign_id=True)
        (frame,) = sse_captured()
        assert frame["flags"] & STREAM_FLAG_STREAMING
        assert frame["request_id"] == 0
        assert (frame["op"], frame["topic"], frame["event"], frame["data"]) == ("event", "a2a:t1", "status", b"payload")
        assert frame["pause"] is True and frame["assign_id"] is True
    finally:
        sse_capture(False)


def test_sse_topic_control_ops_reach_stream_sink() -> None:
    """Open, terminal publish, end, and close each submit one decodable control frame in order."""
    init_transport()
    sse_capture()
    try:
        sse_open_topic("t", owner="o", replay_capacity=8, idle_ttl_ms=500)
        sse_publish("t", "1", "", b"x", terminal=True, seq=9)
        sse_end_topic("t")
        sse_close_topic("t")
        frames = sse_captured()
        assert [frame["op"] for frame in frames] == ["configure", "terminal", "end", "close"]
        assert (frames[0]["owner"], frames[0]["replay_capacity"], frames[0]["idle_ttl_ms"]) == ("o", 8, 500)
        assert frames[1]["seq"] == 9
    finally:
        sse_capture(False)


def test_sse_publish_rejects_bad_topics_and_embedded_frames_skip_the_slot_limit() -> None:
    """An empty topic raises ``ValueError``; an embedded publish larger than one ring slot is still delivered."""
    init_transport()
    sse_capture()
    try:
        with pytest.raises(ValueError, match="empty"):
            sse_publish("", "", "", b"x")
        assert sse_captured() == []
        large = b"x" * (max_stream_frame_payload() + 1)
        sse_publish("t", "", "", large)
        (frame,) = sse_captured()
        assert frame["data"] == large
    finally:
        sse_capture(False)


def test_submit_topic_subscription_sets_attach_flags_and_merges_headers() -> None:
    """The attach frame is first and final, carries the request id, and argument headers win per name."""
    init_transport()
    sse_capture()
    try:
        subscription = TopicSubscription(
            "t", headers=[("x-a", "1"), ("X-B", "2")], rejection=(503, b"{}"), notify_detach=True
        )
        submit_topic_subscription(7, subscription, 201, [(b"x-b", b"3")])
        (frame,) = sse_captured()
        assert frame["op"] == "attach"
        assert frame["flags"] == STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT | STREAM_FLAG_FINAL | (1 << 7)
        assert (frame["request_id"], frame["status"]) == (7, 201)
        assert frame["headers"] == [(b"x-a", b"1"), (b"x-b", b"3")]
        assert (frame["reject_status"], frame["reject_body"]) == (503, b"{}")
        assert frame["detach_channel"] == "__vtb_sse_detach__embedded"
    finally:
        sse_capture(False)


def test_sse_drain_detached_returns_bridge_notices() -> None:
    """Embedded detach notices drain in order and once."""
    init_transport()
    sse_drain_detached()
    sse_push_detached("a")
    sse_push_detached("b")
    assert sse_drain_detached() == ["a", "b"]
    assert sse_drain_detached() == []


def test_sse_hub_ready_reflects_stream_sink_registration() -> None:
    """The hub transport is ready only while an embedded stream sink exists."""
    init_transport()
    sse_capture(False)
    assert sse_hub_ready() is False
    sse_capture()
    try:
        assert sse_hub_ready() is True
    finally:
        sse_capture(False)


@pytest.mark.parametrize(
    ("params", "expected"),
    [
        (None, {}),
        ({}, {}),
        ({"tenant": "red", "task_segment": "t%3A1:cancel"}, {"tenant": "red", "task_segment": "t%3A1:cancel"}),
        ({"name": "café"}, {"name": "café"}),
    ],
)
def test_request_path_params_round_trip_through_the_slab(
    params: dict[str, str] | None, expected: dict[str, str]
) -> None:
    """`Request.path_params` and `headers_dict()` return fresh dicts, including non-ASCII and empty values."""
    request = Request.from_parts(
        "POST",
        "/rest/red/tasks/x?view=1",
        b"payload",
        headers=[("Host", "agent.test"), ("X-Caf\u00e9", "\u00e9t\u00e9"), ("x-trace", "")],
        path_params=params,
    )
    first = request.path_params
    assert first == expected
    first["mutated"] = "yes"
    assert request.path_params == expected
    assert (
        request.headers_dict()
        == request.headers.as_dict()
        == {"host": "agent.test", "x-caf\u00e9": "\u00e9t\u00e9", "x-trace": ""}
    )
    assert request.body == b"payload"
    assert request.query == "view=1"


def test_request_headers_dict_handles_many_headers_and_duplicates() -> None:
    """`Request.headers_dict()` and `Headers.as_dict()` handle >5 headers with last-write-wins duplicates."""
    request = Request.from_parts(
        "GET",
        "/items",
        b"",
        headers=[
            ("Host", "agent.test"),
            ("Accept", "application/json"),
            ("User-Agent", "vertebra-test/1"),
            ("Content-Type", "application/json"),
            ("Authorization", "Bearer token"),
            ("Origin", "https://agent.test"),
            ("X-Custom-One", "first"),
            ("X-Custom-Two", "second"),
            ("X-Custom-One", "override"),
        ],
    )
    expected = {
        "host": "agent.test",
        "accept": "application/json",
        "user-agent": "vertebra-test/1",
        "content-type": "application/json",
        "authorization": "Bearer token",
        "origin": "https://agent.test",
        "x-custom-one": "override",
        "x-custom-two": "second",
    }
    assert request.headers_dict() == request.headers.as_dict() == expected


def test_task_awaitable_future_protocol_and_direct_request_task_resume(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`TaskAwaitable` implements the Future protocol and resumes `_RequestTask` without `loop.create_future`."""
    if importlib.util.find_spec("vertebra.db.adapters.sqlite._native") is None:
        pytest.skip("requires built vertebra.db.adapters.sqlite._native")

    loop = asyncio.new_event_loop()
    created_futures = 0
    orig_create_future = loop.create_future

    def _counting_create_future() -> asyncio.Future[Any]:
        nonlocal created_futures
        created_futures += 1
        return orig_create_future()

    monkeypatch.setattr(loop, "create_future", _counting_create_future)
    driver = AsyncSQLiteDriver(SQLiteConfig(path=":memory:"))
    observed_future_checks: list[bool] = []
    callback_results: list[int] = []

    async def _exercise() -> None:
        nonlocal created_futures
        await driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")
        await driver.execute("INSERT INTO items (id, label) VALUES (1, 'one'), (2, 'two')")

        client = driver._require_client()
        aw_one = client.fetch_value("SELECT id FROM items WHERE id = ?", (1,))
        aw_two = client.fetch_value("SELECT id FROM items WHERE id = ?", (2,))
        assert asyncio.isfuture(aw_one)
        assert asyncio.ensure_future(aw_one) is aw_one
        assert aw_one.get_loop() is loop
        aw_one.add_done_callback(lambda fut: callback_results.append(int(fut.result())))
        vals = await asyncio.gather(aw_one, aw_two)
        assert list(vals) == [1, 2]
        await asyncio.sleep(0)
        assert callback_results == [1]

        init_transport()
        done_fut: asyncio.Future[int] = orig_create_future()
        created_futures = 0
        fifo_events: list[str] = []

        async def _handler() -> bytes:
            aw = client.fetch_value("SELECT label FROM items WHERE id = ?", (2,))
            observed_future_checks.append(asyncio.isfuture(aw) and asyncio.current_task() is not None)
            label = await aw
            done_fut.set_result(created_futures)
            return str(label).encode()

        async def _gc_during_suspend_handler() -> bytes:
            aw: Any = client.fetch_value(
                "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 50000) "
                "SELECT count(*) FROM cnt"
            )
            aw.add_done_callback(lambda _f: fifo_events.append("cb"))
            total = await aw
            fifo_events.append("after_await")
            return str(total).encode()

        with _ResponseSink() as sink:
            drive_native_batch([(777, _handler(), 200), (778, _gc_during_suspend_handler(), 200)], loop_obj=loop)
            gc.collect()
            assert await done_fut == 0
            deadline = time.monotonic() + 5.0
            collected_in_wait = False
            while len(sink.responses) < 2 and time.monotonic() < deadline:
                if not collected_in_wait:
                    gc.collect()
                    collected_in_wait = True
                await asyncio.sleep(0.01)
        assert observed_future_checks == [True]
        assert fifo_events == ["cb", "after_await"]
        by_id = {r.request_id: (r.status, r.body) for r in sink.responses}
        assert by_id == {777: (200, b"two"), 778: (200, b"50000")}

    try:
        loop.run_until_complete(_exercise())
    finally:
        loop.run_until_complete(driver.close())
        loop.close()


async def test_request_task_scope_reuse_isolation() -> None:
    """RequestTaskScope reuses untouched tasks and allocates fresh tasks on strong, weak, or cross-thread capture."""
    init_transport()
    loop = asyncio.get_running_loop()

    untouched_ids: list[int] = []
    strong_tasks: list[Any] = []
    weak_refs: list[weakref.ReferenceType[Any]] = []
    weak_peer_tasks: list[Any] = []
    other_thread_ready = threading.Event()
    other_thread_release = threading.Event()
    other_thread_holder: list[Any] = []
    cross_thread_peer_tasks: list[Any] = []

    async def _untouched() -> bytes:
        task: object = asyncio.current_task()
        assert isinstance(task, RequestTask)
        untouched_ids.append(id(task))
        return b"ok"

    async def _keep_strong() -> bytes:
        task: object = asyncio.current_task()
        assert isinstance(task, RequestTask)
        strong_tasks.append(task)
        return b"ok"

    async def _keep_weak() -> bytes:
        task: object = asyncio.current_task()
        assert isinstance(task, RequestTask)
        weak_refs.append(weakref.ref(task))
        return b"ok"

    async def _observe_after_weak() -> bytes:
        task: object = asyncio.current_task()
        assert isinstance(task, RequestTask)
        weak_peer_tasks.append(task)
        return b"ok"

    def _hold_on_thread(task_obj: Any) -> None:
        other_thread_holder.append(task_obj)
        other_thread_ready.set()
        other_thread_release.wait(timeout=5.0)

    holder_thread: list[threading.Thread] = []

    async def _share_with_thread() -> bytes:
        task: object = asyncio.current_task()
        assert isinstance(task, RequestTask)
        thread = threading.Thread(target=_hold_on_thread, args=(task,))
        thread.start()
        holder_thread.append(thread)
        assert other_thread_ready.wait(timeout=5.0)
        return b"ok"

    async def _observe_after_thread() -> bytes:
        task: object = asyncio.current_task()
        assert isinstance(task, RequestTask)
        cross_thread_peer_tasks.append(task)
        return b"ok"

    with _ResponseSink():
        drive_native_batch([(950, _untouched(), 200), (951, _untouched(), 200)], loop_obj=loop, is_current_loop=True)
        drive_native_batch(
            [(952, _keep_strong(), 200), (953, _keep_strong(), 200)],
            loop_obj=loop,
            is_current_loop=True,
        )
        drive_native_batch(
            [(954, _keep_weak(), 200), (955, _observe_after_weak(), 200)],
            loop_obj=loop,
            is_current_loop=True,
        )
        try:
            drive_native_batch(
                [(956, _share_with_thread(), 200), (957, _observe_after_thread(), 200)],
                loop_obj=loop,
                is_current_loop=True,
            )
            assert len(other_thread_holder) == 1
            assert other_thread_holder[0] is not cross_thread_peer_tasks[0]
            assert other_thread_holder[0].done() is True
            assert other_thread_holder[0].result() is None
        finally:
            other_thread_release.set()
            for thread in holder_thread:
                thread.join(timeout=5.0)

    assert len(untouched_ids) == 2
    if not sysconfig.get_config_var("Py_GIL_DISABLED"):
        assert untouched_ids[0] == untouched_ids[1]
    assert len(strong_tasks) == 2
    assert strong_tasks[0] is not strong_tasks[1]
    assert strong_tasks[0].done() is True
    assert strong_tasks[0].result() is None
    assert strong_tasks[1].done() is True
    assert weak_refs[0]() is not weak_peer_tasks[0]
    assert active_request_tasks() == 0


async def test_request_task_remove_done_callback_reentrant_completion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reentrant completion inside remove_done_callback preserves remaining callbacks and reports scheduling errors."""
    init_transport()
    loop = asyncio.get_running_loop()
    sentinel = object()

    async def _suspend_and_capture() -> tuple[Any, asyncio.Event]:
        gate = asyncio.Event()
        started = asyncio.Event()
        captured: list[Any] = []

        async def _holder() -> bytes:
            captured.append(asyncio.current_task())
            started.set()
            await gate.wait()
            return b"ok"

        drive_native_batch([(960, _holder(), 200)], loop_obj=loop)
        await asyncio.wait_for(started.wait(), timeout=2.0)
        return captured[0], gate

    with _ResponseSink():
        holder, _gate = await _suspend_and_capture()
        called: list[str] = []

        class _MatchBefore:
            def __call__(self, _done: Any) -> None:
                called.append("c0")

            def __eq__(self, other: object) -> bool:
                return other is sentinel

        class _CompleteAndMatch:
            def __call__(self, _done: Any) -> None:
                called.append("c1")

            def __eq__(self, other: object) -> bool:
                holder(asyncio.CancelledError("reentrant"))
                return other is sentinel

        holder.add_done_callback(_MatchBefore())
        holder.add_done_callback(_CompleteAndMatch())
        holder.add_done_callback(lambda _done: called.append("c2"))

        assert holder.remove_done_callback(sentinel) == 1
        await asyncio.sleep(0)
        assert called == ["c1", "c2"]

        holder_err, _gate_err = await _suspend_and_capture()
        unraisable: list[BaseException | None] = []
        monkeypatch.setattr(sys, "unraisablehook", lambda args: unraisable.append(args.exc_value))
        orig_call_soon = loop.call_soon
        err_calls = 0

        def _flaky_call_soon(*args: Any, **kwargs: Any) -> Any:
            nonlocal err_calls
            err_calls += 1
            if err_calls == 1:
                raise RuntimeError("schedule boom")
            return orig_call_soon(*args, **kwargs)

        err_called: list[str] = []

        class _CompleteAndRaise:
            def __call__(self, _done: Any) -> None:
                err_called.append("c1")

            def __eq__(self, _other: object) -> bool:
                holder_err(asyncio.CancelledError("reentrant-err"))
                raise ValueError("eq boom")

        holder_err.add_done_callback(_CompleteAndRaise())
        holder_err.add_done_callback(lambda _done: err_called.append("c2"))
        monkeypatch.setattr(loop, "call_soon", _flaky_call_soon)
        try:
            with pytest.raises(ValueError, match="eq boom"):
                holder_err.remove_done_callback(sentinel)
        finally:
            monkeypatch.setattr(loop, "call_soon", orig_call_soon)
        await asyncio.sleep(0)
        assert any(isinstance(exc, RuntimeError) and "schedule boom" in str(exc) for exc in unraisable)
        assert err_called == ["c2"]

    assert active_request_tasks() == 0
