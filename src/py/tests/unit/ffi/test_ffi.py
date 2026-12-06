"""Tests for the native FFI bridge (Ch6)."""

import asyncio
import base64
import gc
import runpy
import sys
import threading
import time
import weakref
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast

import msgspec
import pytest

from vertebra._vertebra import (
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
    Response,
    RsgiHttpProtocol,
    RsgiTransport,
    TaskAwaitable,
    TaskPanicError,
    WsgiEnviron,
    WsgiEnvironIterator,
    _set_stream_sink,
    _WsgiStartResponse,
    cancel_request_sleep,
    drive_native_batch,
    grpc_timeout_seconds,
    hydrate_one_vectorcall,
    init_transport,
    max_stream_frame_payload,
    prepare_request_sleep,
    submit_raw_response,
    submit_response,
    submit_stream_frame,
)
from vertebra.framework._app import Vertebra, _make_handler_id
from vertebra.framework._router import handler_id
from vertebra.server import worker as server_worker_module
from vertebra.server._dispatch import (
    BatchDispatchPlan,
    dispatch_batch,
)
from vertebra.server._handler_spec import compile_handler_spec
from vertebra.server._loops import EventLoopPool
from vertebra.supervisor import _worker as worker_module
from vertebra.utils.module_loader import import_app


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


@pytest.mark.parametrize(
    ("method", "path", "expected"),
    [
        ("GET", "/hello", 13629070520106334972),
        ("POST", "/api/users", 5612694501581302581),
        ("GET", "/", 14915177997962173262),
        ("DELETE", "/items/{id}", 9853804240848949641),
    ],
)
def test_handler_id_cross_language(method: str, path: str, expected: int) -> None:
    """Verify Python handler IDs match Rust reference values."""
    assert _make_handler_id(method, path) == expected


def test_handler_id_cross_language_routing_module_matches() -> None:
    assert handler_id("GET", "/hello") == _make_handler_id("GET", "/hello")


def test_worker_import_app_valid() -> None:
    app = import_app("vertebra.framework._app:Vertebra")
    assert app is Vertebra


def test_worker_import_app_invalid_format() -> None:
    with pytest.raises(ValueError, match="module:attr"):
        import_app("invalid_no_colon")


def test_worker_main_shm_transport_initialized_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """SHM workers must not initialize the native transport twice."""
    init_calls: list[str] = []
    stop_event = threading.Event()

    def fake_init_transport(*, mode: str = "inprocess", **_: object) -> None:
        init_calls.append(mode)
        if len(init_calls) > 1:
            msg = "transport initialized twice"
            raise RuntimeError(msg)

    def fake_get_batch(timeout_ms: int = 100) -> None:
        del timeout_ms
        stop_event.set()
        return None

    fake_app = SimpleNamespace(_handlers={}, mounts=[])
    orig_worker_cls = server_worker_module.Worker

    def make_worker(handlers: Any, **kwargs: Any) -> Any:
        kwargs["stop_event"] = stop_event
        return orig_worker_cls(handlers, **kwargs)

    monkeypatch.setattr(worker_module, "import_app", lambda app_path: fake_app)
    monkeypatch.setattr(server_worker_module, "Worker", make_worker)
    monkeypatch.setattr(server_worker_module, "init_transport", fake_init_transport)
    monkeypatch.setattr(server_worker_module, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(server_worker_module, "get_batch", fake_get_batch)
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    monkeypatch.setenv("VERTEBRA_APP", "fake.module:app")
    monkeypatch.setenv("VERTEBRA_WORKERS", "1")

    worker_module.main()

    assert init_calls == ["shm"]


def test_worker_main_clears_executor_on_shutdown(monkeypatch: pytest.MonkeyPatch) -> None:
    """Worker lazily allocates ThreadPoolExecutor only when needed and shuts it down on exit."""
    init_calls: list[int] = []
    shutdown_calls: list[bool] = []
    stop_event = threading.Event()
    stop_event.set()

    def blocking_handler() -> bytes:
        return b"ok"

    inline_only_app = Vertebra()

    @inline_only_app.get("/fast")
    def fast_handler() -> bytes:
        return b"ok"

    threaded_app = Vertebra()
    threaded_app.get("/block", sync_to_thread=True)(blocking_handler)

    orig_worker_cls = server_worker_module.Worker

    class FakeExecutor:
        def __init__(self, *_args: object, **_kwargs: object) -> None:
            init_calls.append(1)

        def shutdown(self, *, wait: bool = False) -> None:
            shutdown_calls.append(wait)

    def make_worker(handlers: Any, **kwargs: Any) -> Any:
        kwargs["stop_event"] = stop_event
        return orig_worker_cls(handlers, **kwargs)

    monkeypatch.setattr(server_worker_module, "Worker", make_worker)
    monkeypatch.setattr(server_worker_module, "init_transport", lambda **kwargs: None)
    monkeypatch.setattr(server_worker_module, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(server_worker_module, "ThreadPoolExecutor", FakeExecutor)
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    monkeypatch.setenv("VERTEBRA_APP", "fake.module:app")
    monkeypatch.setenv("VERTEBRA_WORKERS", "1")

    monkeypatch.setattr(worker_module, "import_app", lambda app_path: inline_only_app)
    worker_module.main()
    assert init_calls == []
    assert shutdown_calls == []

    monkeypatch.setattr(worker_module, "import_app", lambda app_path: threaded_app)
    worker_module.main()
    assert len(init_calls) == 1
    assert len(shutdown_calls) == 1
    assert not hasattr(server_worker_module, "_wsgi_executor")


def test_worker_module_executes_main_when_run_as_script(monkeypatch: pytest.MonkeyPatch) -> None:
    """python -m vertebra.supervisor._worker must invoke main()."""
    fake_app = SimpleNamespace(_handlers={}, mounts=[])
    fake_app_module: Any = ModuleType("fake_worker_app")
    fake_app_module.app = fake_app

    run_worker_calls: list[tuple[object, dict[str, object]]] = []

    monkeypatch.setitem(sys.modules, "fake_worker_app", fake_app_module)
    monkeypatch.delitem(sys.modules, "vertebra.supervisor._worker", raising=False)
    monkeypatch.setattr(
        server_worker_module,
        "run_worker",
        lambda handlers, **kwargs: run_worker_calls.append((handlers, kwargs)),
    )
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    monkeypatch.setenv("VERTEBRA_APP", "fake_worker_app:app")
    monkeypatch.setenv("VERTEBRA_WORKERS", "1")

    runpy.run_module("vertebra.supervisor._worker", run_name="__main__")

    assert len(run_worker_calls) == 1
    assert run_worker_calls[0][0] == {}


def test_submit_response_exists() -> None:
    init_transport()
    resp = Response(status=200, body=b"hello", request_id=123)
    submit_response(resp)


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
    """Verify prepare_request_sleep and cancel_request_sleep FFI helpers execute cleanly."""
    init_transport()
    should_sleep = prepare_request_sleep()
    assert isinstance(should_sleep, bool)
    assert should_sleep is True
    cancel_request_sleep()


def test_async_bridge_exports_preserved() -> None:
    """Verify async_bridge.rs exports ReadyAwaitable, TaskAwaitable, and TaskPanicError on vertebra._vertebra."""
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
    _set_stream_sink(None)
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

    _set_stream_sink(sink)
    try:
        if accept:
            submit_stream_frame(55, 200, flags_in, headers_in, body_in)
            assert delivered == [(55, 200, flags_in, expected_headers, bytes(body_in))]
        else:
            with pytest.raises(ConnectionResetError):
                submit_stream_frame(55, 200, flags_in, headers_in, body_in)
            assert len(delivered) == 1
    finally:
        _set_stream_sink(None)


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

    _set_stream_sink(sink)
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

        delivered.clear()
        submit_raw: Any = submit_raw_response
        assert (
            submit_raw(
                89,
                200,
                [("x-raw", "stream")],
                b"abcdef",
                flags=STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL,
                slot_capacity=64,
            )
            is None
        )
        assert len(delivered) >= 1
        assert delivered[0][0] == 89
        assert delivered[0][1] == 200
        assert delivered[0][3] == [(b"x-raw", b"stream")]
        assert (delivered[0][2] & STREAM_FLAG_HEADERS_SENT) != 0
        assert (delivered[-1][2] & STREAM_FLAG_FINAL) != 0
        assert b"".join(item[4] for item in delivered) == b"abcdef"
    finally:
        _set_stream_sink(None)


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


def test_stepped_coroutine_breaks_self_referential_cycle_on_gc() -> None:
    """Verify SteppedCoroutine cyclic GC hooks collect unfinished self-referential tasks."""

    class _CycleMarker:
        coro: Any = None

    def _spawn_cyclic_stepped_coroutine() -> weakref.ref[_CycleMarker]:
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

    marker_ref = _spawn_cyclic_stepped_coroutine()
    gc.collect()
    assert marker_ref() is None


@pytest.mark.parametrize(
    ("offset", "length", "expected_body"),
    [
        (2, 4, b"cdef"),
        (2**64 - 4, 16, None),
    ],
)
def test_response_from_file_checks_range_overflow(
    tmp_path: Path,
    offset: int,
    length: int,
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


@pytest.mark.parametrize("as_memoryview", [False, True])
def test_submit_raw_response_copies_writable_buffer_before_mutation(as_memoryview: bool) -> None:
    """Verify submit_raw_response copies writable bytearray payloads so post-submit edits cannot leak."""
    init_transport()
    original = b"initial-mutable-body" * 6
    mutated = b"mutated-after-submit" * 6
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

    _set_stream_sink(sink)
    try:
        submit_raw_response(
            901,
            200,
            [("x-mode", "mutable")],
            body_arg,
            flags=STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL,
            slot_capacity=64,
        )
        mutable[:] = mutated
        assert len(delivered) >= 2
        assert delivered[0][0] == 901
        assert delivered[0][1] == 200
        assert delivered[0][3] == [(b"x-mode", b"mutable")]
        assert b"".join(item[4] for item in delivered) == original
    finally:
        _set_stream_sink(None)


@pytest.mark.parametrize(
    "native_cls",
    [
        Request,
        Headers,
        HeadersIterator,
        RequestBatch,
        RequestBatchIterator,
        AsgiScopeIterator,
        WsgiEnviron,
        WsgiEnvironIterator,
        _WsgiStartResponse,
        RsgiTransport,
        ReadyAwaitable,
    ],
)
def test_internal_native_classes_reject_direct_instantiation(native_cls: type[Any]) -> None:
    """Verify internal native classes without constructors raise TypeError on instantiation."""
    with pytest.raises(TypeError):
        native_cls()


@pytest.mark.parametrize("as_memoryview", [False, True])
def test_rsgi_protocol_response_bytes_accepts_buffer(as_memoryview: bool) -> None:
    """Verify RsgiHttpProtocol.response_bytes accepts bytearray and memoryview buffers."""
    mutable = bytearray(b"rsgi-buffer-payload")
    body_arg: bytearray | memoryview = memoryview(mutable) if as_memoryview else mutable
    proto = RsgiHttpProtocol(body=b"", request_id=915)
    proto.response_bytes(200, [("content-type", "text/plain")], body_arg)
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
    _set_stream_sink(capture)
    yield capture
    _set_stream_sink(None)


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

    _set_stream_sink(sink)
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
    """``closed`` probes the ingress only after headers went out, then caches the result."""
    stream = GrpcResponseStream(14)
    assert not stream.closed
    assert stream_capture.frames == []
    stream.send(b"x")
    assert not stream.closed
    assert stream_capture.frames[-1] == (14, 200, STREAM_FLAG_STREAMING, {}, b"")
    stream_capture.accept = False
    assert stream.closed
    probes = len(stream_capture.frames)
    assert stream.closed
    assert len(stream_capture.frames) == probes
    with pytest.raises(ConnectionResetError):
        stream.send(b"y")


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
    from vertebra._vertebra import TopicSubscription

    prelude = bytearray(b"data: hi\n\n")
    subscription = TopicSubscription("mcp:s1", replay="cursor", cursor="evt-3", prelude=prelude, resume_seq=4)
    prelude[:4] = b"XXXX"
    assert (subscription.topic, subscription.replay, subscription.cursor) == ("mcp:s1", "cursor", "evt-3")
    assert subscription.prelude == b"data: hi\n\n"
    assert subscription.resume_seq == 4
    with pytest.raises(AttributeError):
        subscription.topic = "other"  # type: ignore[misc]
    with pytest.raises(ValueError, match="replay"):
        TopicSubscription("t", replay="everything")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="topic"):
        TopicSubscription("x" * 201)
    with pytest.raises(OverflowError):
        TopicSubscription("t", max_owner_streams=70_000)


@pytest.mark.parametrize("data", [b"payload", "payload", memoryview(b"payload"), bytearray(b"payload")])
def test_sse_publish_accepts_str_bytes_and_memoryview(data: object) -> None:
    """``sse_publish`` sends one flagged stream frame whose control block decodes to the call."""
    from vertebra._vertebra import STREAM_FLAG_STREAMING, _sse_capture, _sse_captured, sse_hub_ready, sse_publish

    init_transport()
    _sse_capture()
    try:
        assert sse_hub_ready()
        sse_publish("a2a:t1", "", "status", data, pause=True, assign_id=True)  # type: ignore[arg-type]
        (frame,) = _sse_captured()
        assert frame["flags"] & STREAM_FLAG_STREAMING
        assert frame["request_id"] == 0
        assert (frame["op"], frame["topic"], frame["event"], frame["data"]) == ("event", "a2a:t1", "status", b"payload")
        assert frame["pause"] is True and frame["assign_id"] is True
    finally:
        _sse_capture(False)


def test_sse_topic_control_ops_reach_stream_sink() -> None:
    """Open, terminal publish, end, and close each submit one decodable control frame in order."""
    from vertebra._vertebra import (
        _sse_capture,
        _sse_captured,
        sse_close_topic,
        sse_end_topic,
        sse_open_topic,
        sse_publish,
    )

    init_transport()
    _sse_capture()
    try:
        sse_open_topic("t", owner="o", replay_capacity=8, idle_ttl_ms=500)
        sse_publish("t", "1", "", b"x", terminal=True, seq=9)
        sse_end_topic("t")
        sse_close_topic("t")
        frames = _sse_captured()
        assert [frame["op"] for frame in frames] == ["configure", "terminal", "end", "close"]
        assert (frames[0]["owner"], frames[0]["replay_capacity"], frames[0]["idle_ttl_ms"]) == ("o", 8, 500)
        assert frames[1]["seq"] == 9
    finally:
        _sse_capture(False)


def test_sse_publish_rejects_bad_topics_and_embedded_frames_skip_the_slot_limit() -> None:
    """An empty topic raises ``ValueError``; an embedded publish larger than one ring slot is still delivered."""
    from vertebra._vertebra import _sse_capture, _sse_captured, sse_publish

    init_transport()
    _sse_capture()
    try:
        with pytest.raises(ValueError, match="empty"):
            sse_publish("", "", "", b"x")
        assert _sse_captured() == []
        large = b"x" * (max_stream_frame_payload() + 1)
        sse_publish("t", "", "", large)
        (frame,) = _sse_captured()
        assert frame["data"] == large
    finally:
        _sse_capture(False)


def test_submit_topic_subscription_sets_attach_flags_and_merges_headers() -> None:
    """The attach frame is first and final, carries the request id, and argument headers win per name."""
    from vertebra._vertebra import (
        TopicSubscription,
        _sse_capture,
        _sse_captured,
        submit_topic_subscription,
    )

    init_transport()
    _sse_capture()
    try:
        subscription = TopicSubscription(
            "t", headers=[("x-a", "1"), ("X-B", "2")], rejection=(503, b"{}"), notify_detach=True
        )
        submit_topic_subscription(7, subscription, 201, [(b"x-b", b"3")])
        (frame,) = _sse_captured()
        assert frame["op"] == "attach"
        assert frame["flags"] == STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT | STREAM_FLAG_FINAL | (1 << 7)
        assert (frame["request_id"], frame["status"]) == (7, 201)
        assert frame["headers"] == [(b"x-a", b"1"), (b"x-b", b"3")]
        assert (frame["reject_status"], frame["reject_body"]) == (503, b"{}")
        assert frame["detach_channel"] == "__vtb_sse_detach__embedded"
    finally:
        _sse_capture(False)


def test_sse_drain_detached_returns_bridge_notices() -> None:
    """Embedded detach notices drain in order and once."""
    from vertebra._vertebra import _sse_push_detached, sse_drain_detached

    init_transport()
    sse_drain_detached()
    _sse_push_detached("a")
    _sse_push_detached("b")
    assert sse_drain_detached() == ["a", "b"]
    assert sse_drain_detached() == []


def test_sse_hub_ready_reflects_stream_sink_registration() -> None:
    """The hub transport is ready only while an embedded stream sink exists."""
    from vertebra._vertebra import _sse_capture, sse_hub_ready

    init_transport()
    _sse_capture(False)
    assert sse_hub_ready() is False
    _sse_capture()
    try:
        assert sse_hub_ready() is True
    finally:
        _sse_capture(False)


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
