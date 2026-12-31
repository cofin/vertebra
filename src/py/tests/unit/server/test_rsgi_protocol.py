"""Unit tests for the Rust-backed RSGI 2.0 protocol, scope, headers, sync binding, and adapter."""

import asyncio
import gc
import logging
import traceback
import weakref
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, cast

import pytest
from click.testing import CliRunner

from vertebra._vertebra import (
    STREAM_FLAG_ERROR,
    STREAM_FLAG_FINAL,
    STREAM_FLAG_HEADERS_SENT,
    STREAM_FLAG_STREAMING,
    Headers,
    Request,
    RequestTask,
    RsgiHttpProtocol,
    RsgiHttpWriter,
    RsgiMountProtocol,
    RSGIProtocolClosed,
    RSGIProtocolError,
    RSGIReadError,
    RsgiScope,
    RsgiSyncHttpProtocol,
    drive_rsgi_batch,
    drive_rsgi_sync_batch,
    init_transport,
    set_stream_sink,
    shutdown_wsgi_executor,
)
from vertebra._vertebra._testing import TestResponseSink as NativeSink
from vertebra.cli import cli
from vertebra.server.dispatch.batch import _MOUNT_HANDLER_MASK, BatchDispatchPlan, dispatch_batch
from vertebra.server.loops import EventLoopPool
from vertebra.server.mounts.spec import instantiate_mount_runners
from vertebra.server.protocols.detect import detect_interface
from vertebra.server.protocols.rsgi import (
    RsgiAdapter,
    RsgiWebSocketMessageType,
    RsgiWebSocketProtocol,
    is_rsgi_app,
)
from vertebra.server.protocols.rsgi.websocket import build_rsgi_websocket_scope
from vertebra.server.worker import Worker
from vertebra.server.worker import runtime as worker_runtime


class SampleRsgiApp:
    """Sample RSGI 2.0 application class exposing __rsgi__, __rsgi_init__, and __rsgi_del__."""

    def __init__(self) -> None:
        self.init_calls = 0
        self.del_calls = 0

    def __rsgi_init__(self) -> None:
        self.init_calls += 1

    def __rsgi_del__(self) -> None:
        self.del_calls += 1

    async def __rsgi__(self, scope: RsgiScope, protocol: RsgiHttpProtocol) -> None:
        if scope.path == "/empty":
            protocol.write(204, [("x-mode", "empty")])
            return
        if scope.path == "/str":
            protocol.write_str(
                200,
                [("content-type", "text/plain")],
                f"hello:{scope.method}",
            )
            return
        if scope.path == "/bytes":
            body = await protocol.read()
            protocol.write_bytes(
                200,
                [("content-type", "application/octet-stream")],
                b"echo:" + body,
            )
            return
        if scope.path == "/stream":
            writer = protocol.writer(200, [("content-type", "text/plain")])
            await writer.write_str("chunk-1|")
            await writer.write_bytes(b"chunk-2")
            return
        protocol.write_str(404, [], "not found")


def test_rsgi_headers_lookup_and_iteration() -> None:
    """Verify Headers.from_pairs case-insensitive lookup, multi-value get_all, and iteration."""
    headers = Headers.from_pairs(
        [
            ("Content-Type", "application/json"),
            ("Set-Cookie", "a=1"),
            ("set-cookie", "b=2"),
            ("X-Custom", "value"),
        ]
    )
    assert len(headers) == 4
    assert "content-type" in headers
    assert "CONTENT-TYPE" in headers
    assert "missing" not in headers
    assert headers["Content-Type"] == "application/json"
    assert headers.get("x-custom") == "value"
    assert headers.get("missing", "fallback") == "fallback"
    assert headers.get_all("set-cookie") == ["a=1", "b=2"]
    assert headers.keys() == ["content-type", "set-cookie", "set-cookie", "x-custom"]
    assert headers.values() == ["application/json", "a=1", "b=2", "value"]
    assert len(headers.items()) == 4

    with pytest.raises(KeyError):
        _ = headers["nonexistent"]


def test_rsgi_scope_properties_v2() -> None:
    """Verify RsgiScope exposes RSGI 2.0 attributes without root_path and with HTTP/2-only authority."""
    scope_h2 = RsgiScope(
        proto="http",
        http_version="2",
        server="127.0.0.1:8443",
        client="10.0.0.1:54321",
        scheme="https",
        method="POST",
        path="/api/v1/items",
        query_string="limit=10",
        headers=[("host", "example.com"), ("x-trace", "abc")],
        authority="example.com",
    )
    assert scope_h2.proto == "http"
    assert scope_h2.rsgi_version == "2.0"
    assert scope_h2.http_version == "2"
    assert scope_h2.server == "127.0.0.1:8443"
    assert scope_h2.client == "10.0.0.1:54321"
    assert scope_h2.scheme == "https"
    assert scope_h2.method == "POST"
    assert scope_h2.path == "/api/v1/items"
    assert scope_h2.query_string == "limit=10"
    assert scope_h2.authority == "example.com"
    assert scope_h2.headers.get("x-trace") == "abc"
    assert not hasattr(scope_h2, "root_path")

    scope_h1 = RsgiScope(
        http_version="1.1",
        headers=[("host", "example.com")],
        authority="ignored-on-h1",
    )
    assert scope_h1.authority is None


async def test_rsgi_http_protocol_response_methods(tmp_path: Path) -> None:
    """Verify RsgiHttpProtocol handles write, write_str, write_bytes, write_file, write_file_range, and writer."""
    app = SampleRsgiApp()
    adapter = RsgiAdapter(cast("Any", app))

    resp_empty = await adapter.handle_http(method="GET", path="/empty")
    assert resp_empty.status == 204
    assert resp_empty.body == b""
    assert (b"x-mode", b"empty") in resp_empty.headers

    resp_str = await adapter.handle_http(method="GET", path="/str")
    assert resp_str.status == 200
    assert resp_str.body == b"hello:GET"

    resp_bytes = await adapter.handle_http(method="POST", path="/bytes", body=b"payload")
    assert resp_bytes.status == 200
    assert resp_bytes.body == b"echo:payload"

    resp_stream = await adapter.handle_http(method="GET", path="/stream")
    assert resp_stream.status == 200
    assert resp_stream.body == b"chunk-1|chunk-2"

    sample_file = tmp_path / "asset.txt"
    sample_file.write_bytes(b"0123456789abcdef")

    proto_file = RsgiHttpProtocol(body=b"", request_id=11)
    proto_file.write_file(200, [("content-type", "text/plain")], str(sample_file))
    assert proto_file.file_path == str(sample_file)
    file_resp = proto_file.take_response()
    assert file_resp.status == 200
    assert file_resp.body == b"0123456789abcdef"
    assert all(k != b"content-length" for k, _ in file_resp.headers)

    proto_range = RsgiHttpProtocol(body=b"", request_id=12)
    proto_range.write_file_range(
        206,
        [("content-type", "text/plain")],
        str(sample_file),
        4,
        10,
    )
    assert proto_range.file_range == (4, 10)
    range_resp = proto_range.take_response()
    assert range_resp.status == 206
    assert range_resp.body == b"456789"
    assert all(k != b"content-length" for k, _ in range_resp.headers)


async def test_rsgi_protocol_v2_invariants() -> None:
    """Verify first-response-wins, body consumption once, reader iteration, abort, and empty 500."""
    proto = RsgiHttpProtocol(body=b"hello-body", request_id=201)
    assert await proto.read() == b"hello-body"
    with pytest.raises(RSGIProtocolError):
        await proto.read()
    with pytest.raises(RSGIProtocolError):
        proto.reader()

    proto.write_str(201, [("x-first", "1")], "first")
    proto.write_str(202, [("x-second", "2")], "ignored")
    with pytest.raises(RSGIProtocolError):
        proto.writer(200, [])
    resp = proto.take_response()
    assert resp.status == 201
    assert resp.body == b"first"

    reader_proto = RsgiHttpProtocol(body=b"chunked-input", request_id=202)
    reader = reader_proto.reader()
    with pytest.raises(RSGIProtocolError):
        reader_proto.reader()
    with pytest.raises(RSGIProtocolError):
        await reader_proto.read()
    chunk, eof = await reader.read()
    assert (chunk, eof) == (b"chunked-input", True)
    with pytest.raises(RSGIReadError):
        await reader.read()

    iter_proto = RsgiHttpProtocol(body=b"iter-input", request_id=203)
    chunks = [part async for part in iter_proto.reader()]
    assert chunks == [b"iter-input"]

    empty_proto = RsgiHttpProtocol(body=b"", request_id=204)
    empty_proto.close()
    empty_resp = empty_proto.take_response()
    assert empty_resp.status == 500
    assert empty_resp.body == b""
    assert empty_resp.headers == []

    stream_proto = RsgiHttpProtocol(body=b"", request_id=205)
    writer = stream_proto.writer(200, [("x-stream", "1")])
    await writer.write_str("a")
    assert writer.abort() is True
    assert writer.abort() is False
    with pytest.raises(RSGIProtocolClosed):
        await writer.write_str("b")


async def test_rsgi_writer_direct_and_watch() -> None:
    """Verify RsgiHttpWriter streaming and watch() awaitable and callback modes."""
    proto = RsgiHttpProtocol(body=b"req-body", request_id=99)
    writer = proto.writer(200, [("x-stream", "1")])
    assert isinstance(writer, RsgiHttpWriter)
    await writer.write_str("part1-")
    await writer.write_bytes(b"part2")
    proto.notify_disconnect()
    await proto.watch()
    assert proto.watch(lambda: None) is None
    resp = proto.take_response()
    assert resp.status == 200
    assert resp.body == b"part1-part2"
    assert resp.request_id == 99

    cb_proto = RsgiHttpProtocol(body=b"cb", request_id=100)
    fired: list[str] = []
    cancel_a = cb_proto.watch(lambda: fired.append("a"))
    assert cancel_a is not None
    cancel_b = cb_proto.watch(lambda: fired.append("b"))
    assert cancel_b is not None
    cancel_a()
    cb_proto.notify_disconnect()
    assert fired == ["b"]


async def test_rsgi_watch_remains_pending_until_signaled() -> None:
    """Verify watch() waits until notify_disconnect() is signaled on an active protocol."""
    proto = RsgiHttpProtocol(body=b"active", request_id=105)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(proto.watch(), timeout=0.05)

    proto.notify_disconnect()
    await asyncio.wait_for(proto.watch(), timeout=0.5)


async def test_rsgi_websocket_v2_protocol_and_interface_detection() -> None:
    """Verify RSGI 2.0 WebSocket reader/writer pair, close=0 enum, and interface detection."""
    inbound: list[dict[str, Any]] = [
        {"type": "websocket.receive", "bytes": b"ping"},
        {"type": "websocket.receive", "text": "text-frame"},
        {"type": "websocket.disconnect", "code": 1000},
    ]
    outbound: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return inbound.pop(0)

    async def send(msg: dict[str, Any]) -> None:
        outbound.append(msg)

    ws_proto = RsgiWebSocketProtocol(receive, send, http_response=True)
    reader, writer = await ws_proto.accept()
    with pytest.raises(RSGIProtocolError):
        await ws_proto.accept()

    msg1 = await reader.read()
    assert (msg1.kind, msg1.data) == (RsgiWebSocketMessageType.bytes, b"ping")
    msg2 = await reader.read()
    assert (msg2.kind, msg2.data) == (RsgiWebSocketMessageType.string, "text-frame")

    await writer.write_bytes(b"pong")
    await writer.write_str("ack")
    msg3 = await reader.read()
    assert msg3.kind == RsgiWebSocketMessageType.close
    assert int(RsgiWebSocketMessageType.close) == 0

    with pytest.raises(RSGIProtocolClosed):
        await writer.write_str("after-close")
    await ws_proto.finish()
    assert outbound[0] == {"type": "websocket.accept"}
    assert outbound[1] == {"type": "websocket.send", "bytes": b"pong"}
    assert outbound[2] == {"type": "websocket.send", "text": "ack"}

    rsgi_app = SampleRsgiApp()
    assert is_rsgi_app(rsgi_app) is True
    assert detect_interface(rsgi_app, "auto") == "rsgi"
    assert detect_interface(rsgi_app, "rsgi-sync") == "rsgi-sync"
    assert detect_interface(rsgi_app, "asgi") == "asgi"

    async def dummy_asgi(scope: Any, receive_fn: Any, send_fn: Any) -> None:
        del scope, receive_fn, send_fn

    def dummy_wsgi(environ: Any, start_response: Any) -> list[bytes]:
        del environ, start_response
        return [b"ok"]

    assert detect_interface(dummy_asgi, "auto") == "asgi"
    assert detect_interface(dummy_wsgi, "auto") == "wsgi"


@pytest.mark.parametrize("subcmd", ["run", "dev"], ids=["run", "dev"])
def test_cli_run_and_dev_interface_flag(subcmd: str) -> None:
    """Verify `vertebra run --interface` and `vertebra dev --interface` accept rsgi-sync."""
    runner = CliRunner()
    result = runner.invoke(cli, [subcmd, "--help"])
    assert result.exit_code == 0
    assert "--interface" in result.output
    assert "rsgi-sync" in result.output


def test_native_worker_mount_dispatch_for_rsgi() -> None:
    """Verify worker detects RSGI apps, calls zero-arg __rsgi_init__, and dispatches requests."""
    app = SampleRsgiApp()
    assert detect_interface(app) == "rsgi"

    pool = EventLoopPool(size=1)
    try:
        mounts = instantiate_mount_runners([("", app, "rsgi")], pool)
        assert len(mounts) == 1
        assert mounts[0][2] == "rsgi"
        assert app.init_calls == 1

        req = Request.from_parts("POST", "/str", b"", request_id=77, handler_id=_MOUNT_HANDLER_MASK | 0)
        plan = BatchDispatchPlan(mounts={"": [(0, req)]})
        with NativeSink() as sink:
            dispatch_batch(plan, mounts, pool)
            submitted = sink.wait_for(1)
        assert len(submitted) == 1
        assert submitted[0].status == 200
        assert submitted[0].body == b"hello:POST"
        assert submitted[0].request_id == 77
    finally:
        pool.stop()


def test_worker_runs_rsgi_init_and_del_without_arguments(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Worker.run invokes zero-arg __rsgi_init__() on startup and __rsgi_del__() on shutdown."""
    events: list[str] = []

    class LifecycleRsgiApp:
        def __rsgi_init__(self) -> None:
            events.append("init")

        def __rsgi_del__(self) -> None:
            events.append("del")

        async def __rsgi__(self, scope: RsgiScope, protocol: RsgiHttpProtocol) -> None:
            del scope
            protocol.write(204, [])

    monkeypatch.setattr(worker_runtime, "init_transport", lambda **_kw: None)
    monkeypatch.setattr(worker_runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker_runtime, "resolve_loop_shards", lambda **_kw: 1)

    Worker({}, mounts=[("", LifecycleRsgiApp(), "rsgi")], max_batches=0).run()
    assert events == ["init", "del"]


def test_rsgi_sync_protocol_and_drive_rsgi_sync_batch() -> None:
    """Verify RsgiSyncHttpProtocol and drive_rsgi_sync_batch reuse the native sync thread pool."""
    init_transport()
    try:
        proto = RsgiSyncHttpProtocol(body=b"sync-body", request_id=301)
        assert proto.read() == b"sync-body"
        with pytest.raises(RSGIProtocolError):
            proto.read()
        proto.write_str(200, [("x-mode", "sync")], "ok")
        proto.write_str(201, [], "ignored")
        with pytest.raises(RSGIProtocolError):
            proto.writer(200, [])
        proto.close()
        resp = proto.take_response()
        assert resp.status == 200
        assert resp.body == b"ok"

        iter_proto = RsgiSyncHttpProtocol(body=b"iter-sync", request_id=302)
        reader = iter_proto.reader()
        assert list(reader) == [b"iter-sync"]
        with pytest.raises(RSGIReadError):
            reader.read()

        def sync_app(scope: RsgiScope, p: RsgiSyncHttpProtocol) -> None:
            if scope.path == "/missing":
                return
            if scope.path == "/boom":
                raise RuntimeError("sync boom")
            body = p.read()
            p.write_bytes(200, [("x-path", scope.path)], b"sync:" + body)

        reqs = [
            Request.from_parts("POST", "/v1/echo", b"hi", request_id=311),
            Request.from_parts("GET", "/v1/missing", b"", request_id=312),
            Request.from_parts("GET", "/v1/boom", b"", request_id=313),
        ]
        with NativeSink() as sink:
            count = drive_rsgi_sync_batch(sync_app, reqs, root_path="/v1")
            assert count == 3
            responses = sorted(sink.wait_for(3), key=lambda r: r.request_id)
        assert [(r.request_id, r.status, r.body) for r in responses] == [
            (311, 200, b"sync:hi"),
            (312, 500, b""),
            (313, 500, b""),
        ]
    finally:
        shutdown_wsgi_executor()


def test_rsgi_scope_lazy_cached_headers_and_interning() -> None:
    """Verify RsgiScope lazily resolves fields, strips mount prefix, omits authority on HTTP/1.1, and interns strings."""
    req1 = Request.from_parts(
        "GET",
        "/api/v1/users?active=1",
        b"",
        request_id=801,
        headers=[("Host", "api.example.com"), ("X-Trace", "t1")],
    )
    req2 = Request.from_parts("GET", "/api/v1", b"", request_id=802, http_version="2", headers=[("Host", "h2.local")])

    s1 = req1.rsgi_scope(root_path="/api/v1")
    s2 = req2.rsgi_scope(root_path="/api/v1")

    assert s1.path == "/users"
    assert not hasattr(s1, "root_path")
    assert s1.query_string == "active=1"
    assert s1.authority is None
    assert s2.path == "/"
    assert s2.query_string == ""
    assert s2.authority == "h2.local"
    assert s1.proto is s2.proto
    assert s1.rsgi_version == "2.0"
    assert s1.rsgi_version is s2.rsgi_version
    assert s1.scheme is s2.scheme
    assert s1.method is s2.method
    assert list(s1.headers.items()) == list(s1.headers.items())


def test_rsgi_done_concurrent_awaits_across_threads() -> None:
    """Verify concurrent threads awaiting RSGI empty awaitables never trigger PyBorrowMutError."""
    proto = RsgiHttpProtocol(body=b"", request_id=803)
    writer = proto.writer(200, [])

    def _worker(idx: int) -> None:
        awaitable = writer.write_str(f"c{idx}|")
        it = awaitable.__await__()
        with pytest.raises(StopIteration) as stop:
            next(it)
        assert stop.value.value is None

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(_worker, range(64)))

    resp = proto.take_response()
    assert resp.status == 200
    assert len(resp.body) > 128


async def test_rsgi_http_protocol_direct_submit_and_drive_rsgi_batch() -> None:
    """Verify direct-submitting RsgiHttpProtocol and zero-task unary drive_rsgi_batch."""
    init_transport()
    direct_proto = RsgiHttpProtocol(body=b"ping", request_id=810, direct_submit=True)
    direct_proto.write_str(200, [("content-type", "text/plain")], "pong")

    loop = asyncio.get_running_loop()
    orig_create_task = loop.create_task
    created_tasks: list[asyncio.Task[Any]] = []

    def tracked_create_task(coro: Any, **kwargs: Any) -> asyncio.Task[Any]:
        t = orig_create_task(coro, **kwargs)
        created_tasks.append(t)
        return t

    executed: list[str] = []

    class FastAndSlowRsgiApp:
        async def __rsgi__(self, scope: RsgiScope, protocol: RsgiHttpProtocol) -> None:
            if scope.path == "/fail":
                raise ValueError("rsgi failure")
            if scope.path == "/slow":
                await asyncio.sleep(0)
                stream = protocol.writer(200, [("content-type", "text/plain")])
                await stream.write_str("s1")
                await stream.write_bytes(b"s2")
                executed.append("/slow")
                return
            raw = await protocol.read()
            protocol.write_bytes(200, [("x-path", scope.path)], raw)
            executed.append(scope.path)

    app = FastAndSlowRsgiApp()
    unary_reqs = [
        Request.from_parts("POST", "/v1/a", b"1", request_id=811),
        Request.from_parts("POST", "/v1/b", b"2", request_id=812),
    ]
    streamed_frames: list[tuple[int, int, int, list[tuple[bytes, bytes]], bytes]] = []

    def sink(
        req_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]],
        body: bytes,
    ) -> bool:
        streamed_frames.append((req_id, status, flags, headers, body))
        return True

    set_stream_sink(sink)
    create_task_attr = "create_task"
    setattr(loop, create_task_attr, tracked_create_task)
    try:
        inline_unary = drive_rsgi_batch(app, unary_reqs, loop_obj=loop, root_path="/v1", is_current_loop=True)
        assert inline_unary == 2
        assert len(created_tasks) == 0

        mixed_reqs = [
            Request.from_parts("POST", "/c", b"3", request_id=813),
            Request.from_parts("GET", "/slow", b"", request_id=814),
            Request.from_parts("GET", "/fail", b"", request_id=815),
        ]
        before_tasks = asyncio.all_tasks(loop)
        inline_mixed = drive_rsgi_batch(app, mixed_reqs, loop_obj=loop)
        assert inline_mixed == 2
        assert len(created_tasks) == 0
        pending = [t for t in cast("set[Any]", asyncio.all_tasks(loop) - before_tasks) if isinstance(t, RequestTask)]
        assert len(pending) == 1
        await asyncio.gather(*pending)
    finally:
        setattr(loop, create_task_attr, orig_create_task)
        set_stream_sink(None)

    assert executed == ["/a", "/b", "/c", "/slow"]
    assert streamed_frames == [
        (
            814,
            200,
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
            [(b"content-type", b"text/plain")],
            b"s1",
        ),
        (814, 200, STREAM_FLAG_STREAMING, [], b"s2"),
        (814, 200, STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL, [], b""),
    ]


@pytest.mark.parametrize("send_kind", ["str", "bytes"])
@pytest.mark.parametrize("scenario", ["live", "empty", "crash", "abort", "disconnect", "disconnect_before_first_send"])
async def test_rsgi_http_protocol_progressive_flush_error_and_disconnect(send_kind: str, scenario: str) -> None:
    """Verify RsgiHttpWriter flushes progressive chunks, emits FLAG_ERROR on crash/abort, and raises RSGIProtocolClosed."""
    init_transport()
    frames: list[tuple[int, int, int, list[tuple[bytes, bytes]], bytes]] = []
    gate = asyncio.Event()
    first_flushed = asyncio.Event()
    terminal_flushed = asyncio.Event()
    accept_client = scenario not in {"disconnect", "disconnect_before_first_send"}

    def sink(
        req_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]],
        body: bytes,
    ) -> bool:
        frames.append((req_id, status, flags, headers, body))
        if len(frames) == 1:
            first_flushed.set()
        if (flags & (STREAM_FLAG_FINAL | STREAM_FLAG_ERROR)) != 0:
            terminal_flushed.set()
        return accept_client

    class ProgressiveRsgiApp:
        async def __rsgi__(self, scope: RsgiScope, protocol: RsgiHttpProtocol) -> None:
            writer = protocol.writer(200, [("content-type", "text/event-stream")])
            if scope.path == "/empty-stream":
                return
            if scope.path == "/disc-early":
                protocol.notify_disconnect()
                await asyncio.sleep(0)
            if send_kind == "str":
                await writer.write_str("first-chunk\n")
                await writer.write_str("")
            else:
                await writer.write_bytes(b"first-chunk\n")
                await writer.write_bytes(b"")
            if scope.path == "/crash":
                await asyncio.sleep(0)
                msg = "rsgi mid-stream crash"
                raise RuntimeError(msg)
            if scope.path == "/abort":
                assert writer.abort() is True
                assert writer.abort() is False
                return
            await gate.wait()
            if send_kind == "str":
                await writer.write_str("second-chunk\n")
            else:
                await writer.write_bytes(b"second-chunk\n")

    loop = asyncio.get_running_loop()
    app = ProgressiveRsgiApp()
    set_stream_sink(sink)
    try:
        if scenario == "live":
            drive_rsgi_batch(
                app,
                [Request.from_parts("GET", "/live", b"", request_id=850)],
                loop_obj=loop,
            )
            await asyncio.wait_for(first_flushed.wait(), timeout=1.0)
            assert not gate.is_set()
            assert frames == [
                (
                    850,
                    200,
                    STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
                    [(b"content-type", b"text/event-stream")],
                    b"first-chunk\n",
                )
            ]
            gate.set()
            await asyncio.wait_for(terminal_flushed.wait(), timeout=1.0)
            assert frames == [
                (
                    850,
                    200,
                    STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
                    [(b"content-type", b"text/event-stream")],
                    b"first-chunk\n",
                ),
                (850, 200, STREAM_FLAG_STREAMING, [], b"second-chunk\n"),
                (850, 200, STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL, [], b""),
            ]
        elif scenario == "empty":
            drive_rsgi_batch(
                app,
                [Request.from_parts("GET", "/empty-stream", b"", request_id=851)],
                loop_obj=loop,
            )
            assert frames == [
                (
                    851,
                    200,
                    STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT | STREAM_FLAG_FINAL,
                    [(b"content-type", b"text/event-stream")],
                    b"",
                )
            ]
        elif scenario == "crash":
            drive_rsgi_batch(
                app,
                [Request.from_parts("GET", "/crash", b"", request_id=852)],
                loop_obj=loop,
            )
            await asyncio.wait_for(terminal_flushed.wait(), timeout=1.0)
            assert [f[2] for f in frames] == [
                STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
                STREAM_FLAG_STREAMING | STREAM_FLAG_ERROR,
            ]
        elif scenario == "abort":
            drive_rsgi_batch(
                app,
                [Request.from_parts("GET", "/abort", b"", request_id=855)],
                loop_obj=loop,
            )
            assert [f[2] for f in frames] == [
                STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
                STREAM_FLAG_STREAMING | STREAM_FLAG_ERROR,
            ]
        elif scenario == "disconnect":
            proto_disc = RsgiHttpProtocol(body=b"", request_id=853, direct_submit=True)
            disc_fut = proto_disc.watch()
            writer_disc = proto_disc.writer(200, [("x-stream", "1")])
            with pytest.raises(RSGIProtocolClosed):
                if send_kind == "str":
                    await writer_disc.write_str("closed")
                else:
                    await writer_disc.write_bytes(b"closed")
            await asyncio.wait_for(disc_fut, timeout=1.0)
        else:
            early_done = asyncio.Event()

            class EarlyDisconnectApp:
                async def __rsgi__(self, _scope: RsgiScope, protocol: RsgiHttpProtocol) -> None:
                    writer = protocol.writer(200, [("content-type", "text/event-stream")])
                    protocol.notify_disconnect()
                    await asyncio.sleep(0)
                    try:
                        if send_kind == "str":
                            await writer.write_str("first-chunk\n")
                        else:
                            await writer.write_bytes(b"first-chunk\n")
                    finally:
                        early_done.set()

            drive_rsgi_batch(
                EarlyDisconnectApp(),
                [Request.from_parts("GET", "/disc-early", b"", request_id=854)],
                loop_obj=loop,
            )
            await asyncio.wait_for(early_done.wait(), timeout=1.0)
            await asyncio.sleep(0)
            assert frames == []
    finally:
        set_stream_sink(None)


@pytest.mark.parametrize(
    ("method", "path", "request_id", "suspend"),
    [
        ("GET", "/rsgi-fail", 9201, False),
        ("POST", "/rsgi-slow-fail", 9202, True),
    ],
    ids=["inline", "suspended"],
)
async def test_drive_rsgi_batch_exception_logs_exc_info_and_request_context(
    caplog: pytest.LogCaptureFixture, method: str, path: str, request_id: int, suspend: bool
) -> None:
    """Verify unhandled RSGI exceptions log a full exc_info tuple with method, path, and request_id."""
    init_transport()
    loop = asyncio.get_running_loop()

    class FailingRsgiApp:
        async def __rsgi__(self, scope: RsgiScope, protocol: RsgiHttpProtocol) -> None:
            if suspend:
                await asyncio.sleep(0)
            raise RuntimeError("rsgi boom")

    before = asyncio.all_tasks()
    with caplog.at_level(logging.ERROR, logger="vertebra.server"):
        inline = drive_rsgi_batch(
            FailingRsgiApp(),
            [Request.from_parts(method, path, b"", request_id=request_id)],
            loop_obj=loop,
        )
        spawned = asyncio.all_tasks() - before
        await asyncio.gather(*spawned)

    assert inline == (0 if suspend else 1)
    records = [r for r in caplog.records if r.name == "vertebra.server" and r.levelno == logging.ERROR]
    assert len(records) == 1
    record = records[0]
    assert isinstance(record.exc_info, tuple)
    assert record.exc_info[0] is RuntimeError
    assert record.exc_info[2] is not None
    rendered = "".join(traceback.format_exception(*record.exc_info))
    assert "__rsgi__" in rendered
    assert "rsgi boom" in rendered
    message = record.getMessage()
    assert f"{method} {path}" in message
    assert f"request_id={request_id}" in message
    extra = record.__dict__
    assert extra["protocol"] == "RSGI"
    assert extra["method"] == method
    assert extra["path"] == path
    assert extra["request_id"] == request_id


async def test_rsgi_adapter_run_single_preserves_native_headers_and_mount_prefix() -> None:
    """Verify RsgiAdapter.run_single forwards native Request headers and strips mount_prefix."""
    captured: dict[str, Any] = {}

    async def inspect_app(scope: RsgiScope, protocol: RsgiHttpProtocol) -> None:
        captured["path"] = scope.path
        captured["query_string"] = scope.query_string
        captured["authority"] = scope.authority
        captured["headers"] = scope.headers.items()
        protocol.write_str(200, [("x-seen", "1")], "ok")

    adapter = RsgiAdapter(inspect_app, mount_prefix="/api")
    req = Request.from_parts(
        "GET",
        "/api/items?page=2",
        request_id=404,
        http_version="2",
        headers=[("Host", "svc.internal"), ("X-Custom", "alpha"), ("Accept", "application/json")],
    )
    resp = await adapter.run_single(req)
    assert resp.status == 200
    assert resp.request_id == 404
    assert captured["path"] == "/items"
    assert captured["query_string"] == "page=2"
    assert captured["authority"] == "svc.internal"
    assert ("x-custom", "alpha") in captured["headers"]
    assert ("accept", "application/json") in captured["headers"]


@pytest.mark.parametrize(
    ("file_range", "expected_body"),
    [
        (None, b"0123456789"),
        ((2, 5), b"234"),
        ((0, 10), b"0123456789"),
    ],
)
async def test_rsgi_adapter_run_single_returns_file_responses(
    tmp_path: Path,
    file_range: tuple[int, int] | None,
    expected_body: bytes,
) -> None:
    """``run_single`` returns an RSGI file response with its status, headers, and file bytes."""
    data_file = tmp_path / "data.bin"
    data_file.write_bytes(b"0123456789")

    async def file_app(scope: RsgiScope, protocol: RsgiHttpProtocol) -> None:
        headers = [("content-type", "application/octet-stream"), ("x-kind", "file")]
        if file_range is None:
            protocol.write_file(200, headers, str(data_file))
        else:
            protocol.write_file_range(206, headers, str(data_file), file_range[0], file_range[1])

    resp = await RsgiAdapter(file_app).run_single(Request.from_parts("GET", "/data", request_id=88))
    assert resp.status == (200 if file_range is None else 206)
    assert resp.request_id == 88
    assert bytes(resp.body) == expected_body
    assert (b"x-kind", b"file") in resp.headers
    assert (b"content-type", b"application/octet-stream") in resp.headers
    assert all(k != b"content-length" for k, _ in resp.headers)


async def test_rsgi_adapter_run_single_keeps_bytes_responses() -> None:
    """``run_single`` returns a bytes response unchanged."""

    async def bytes_app(scope: RsgiScope, protocol: RsgiHttpProtocol) -> None:
        protocol.write_bytes(201, [("x-kind", "bytes")], b"payload")

    resp = await RsgiAdapter(bytes_app).run_single(Request.from_parts("GET", "/", request_id=89))
    assert (resp.status, bytes(resp.body), resp.request_id) == (201, b"payload", 89)
    assert (b"x-kind", b"bytes") in resp.headers


@pytest.mark.parametrize("method", ["PROPFIND", "PURGE", "TRACE"])
async def test_rsgi_custom_method_round_trip(method: str) -> None:
    """Custom HTTP methods round-trip through RsgiScope and RsgiAdapter."""
    app = SampleRsgiApp()
    resp = await RsgiAdapter(cast("Any", app)).run_single(Request.from_parts(method, "/str", request_id=90))
    assert resp.status == 200
    assert bytes(resp.body) == f"hello:{method}".encode("ascii")


async def test_rsgi_http_protocol_cyclic_gc_over_freelist() -> None:
    """Verify cyclic GC reclaims RsgiHttpProtocol reference cycles across > 128 freelist-reused instances."""

    class _CycleNode:
        owner: Any

    warm_protos = [RsgiHttpProtocol(body=b"", request_id=11_000 + idx) for idx in range(128)]
    del warm_protos

    refs: list[weakref.ReferenceType[_CycleNode]] = []
    for idx in range(140):
        node = _CycleNode()
        proto = RsgiHttpProtocol(body=b"", request_id=12_000 + idx)
        disconnect_fut = cast("Any", proto.watch())
        disconnect_fut.add_done_callback(lambda _fut, p=proto, n=node: (p, n))
        node.owner = proto
        refs.append(weakref.ref(node))
        del disconnect_fut, proto, node

    gc.collect()
    assert all(ref() is None for ref in refs)


@pytest.mark.parametrize(("raw_version", "expected"), [("1.0", "1"), ("1", "1"), ("1.1", "1.1"), ("2", "2")])
def test_rsgi_scope_http_version_conformance(raw_version: str, expected: str) -> None:
    """Verify RsgiScope maps HTTP/1.0 to '1' per RSGI 2.0 while preserving 1.1 and 2."""
    scope = RsgiScope(http_version=raw_version)
    assert scope.http_version == expected


@pytest.mark.parametrize(("asgi_scheme", "rsgi_scheme"), [("ws", "http"), ("wss", "https"), ("http", "http")])
def test_build_rsgi_websocket_scope_maps_scheme(asgi_scheme: str, rsgi_scheme: str) -> None:
    """Verify RSGI WebSocket scope maps ws/wss ASGI schemes to http/https."""
    scope = build_rsgi_websocket_scope(
        {
            "type": "websocket",
            "http_version": "1.1",
            "scheme": asgi_scheme,
            "path": "/chat",
            "query_string": b"",
            "headers": [],
            "client": ("127.0.0.1", 50000),
            "server": ("127.0.0.1", 8000),
        }
    )
    assert scope.proto == "ws"
    assert scope.scheme == rsgi_scheme


async def test_rsgi_websocket_concurrent_accept_and_failure_reset() -> None:
    """Verify concurrent accept() calls send only one websocket.accept and failed send resets state."""
    started = asyncio.Event()
    release = asyncio.Event()
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return {"type": "websocket.disconnect", "code": 1000}

    async def slow_send(msg: dict[str, Any]) -> None:
        sent.append(msg)
        started.set()
        await release.wait()

    ws_proto = RsgiWebSocketProtocol(receive, slow_send, http_response=True)
    first = asyncio.create_task(ws_proto.accept())
    await started.wait()
    with pytest.raises(RSGIProtocolError):
        await ws_proto.accept()
    release.set()
    await first
    assert sent == [{"type": "websocket.accept"}]

    attempts = 0

    async def flaky_send(msg: dict[str, Any]) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            msg_err = "transient send failure"
            raise RuntimeError(msg_err)
        sent.append(msg)

    retry_proto = RsgiWebSocketProtocol(receive, flaky_send, http_response=True)
    with pytest.raises(RuntimeError, match="transient send failure"):
        await retry_proto.accept()
    reader, writer = await retry_proto.accept()
    assert reader is not None
    assert writer is not None


async def test_rsgi_validation_failure_does_not_poison_response_state() -> None:
    """Verify invalid header or body arguments leave RSGI protocols able to send an error response."""
    http_proto = RsgiHttpProtocol(body=b"", request_id=701)
    with pytest.raises(TypeError):
        http_proto.write_bytes(200, [], cast("Any", 12345))
    with pytest.raises(TypeError):
        http_proto.write_str(200, cast("Any", [("bad",)]), "x")
    with pytest.raises(ValueError, match="compact wire limits"):
        http_proto.writer(200, [("x" * 300, "v")])
    http_proto.write_str(500, [("x-recovered", "1")], "recovered")
    http_resp = http_proto.take_response()
    assert (http_resp.status, http_resp.body) == (500, b"recovered")

    sync_proto = RsgiSyncHttpProtocol(body=b"", request_id=702)
    with pytest.raises(TypeError):
        sync_proto.write_bytes(200, [], cast("Any", 12345))
    with pytest.raises(TypeError):
        sync_proto.writer(200, cast("Any", [("bad",)]))
    with pytest.raises(ValueError, match="compact wire limits"):
        sync_proto.write(200, [("x" * 300, "v")])
    sync_proto.close()
    sync_resp = sync_proto.take_response()
    assert sync_resp.status == 500

    mount_proto = RsgiMountProtocol(b"")
    with pytest.raises(ValueError):
        mount_proto.writer(200, cast("Any", [("bad",)]))
    mount_proto.write_str(500, [], "mount-ok")
    mount_proto.signal_exit()
    kind, resp = await mount_proto.next_event()
    assert (kind, resp.status, resp.body) == ("unary", 500, b"mount-ok")


async def test_rsgi_mount_callbacks_and_cancellation() -> None:
    """Verify RsgiMountProtocol watch(cb) and backpressured writer callbacks invoke and cancel cleanly."""
    proto = RsgiMountProtocol(b"", capacity=1)
    disc_events: list[str] = []
    cancel_disc = proto.watch(lambda: disc_events.append("cancelled"))
    keep_disc = proto.watch(lambda: disc_events.append("fired"))
    assert cancel_disc is not None
    assert keep_disc is not None
    cancel_disc()

    writer = proto.writer(200, [])
    assert (await proto.next_event())[0] == "stream"

    write_events: list[str] = []
    writer.write_str("one", lambda: write_events.append("done1"), lambda: write_events.append("err1"))
    assert write_events == ["done1"]

    writer.write_str("two", lambda: write_events.append("done2"), lambda: write_events.append("err2"))
    cancel_w3 = writer.write_str("three", lambda: write_events.append("done3"), lambda: write_events.append("err3"))
    cancel_w4 = writer.write_str("four", lambda: write_events.append("done4"), lambda: write_events.append("err4"))
    assert await proto.next_event() == ("chunk", b"one")
    await asyncio.sleep(0)
    assert write_events == ["done1", "done2"]

    cancel_w3()
    writer.abort()
    await asyncio.sleep(0)
    assert disc_events == ["fired"]
    assert write_events == ["done1", "done2", "err4"]
    assert proto.watch(lambda: disc_events.append("late")) is None
    cancel_w4()


def test_rsgi_sync_watch_wakes_on_close() -> None:
    """Verify RsgiSyncHttpProtocol.watch() unblocks when close() runs."""
    proto = RsgiSyncHttpProtocol(body=b"", request_id=703)
    with ThreadPoolExecutor(max_workers=1) as pool:
        fut = pool.submit(proto.watch)
        proto.close()
        fut.result(timeout=2.0)
