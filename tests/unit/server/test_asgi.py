"""Tests for vertebra.server.protocols.asgi — scope, queues, runner, and wire helpers."""

import asyncio
import gc
import logging
import threading
import traceback
import weakref
from collections.abc import AsyncIterator, Awaitable, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import msgspec
import pytest

from vertebra._vertebra import (
    STREAM_FLAG_ERROR,
    STREAM_FLAG_FINAL,
    STREAM_FLAG_HEADERS_SENT,
    STREAM_FLAG_STREAMING,
    STREAM_FLAG_TRAILERS,
    AsgiProtocol,
    AsgiScope,
    AsgiStreamChannel,
    EmptyAwaitable,
    Headers,
    ReadyAwaitable,
    Request,
    RequestTask,
    Response,
    RsgiMountProtocol,
    RSGIProtocolClosed,
    RSGIProtocolError,
    ValueAwaitable,
    WsgiFileWrapper,
    WsgiMountCapture,
    drive_asgi_batch,
    drive_native_batch,
    encode_sse_message,
    init_transport,
    set_stream_sink,
)
from vertebra.framework.exceptions import NotFoundException
from vertebra.framework.params import ParamValidationError
from vertebra.framework.queues.background import BackgroundResponse
from vertebra.framework.routing.router import get
from vertebra.framework.security import PermissionDeniedError
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext, handle_exception_sync
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.server.loops import EventLoopPool
from vertebra.server.mounts.spec import AsgiMountRunner
from vertebra.server.protocols.asgi._wire import (
    HeaderFilter,
    compile_guard_pattern,
    is_static_route,
)
from vertebra.server.protocols.asgi.queues import (
    AsgiProtocolError,
    AsgiReceive,
    AsgiResponse,
    AsgiSend,
)
from vertebra.server.protocols.asgi.runner import AsgiLifespan, AsgiRunner
from vertebra.server.protocols.wsgi.adapter import WsgiError
from vertebra.server.responses import coercion as _responses_mod
from vertebra.server.responses.coercion import await_async_item
from vertebra.server.routing.compiled import (
    FASTPATH_ATTR,
    CompiledRouteBase,
    get_attached_fastpath,
    has_custom_exception_handlers,
    set_attached_fastpath,
)
from vertebra.storage import AsyncObjectStore, StreamingStorageResponse


async def _noop_app(scope: Any, receive: Any, send: Any) -> None:
    del scope, receive, send


def _build_scope(req: Request, *, mount_prefix: str = "") -> AsgiScope:
    runner = AsgiRunner(_noop_app, mount_prefix=mount_prefix)
    return runner._build_scope(req)


def test_build_scope_basic_get() -> None:
    req = Request.from_parts("GET", "/items?page=2")
    scope = _build_scope(req)
    assert scope["type"] == "http"
    assert scope["method"] == "GET"
    assert scope["path"] == "/items"
    assert scope["query_string"] == b"page=2"
    assert scope["asgi"] == {"version": "3.0", "spec_version": "2.4"}


def test_build_scope_raw_path_preserved() -> None:
    req = Request.from_parts("GET", "/caf%C3%A9")
    scope = _build_scope(req)
    assert scope["path"] == "/café"
    assert scope["raw_path"] == b"/caf%C3%A9"


def test_build_scope_headers_encoded_as_byte_pairs() -> None:
    req = Request.from_parts("GET", "/hello", headers=[("Content-Type", "application/json"), ("X-Custom", "val")])
    scope = _build_scope(req)
    hdrs = scope["headers"]
    assert isinstance(hdrs, list)
    assert (b"content-type", b"application/json") in hdrs
    assert (b"x-custom", b"val") in hdrs


def test_build_scope_lazy_headers_materialised_on_access() -> None:
    req = Request.from_parts("GET", "/hello", headers=[("Host", "localhost")])
    scope = _build_scope(req)
    hdrs = scope["headers"]
    assert hdrs == [(b"host", b"localhost")]
    assert scope["headers"] == hdrs


def test_build_scope_lazy_headers_Resolved_By_get() -> None:
    req = Request.from_parts("GET", "/hello", headers=[("Accept", "*/*")])
    scope = _build_scope(req)
    hdrs = scope.get("headers")
    assert hdrs == [(b"accept", b"*/*")]


def test_build_scope_lazy_headers_Resolved_By_items() -> None:
    req = Request.from_parts("GET", "/hello", headers=[("X-Test", "1")])
    scope = _build_scope(req)
    items_dict = dict(scope.items())
    assert items_dict["headers"] == [(b"x-test", b"1")]


def test_build_scope_lazy_headers_Resolved_By_values() -> None:
    req = Request.from_parts("GET", "/hello", headers=[("X-Val", "v")])
    scope = _build_scope(req)
    vals = list(scope.values())
    assert [(b"x-val", b"v")] in vals


def test_build_scope_lazy_headers_Resolved_By_copy() -> None:
    req = Request.from_parts("GET", "/hello", headers=[("X-Copy", "c")])
    scope = _build_scope(req)
    copied = scope.copy()
    assert copied["headers"] == [(b"x-copy", b"c")]
    assert isinstance(copied, dict)


def test_build_scope_client_and_server_tuples() -> None:
    req = Request.from_parts("GET", "/hello")
    scope = _build_scope(req)
    assert scope["client"] == ("127.0.0.1", 0)
    assert scope["server"] == ("127.0.0.1", 8000)


def test_build_scope_http_version_and_scheme_defaults() -> None:
    req = Request.from_parts("GET", "/hello")
    scope = _build_scope(req)
    assert scope["http_version"] == "1.1"
    assert scope["scheme"] == "http"


def test_build_scope_root_path_empty_by_default() -> None:
    req = Request.from_parts("GET", "/hello")
    scope = _build_scope(req)
    assert scope["root_path"] == ""


def test_build_scope_native_vertebra_request() -> None:
    """Verify AsgiRunner._build_scope works with a real Rust Request."""
    req = Request.from_parts(
        "POST",
        "/users",
        b'{"name":"alice"}',
        request_id=42,
        handler_id=7,
        headers=[("content-type", "application/json"), ("x-req-id", "abc")],
    )
    scope = _build_scope(req)
    assert scope["type"] == "http"
    assert scope["method"] == "POST"
    assert scope["path"] == "/users"
    assert scope["raw_path"] == b"/users"
    hdrs = cast("list[tuple[bytes, bytes]]", scope["headers"])
    assert (b"content-type", b"application/json") in hdrs
    assert (b"x-req-id", b"abc") in hdrs


def test_asgi_receive_returns_body_then_blocks_until_disconnect() -> None:
    recv = AsgiReceive(b"hello")

    async def _run() -> tuple[dict[str, Any], dict[str, Any]]:
        msg1 = await recv()
        disconnect_event = asyncio.Event()
        recv._disconnect_event = disconnect_event
        disconnect_event.set()
        msg2 = await recv()
        return msg1, msg2

    msg1, msg2 = asyncio.run(_run())
    assert msg1 == {"type": "http.request", "body": b"hello", "more_body": False}
    assert msg2 == {"type": "http.disconnect"}


def test_asgi_receive_empty_body_when_none() -> None:
    recv = AsgiReceive(b"")
    msg = asyncio.run(recv())
    assert msg == {"type": "http.request", "body": b"", "more_body": False}


def test_asgi_receive_waits_for_disconnect_event() -> None:
    """Second receive() blocks until disconnect_event is set."""
    ev = asyncio.Event()
    recv = AsgiReceive(b"data", disconnect_event=ev)

    async def _run() -> dict[str, Any]:
        await recv()

        async def _trigger() -> None:
            await asyncio.sleep(0)
            ev.set()

        task = asyncio.create_task(_trigger())
        msg = await recv()
        await task
        return msg

    msg = asyncio.run(_run())
    assert msg == {"type": "http.disconnect"}


def test_asgi_send_happy_path_single_chunk() -> None:
    send = AsgiSend(request_id=5)

    async def _run() -> None:
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-type", b"text/plain")],
            }
        )
        await send(
            {
                "type": "http.response.body",
                "body": b"world",
                "more_body": False,
            }
        )

    asyncio.run(_run())
    resp = send.response
    assert resp.status == 200
    assert resp.body == b"world"
    assert resp.headers == [("content-type", "text/plain")]
    assert resp.request_id == 5


def test_asgi_send_multi_chunk_body_concatenation() -> None:
    send = AsgiSend()

    async def _run() -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"chunk1-", "more_body": True})
        await send({"type": "http.response.body", "body": b"chunk2", "more_body": False})

    asyncio.run(_run())
    assert send.response.body == b"chunk1-chunk2"


async def test_asgi_send_body_before_start_raises() -> None:
    send = AsgiSend()
    with pytest.raises(AsgiProtocolError, match="before 'http.response.start'"):
        await send({"type": "http.response.body", "body": b"oops"})


def test_asgi_send_duplicate_start_raises() -> None:
    send = AsgiSend()

    async def _run() -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.start", "status": 200, "headers": []})

    with pytest.raises(AsgiProtocolError, match="Duplicate"):
        asyncio.run(_run())


def test_asgi_send_body_after_complete_raises() -> None:
    send = AsgiSend()

    async def _run() -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"done", "more_body": False})
        await send({"type": "http.response.body", "body": b"extra"})

    with pytest.raises(AsgiProtocolError, match="already complete"):
        asyncio.run(_run())


def test_asgi_send_response_before_start_raises() -> None:
    send = AsgiSend()
    with pytest.raises(AsgiProtocolError, match="did not send"):
        _ = send.response


def test_asgi_send_unknown_message_type_raises() -> None:
    send = AsgiSend()

    async def _run() -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "websocket.accept"})

    with pytest.raises(AsgiProtocolError, match="Unexpected"):
        asyncio.run(_run())


def test_asgi_send_chunk_callback_invoked() -> None:
    chunks_seen: list[tuple[int, bytes]] = []
    send = AsgiSend(request_id=9, on_chunk=lambda rid, data: chunks_seen.append((rid, data)))

    async def _run() -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"a", "more_body": True})
        await send({"type": "http.response.body", "body": b"b", "more_body": False})

    asyncio.run(_run())
    assert chunks_seen == [(9, b"a"), (9, b"b")]


def test_asgi_runner_simple_200_response() -> None:
    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        await receive()
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"x-powered-by", b"vertebra")],
            }
        )
        await send({"type": "http.response.body", "body": b"ok"})

    runner = AsgiRunner(app)
    resp = asyncio.run(runner.run_single(Request.from_parts("GET", "/hello", request_id=7)))
    assert resp.status == 200
    assert resp.body == b"ok"
    assert resp.request_id == 7


def test_asgi_runner_app_exception_before_start_returns_500() -> None:
    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        raise ValueError("boom")

    runner = AsgiRunner(app)
    resp = asyncio.run(runner.run_single(Request.from_parts("GET", "/hello", request_id=3)))
    assert resp.status == 500
    assert b"Internal Server Error" in resp.body
    assert resp.request_id == 3


def test_asgi_runner_app_exception_after_start_returns_500() -> None:
    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        raise RuntimeError("mid-flight crash")

    runner = AsgiRunner(app)
    resp = asyncio.run(runner.run_single(Request.from_parts("GET", "/hello", request_id=4)))
    assert resp.status == 500
    assert resp.request_id == 4


def test_asgi_runner_run_batch_concurrent() -> None:
    order: list[int] = []
    fast_done = asyncio.Event()

    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        path = scope["path"]
        idx = int(path.lstrip("/"))
        if idx == 0:
            await asyncio.wait_for(fast_done.wait(), timeout=2.0)
        order.append(idx)
        if idx == 1:
            fast_done.set()
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": f"r{idx}".encode()})

    runner = AsgiRunner(app)
    reqs = [
        Request.from_parts("GET", "/0", request_id=10),
        Request.from_parts("GET", "/1", request_id=11),
    ]
    resps = asyncio.run(runner.run_batch(reqs))
    assert len(resps) == 2
    assert resps[0].body == b"r0"
    assert resps[1].body == b"r1"
    assert order == [1, 0]


def test_asgi_runner_sync_batch_execution() -> None:
    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        await receive()
        await send({"type": "http.response.start", "status": 201, "headers": []})
        await send({"type": "http.response.body", "body": b"created"})

    runner = AsgiRunner(app)
    try:
        results = runner(
            [
                Request.from_parts("GET", "/hello", request_id=1),
                Request.from_parts("GET", "/hello", request_id=2),
            ]
        )
        assert len(results) == 2
        assert all(isinstance(r, AsgiResponse) for r in results)
        assert results[0].status == 201
        assert results[1].body == b"created"
    finally:
        runner.close()


def test_asgi_runner_empty_batch_returns_empty() -> None:
    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        pass

    runner = AsgiRunner(app)
    assert runner([]) == []
    runner.close()


def test_asgi_runner_custom_loop_not_closed_by_runner() -> None:
    loop = asyncio.new_event_loop()

    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"hi"})

    runner = AsgiRunner(app, loop=loop)
    results = runner([Request.from_parts("GET", "/hello")])
    assert results[0].body == b"hi"
    runner.close()
    assert not loop.is_closed()
    loop.close()


def test_asgi_runner_Works_Inside_Running_Loop() -> None:
    """Runner uses run_coroutine_threadsafe when loop is already running."""
    loop = asyncio.new_event_loop()
    started = threading.Event()
    loop.call_soon(started.set)
    t = threading.Thread(target=loop.run_forever, daemon=True)
    t.start()
    assert started.wait(timeout=2.0)

    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"threaded"})

    try:
        runner = AsgiRunner(app, loop=loop)
        results = runner([Request.from_parts("GET", "/hello")])
        assert results[0].body == b"threaded"
    finally:
        loop.call_soon_threadsafe(loop.stop)
        t.join(timeout=2)
        loop.close()


def test_asgi_wire_guard_pattern_compilation() -> None:
    pat = compile_guard_pattern("/users/{user_id}/posts/{post_id:int}")
    assert pat.match("/users/42/posts/99")
    assert not pat.match("/users/42")
    assert not pat.match("/users/42/posts/99/extra")


def test_asgi_wire_is_static_route() -> None:
    assert is_static_route("/health") is True
    assert is_static_route("/api/v1/items") is True
    assert is_static_route("/users/{id}") is False
    assert is_static_route("/files/{path:path}") is False


def test_asgi_wire_header_filter_required_and_blocked() -> None:
    hf = HeaderFilter(
        required={"authorization": "", "x-api-version": "2"},
        blocked={"x- banned"},
    )
    ok, code = hf.check({"Authorization": "Bearer tok", "X-Api-Version": "2"})
    assert ok is True
    assert code == 200

    ok, code = hf.check({"X-Api-Version": "2"})
    assert ok is False
    assert code == 401

    ok, code = hf.check({"Authorization": "Bearer tok", "X-Api-Version": "1"})
    assert ok is False
    assert code == 403

    ok, code = hf.check({"Authorization": "Bearer tok", "X-Api-Version": "2", "X- Banned": "yes"})
    assert ok is False
    assert code == 403


def test_build_scope_mount_prefix_strips_prefix_and_sets_root_path() -> None:
    req = Request.from_parts("GET", "/sub/items")
    scope = _build_scope(req, mount_prefix="/sub")
    assert scope["path"] == "/items"
    assert scope["raw_path"] == b"/items"
    assert scope["root_path"] == "/sub"


def test_build_scope_mount_prefix_exact_prefix_becomes_slash() -> None:
    req = Request.from_parts("GET", "/sub")
    scope = _build_scope(req, mount_prefix="/sub")
    assert scope["path"] == "/"
    assert scope["raw_path"] == b"/"
    assert scope["root_path"] == "/sub"


def test_asgi_runner_mount_prefix_propagated_to_scope() -> None:
    seen_scopes: list[Any] = []

    async def sub_app(scope: Any, receive: Any, send: Any) -> None:
        seen_scopes.append(scope)
        await receive()
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"mounted"})

    runner = AsgiRunner(sub_app, mount_prefix="/api/v2")
    try:
        results = runner([Request.from_parts("GET", "/api/v2/users")])
        assert results[0].body == b"mounted"
        assert seen_scopes[0]["path"] == "/users"
        assert seen_scopes[0]["root_path"] == "/api/v2"
    finally:
        runner.close()


def test_asgi_runner_handle_path_convenience() -> None:
    """AsgiRunner.handle_path constructs a native Request from path and runs the app."""
    seen: list[dict[str, Any]] = []

    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        msg = await receive()
        seen.append(
            {
                "path": scope["path"],
                "root_path": scope["root_path"],
                "method": scope["method"],
                "query_string": scope["query_string"],
                "headers": list(scope["headers"]),
                "body": msg["body"],
            }
        )
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"x-Echo", scope["path"].encode())],
            }
        )
        await send({"type": "http.response.body", "body": b"handled"})

    runner = AsgiRunner(app)
    resp = asyncio.run(runner.handle_path("/test/path", method="POST", body=b"payload"))
    assert resp.status == 200
    assert resp.body == b"handled"
    assert seen[0]["path"] == "/test/path"
    assert seen[0]["method"] == "POST"
    assert seen[0]["body"] == b"payload"

    resp_q = asyncio.run(
        runner.handle_path(
            "/search",
            query="a=1",
            headers=Headers.from_pairs([("X-Trace", "abc")]),
            request_id=77,
        )
    )
    assert resp_q.status == 200
    assert resp_q.request_id == 77
    assert seen[1]["path"] == "/search"
    assert seen[1]["query_string"] == b"a=1"
    assert (b"x-trace", b"abc") in seen[1]["headers"]

    mounted = AsgiRunner(app, mount_prefix="/api")
    resp_m = asyncio.run(mounted.handle_path("/api/items", query="page=3", headers={"X-Tenant": "acme"}))
    assert resp_m.status == 200
    assert seen[2]["root_path"] == "/api"
    assert seen[2]["path"] == "/items"
    assert seen[2]["query_string"] == b"page=3"
    assert (b"x-tenant", b"acme") in seen[2]["headers"]


def test_rust_empty_and_value_awaitables_complete_without_suspension() -> None:
    """Verify EmptyAwaitable and ValueAwaitable resolve synchronously and thread-safely."""
    shared_empty = EmptyAwaitable()
    shared_val = ValueAwaitable({"ok": True})

    def _step_worker(_idx: int) -> tuple[object, object]:
        coro_empty = shared_empty.__await__()
        with pytest.raises(StopIteration) as empty_stop:
            next(coro_empty)
        coro_val = shared_val.__await__()
        with pytest.raises(StopIteration) as val_stop:
            next(coro_val)
        return (empty_stop.value.value, val_stop.value.value)

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(_step_worker, range(64)))

    assert all(r == (None, {"ok": True}) for r in results)


async def test_native_awaitables_can_be_reused() -> None:
    payload = object()
    empty = EmptyAwaitable()
    ready = ValueAwaitable(payload)
    for _ in range(2):
        await empty
        assert await ready is payload


async def test_asgi_protocol_unary_multi_chunk_and_disconnect() -> None:
    """Verify AsgiProtocol state machine across unary, multi-chunk, and disconnect events."""
    proto = AsgiProtocol(b"inbound-body", request_id=41)
    first_msg = await proto.receive()
    assert first_msg == {"type": "http.request", "body": b"inbound-body", "more_body": False}

    await proto.send(
        {
            "type": "http.response.start",
            "status": 202,
            "headers": [(b"content-type", b"text/plain"), (b"x-mode", b"rust")],
        }
    )
    assert proto.started is True
    complete_after_start = proto.complete
    assert complete_after_start is False
    await proto.send({"type": "http.response.body", "body": b"part-a|", "more_body": True})
    complete_after_first_chunk = proto.complete
    assert complete_after_first_chunk is False
    await proto.send({"type": "http.response.body", "body": b"part-b", "more_body": False})
    assert proto.complete is True

    resp = proto.take_response()
    assert resp.status == 202
    assert resp.body == b"part-a|part-b"
    assert resp.request_id == 41
    assert (b"x-mode", b"rust") in resp.headers

    proto.notify_disconnect()
    disc_msg = await proto.receive()
    assert disc_msg == {"type": "http.disconnect"}


async def test_drive_asgi_batch_unary_zero_task_and_suspending_fallback() -> None:
    """Verify drive_asgi_batch executes unary handlers with zero tasks and resumes suspending coroutines."""
    init_transport()
    seen_bodies: list[bytes] = []
    loop = asyncio.get_running_loop()
    orig_create_task = loop.create_task
    task_creations: list[asyncio.Task[Any]] = []

    def tracked_create_task(coro: Any, **kwargs: Any) -> asyncio.Task[Any]:
        t = orig_create_task(coro, **kwargs)
        task_creations.append(t)
        return t

    async def unary_app(scope: Any, receive: Any, send: Any) -> None:
        event = await receive()
        seen_bodies.append(event["body"])
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-type", b"text/plain")],
            }
        )
        await send({"type": "http.response.body", "body": scope["path"].encode("utf-8")})

    reqs = [
        Request.from_parts("POST", "/u1", b"b1", request_id=501),
        Request.from_parts("POST", "/u2", b"b2", request_id=502),
    ]
    create_task_attr = "create_task"
    setattr(loop, create_task_attr, tracked_create_task)
    try:
        inline_count = drive_asgi_batch(unary_app, reqs, loop_obj=loop)
    finally:
        setattr(loop, create_task_attr, orig_create_task)

    assert inline_count == 2
    assert len(task_creations) == 0
    assert seen_bodies == [b"b1", b"b2"]

    completed_async: list[str] = []
    release_sleep = asyncio.Event()

    async def mixed_app(scope: Any, receive: Any, send: Any) -> None:
        path = scope["path"]
        if path == "/boom":
            raise RuntimeError("boom")
        if path == "/sleep":
            await asyncio.wait_for(release_sleep.wait(), timeout=2.0)
        await receive()
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})
        completed_async.append(path)

    mixed_reqs = [
        Request.from_parts("GET", "/fast", b"", request_id=601),
        Request.from_parts("GET", "/sleep", b"", request_id=602),
        Request.from_parts("GET", "/boom", b"", request_id=603),
    ]
    task_creations.clear()
    setattr(loop, create_task_attr, tracked_create_task)
    try:
        before_tasks = asyncio.all_tasks(loop)
        inline_mixed = drive_asgi_batch(mixed_app, mixed_reqs, loop_obj=loop)
        assert inline_mixed == 2
        assert len(task_creations) == 0
        pending = [t for t in cast("set[Any]", asyncio.all_tasks(loop) - before_tasks) if isinstance(t, RequestTask)]
        assert len(pending) == 1
        release_sleep.set()
        await asyncio.gather(*pending)
    finally:
        setattr(loop, create_task_attr, orig_create_task)

    assert completed_async == ["/fast", "/sleep"]


def test_asgi_lifespan_startup_shutdown_state_and_unsupported_app() -> None:
    """Verify AsgiLifespan executes startup/shutdown hooks, populates state, and ignores HTTP-only apps."""
    events: list[str] = []

    async def lifespan_app(scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            while True:
                msg = await receive()
                if msg["type"] == "lifespan.startup":
                    events.append("startup")
                    scope["state"]["db_pool"] = "ready"
                    await send({"type": "lifespan.startup.complete"})
                elif msg["type"] == "lifespan.shutdown":
                    events.append("shutdown")
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        await receive()
        state_val = scope.get("state", {}).get("db_pool", "missing")
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": state_val.encode("utf-8")})

    with AsgiLifespan(lifespan_app) as state:
        assert events == ["startup"]
        assert state == {"db_pool": "ready"}
        runner = AsgiRunner(lifespan_app, lifespan_state=state)
        try:
            res = runner([Request.from_parts("GET", "/check")])
            assert res[0].status == 200
            assert res[0].body == b"ready"
        finally:
            runner.close()

    assert events == ["startup", "shutdown"]

    async def failing_lifespan_app(scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            msg = await receive()
            if msg["type"] == "lifespan.startup":
                await send({"type": "lifespan.startup.failed", "message": "db offline"})

    with pytest.raises(RuntimeError, match="db offline"), AsgiLifespan(failing_lifespan_app):
        pass

    async def http_only_app(scope: Any, receive: Any, send: Any) -> None:
        assert scope["type"] == "http"
        await receive()
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    lifespan_ctx = AsgiLifespan(http_only_app)
    with lifespan_ctx as empty_state:
        assert empty_state == {}
        assert lifespan_ctx.supported is False


async def test_asgi_scope_and_protocol_body_bytes_and_raw_response() -> None:
    """Verify AsgiScope.body_bytes, AsgiProtocol.body_bytes/__call__/send_raw_response, and AsgiSend.send_raw_response."""
    scope = AsgiScope.from_parts(method="POST", path="/echo", body=b"raw-body")
    assert scope.body_bytes() == b"raw-body"

    proto = AsgiProtocol(b"proto-body", request_id=99)
    assert proto.body_bytes() == b"proto-body"
    await cast(
        "Awaitable[None]", proto.send_raw_response(201, [(b"content-type", b"application/json")], b'{"ok":true}')
    )
    assert proto.started is True
    assert proto.complete is True
    resp = proto.take_response()
    assert resp.status == 201
    assert resp.body == b'{"ok":true}'
    assert (b"content-type", b"application/json") in resp.headers

    proto2 = AsgiProtocol(b"", request_id=100)
    await cast("Awaitable[None]", proto2({"type": "http.response.start", "status": 204, "headers": []}))
    await cast("Awaitable[None]", proto2({"type": "http.response.body", "body": b""}))
    assert proto2.take_response().status == 204

    send = AsgiSend(request_id=77)
    raw_pair = (b"x-fast", b"1")
    backing = bytearray(b"fast-zero-copy-body")
    await cast("Awaitable[None]", send.send_raw_response(202, [raw_pair], memoryview(backing)))
    assert send.started is True
    assert send.complete is True
    assert send.raw_headers == [raw_pair]
    assert send.raw_headers[0] is raw_pair
    assert send.response.status == 202
    assert isinstance(send.response.body, memoryview)
    assert send.response.zero_copy_buffer is not None
    assert send.response.zero_copy_buffer.obj is backing
    assert bytes(send.response.body) == b"fast-zero-copy-body"
    assert send.response.raw_headers == [raw_pair]
    assert send.response.headers == [("x-fast", "1")]


async def test_drive_native_batch_and_flattened_compile_handler_spec() -> None:
    """Verify flattened compile_handler_spec and drive_native_batch C-API PyIter_Send stepping."""

    @get("/users/{user_id:int}")
    async def parameterized_async(user_id: int, tag: str = "v1") -> dict[str, Any]:
        return {"user_id": user_id, "tag": tag}

    spec = compile_handler_spec(parameterized_async)
    req = Request.from_parts("GET", "/users/42?tag=fast", request_id=701, handler_id=1)
    coro = spec.invoker(req)
    try:
        assert coro.__qualname__ == parameterized_async.__qualname__
    finally:
        coro.close()

    init_transport()
    loop = asyncio.get_running_loop()
    orig_create_task = loop.create_task
    task_creations: list[asyncio.Task[Any]] = []

    def tracked_create_task(c: Any, **kwargs: Any) -> asyncio.Task[Any]:
        t = orig_create_task(c, **kwargs)
        task_creations.append(t)
        return t

    completed_tags: list[str] = []
    release_slow = asyncio.Event()

    async def fast_coro() -> dict[str, Any]:
        completed_tags.append("fast")
        return {"ok": True}

    async def slow_coro() -> bytes:
        await asyncio.wait_for(release_slow.wait(), timeout=2.0)
        completed_tags.append("slow")
        return b"slow-done"

    create_task_attr = "create_task"
    setattr(loop, create_task_attr, tracked_create_task)
    try:
        before_tasks = asyncio.all_tasks(loop)
        inline = drive_native_batch(
            [
                (710, fast_coro(), 200),
                (711, slow_coro(), 200),
            ],
            loop_obj=loop,
        )
        assert inline == 1
        assert len(task_creations) == 0
        pending = [t for t in cast("set[Any]", asyncio.all_tasks(loop) - before_tasks) if isinstance(t, RequestTask)]
        assert len(pending) == 1
        release_slow.set()
        await asyncio.gather(*pending)
    finally:
        setattr(loop, create_task_attr, orig_create_task)

    assert completed_tags == ["fast", "slow"]


@pytest.mark.parametrize(
    ("chunk_kind", "first_msg", "second_msg", "expected_first", "expected_second"),
    [
        (
            "body",
            {"type": "http.response.body", "body": b"alpha|", "more_body": True},
            {"type": "http.response.body", "body": b"omega", "more_body": False},
            b"alpha|",
            b"omega",
        ),
        (
            "zerocopysend",
            {"type": "http.response.zerocopysend", "buffer": memoryview(b"zc-1|"), "more_body": True},
            {"type": "http.response.zerocopysend", "buffer": memoryview(b"zc-2"), "more_body": False},
            b"zc-1|",
            b"zc-2",
        ),
        (
            "sse",
            {"type": "http.response.sse", "event": "tick", "data": "one", "more_body": True},
            {"type": "http.response.sse", "data": "", "more_body": False},
            b"event: tick\r\ndata: one\r\n\r\n",
            b"",
        ),
    ],
)
async def test_rust_asgi_protocol_flushes_progressive_chunks_before_gate_release(
    chunk_kind: str,
    first_msg: dict[str, Any],
    second_msg: dict[str, Any],
    expected_first: bytes,
    expected_second: bytes,
) -> None:
    """Verify Rust AsgiProtocol flushes body, zerocopysend, and sse chunks before generator gate release."""
    del chunk_kind
    init_transport()
    frames: list[tuple[int, int, int, list[tuple[bytes, bytes]], bytes]] = []
    gate = asyncio.Event()
    first_flushed = asyncio.Event()
    terminal_flushed = asyncio.Event()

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
        return True

    async def streaming_app(scope: Any, receive: Any, send: Any) -> None:
        del scope
        await receive()
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-type", b"text/event-stream")],
            }
        )
        await send(first_msg)
        await send({"type": "http.response.body", "body": b"", "more_body": True})
        await gate.wait()
        await send(second_msg)

    loop = asyncio.get_running_loop()
    set_stream_sink(sink)
    try:
        drive_asgi_batch(
            streaming_app,
            [Request.from_parts("GET", "/events", b"", request_id=901)],
            loop_obj=loop,
        )
        await asyncio.wait_for(first_flushed.wait(), timeout=1.0)
        assert not gate.is_set()
        assert frames == [
            (
                901,
                200,
                STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
                [(b"content-type", b"text/event-stream")],
                expected_first,
            )
        ]
        gate.set()
        await asyncio.wait_for(terminal_flushed.wait(), timeout=1.0)
        assert len(frames) == 2
        assert frames[1] == (
            901,
            200,
            STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL,
            [],
            expected_second,
        )
    finally:
        set_stream_sink(None)


@pytest.mark.parametrize("scenario", ["trailers", "mid_stream_error", "disconnect"])
async def test_rust_asgi_protocol_trailers_error_and_disconnect(scenario: str) -> None:
    """Verify Rust AsgiProtocol defers FLAG_FINAL for trailers, emits FLAG_ERROR, and signals disconnect."""
    init_transport()
    frames: list[tuple[int, int, int, list[tuple[bytes, bytes]], bytes]] = []
    terminal_flushed = asyncio.Event()
    accept_client = scenario != "disconnect"

    def sink(
        req_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]],
        body: bytes,
    ) -> bool:
        frames.append((req_id, status, flags, headers, body))
        if (flags & (STREAM_FLAG_FINAL | STREAM_FLAG_ERROR)) != 0:
            terminal_flushed.set()
        return accept_client

    set_stream_sink(sink)
    try:
        if scenario == "trailers":
            proto_trailers = AsgiProtocol(b"", request_id=910, direct_submit=True)
            await proto_trailers.send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-type", b"application/grpc")],
                    "trailers": True,
                }
            )
            await proto_trailers.send({"type": "http.response.body", "body": b"grpc-frame", "more_body": False})
            assert len(frames) == 1
            assert frames[0][2] == (STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT)
            assert frames[0][4] == b"grpc-frame"
            await proto_trailers.send(
                {
                    "type": "http.response.trailers",
                    "headers": [(b"grpc-status", b"0")],
                    "more_trailers": False,
                }
            )
            assert len(frames) == 2
            assert frames[1] == (
                910,
                200,
                STREAM_FLAG_STREAMING | STREAM_FLAG_TRAILERS | STREAM_FLAG_FINAL,
                [(b"grpc-status", b"0")],
                b"",
            )
        elif scenario == "mid_stream_error":
            loop = asyncio.get_running_loop()

            async def crashing_stream_app(scope: Any, receive: Any, send: Any) -> None:
                del scope, receive
                await send({"type": "http.response.start", "status": 200, "headers": []})
                await send({"type": "http.response.body", "body": b"partial", "more_body": True})
                await asyncio.sleep(0)
                msg = "stream failed mid-flight"
                raise RuntimeError(msg)

            drive_asgi_batch(
                crashing_stream_app,
                [Request.from_parts("GET", "/crash", b"", request_id=911)],
                loop_obj=loop,
            )
            await asyncio.wait_for(terminal_flushed.wait(), timeout=1.0)
            assert [f[2] for f in frames] == [
                STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
                STREAM_FLAG_STREAMING | STREAM_FLAG_ERROR,
            ]
            assert frames[0][4] == b"partial"
        else:
            proto_disc = AsgiProtocol(b"", request_id=912, direct_submit=True)
            await proto_disc.receive()
            disc_fut = proto_disc.receive()
            await proto_disc.send({"type": "http.response.start", "status": 200, "headers": []})
            with pytest.raises(ConnectionResetError):
                await proto_disc.send({"type": "http.response.body", "body": b"drop", "more_body": True})
            disc_event = await asyncio.wait_for(disc_fut, timeout=1.0)
            assert disc_event == {"type": "http.disconnect"}
    finally:
        set_stream_sink(None)


@pytest.mark.parametrize(
    "scenario",
    ["multi_chunk", "empty_start_flush", "trailers", "unary_unchanged"],
)
async def test_python_asgi_send_stream_submitter_modes(scenario: str) -> None:
    """Verify Python AsgiSend streams progressively via stream_submitter without buffering."""
    emitted: list[tuple[int, int, int, list[tuple[bytes, bytes]], bytes]] = []

    def submitter(
        req_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]],
        body: bytes,
    ) -> None:
        emitted.append((req_id, status, flags, headers, body))

    send = AsgiSend(request_id=70, stream_submitter=submitter)
    if scenario == "multi_chunk":
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [("content-type", "text/plain")],
            }
        )
        await send({"type": "http.response.body", "body": b"c1|", "more_body": True})
        assert len(emitted) == 1
        await send({"type": "http.response.body", "body": b"", "more_body": True})
        assert len(emitted) == 1
        await send({"type": "http.response.body", "body": b"c2", "more_body": False})
        assert send.streamed is True
        assert send.response.body == b""
        assert emitted == [
            (70, 200, STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT, [(b"content-type", b"text/plain")], b"c1|"),
            (70, 200, STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL, [], b"c2"),
        ]
    elif scenario == "empty_start_flush":
        await send(
            {
                "type": "http.response.start",
                "status": 202,
                "headers": [(b"x-flush", b"1")],
            }
        )
        await send({"type": "http.response.body", "body": b"", "more_body": True})
        assert emitted == [
            (70, 202, STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT, [(b"x-flush", b"1")], b""),
        ]
        await send({"type": "http.response.body", "body": b"done", "more_body": False})
        assert emitted[1] == (70, 202, STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL, [], b"done")
    elif scenario == "trailers":
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"x-proto", b"h2")],
                "trailers": True,
            }
        )
        await send({"type": "http.response.body", "body": b"payload", "more_body": False})
        assert len(emitted) == 1
        assert emitted[0][2] == (STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT)
        await send({"type": "http.response.trailers", "headers": [("x-digest", "sha256")]})
        assert emitted[1] == (
            70,
            200,
            STREAM_FLAG_STREAMING | STREAM_FLAG_TRAILERS | STREAM_FLAG_FINAL,
            [(b"x-digest", b"sha256")],
            b"",
        )
    else:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"unary", "more_body": False})
        assert send.streamed is False
        assert emitted == []
        assert send.response.body == b"unary"


@pytest.mark.parametrize("runner_kind", ["asgi_runner", "mount_runner"])
@pytest.mark.parametrize("outcome", ["ok", "mid_stream_error", "disconnect"])
async def test_python_asgi_execute_and_submit_streaming_and_errors(
    runner_kind: str,
    outcome: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify AsgiRunner and _AsgiMountRunner stream fallback frames, emit FLAG_ERROR, and handle disconnect."""
    stream_calls: list[tuple[int, int, int, list[tuple[bytes, bytes]], bytes]] = []
    unary_calls: list[Any] = []
    disconnect_observed: list[dict[str, Any]] = []

    def fake_stream_submit(
        req_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]],
        body: bytes,
    ) -> None:
        stream_calls.append((req_id, status, flags, headers, body))
        if outcome == "disconnect":
            raise ConnectionResetError("peer closed")

    monkeypatch.setattr("vertebra.server.protocols.asgi.runner.submit_stream_frame", fake_stream_submit)
    monkeypatch.setattr("vertebra.server.protocols.asgi.runner.submit_response", unary_calls.append)
    monkeypatch.setattr("vertebra.server.mounts.spec.submit_stream_frame", fake_stream_submit)
    monkeypatch.setattr("vertebra.server.mounts.spec.submit_response", unary_calls.append)

    async def app(scope: Any, receive: Any, send: Any) -> None:
        del scope
        await receive()
        await send({"type": "http.response.start", "status": 200, "headers": [(b"x-m", b"1")]})
        try:
            await send({"type": "http.response.body", "body": b"first-", "more_body": True})
        except ConnectionResetError:
            disconnect_observed.append(await receive())
            raise
        if outcome == "mid_stream_error":
            msg = "boom after start"
            raise ValueError(msg)
        await send({"type": "http.response.body", "body": b"second", "more_body": False})

    req = Request.from_parts("GET", "/stream", request_id=950)
    if runner_kind == "asgi_runner":
        runner = AsgiRunner(app)
        await runner._execute_and_submit(req, 950)
    else:
        pool = EventLoopPool(size=2)
        try:
            mount_runner = AsgiMountRunner(app, pool)
            await mount_runner._execute_and_submit(req)
        finally:
            pool.stop()

    assert unary_calls == []
    if outcome == "ok":
        assert [c[2] for c in stream_calls] == [
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
            STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL,
        ]
        assert b"".join(c[4] for c in stream_calls) == b"first-second"
    elif outcome == "mid_stream_error":
        assert [c[2] for c in stream_calls] == [
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
            STREAM_FLAG_STREAMING | STREAM_FLAG_ERROR,
        ]
    else:
        assert len(stream_calls) == 1
        assert disconnect_observed == [{"type": "http.disconnect"}]


def test_asgi_lifespan_startup_timeout_cancels_and_awaits_task() -> None:
    """AsgiLifespan.startup cancels and awaits the stalled lifespan task when startup times out."""
    task_cancelled = asyncio.Event()

    async def stalled_lifespan(scope: dict[str, Any], receive: Any, _send: Any) -> None:
        if scope["type"] != "lifespan":
            return
        msg = await receive()
        assert msg["type"] == "lifespan.startup"
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            task_cancelled.set()
            raise

    async def _run_check() -> None:
        lifespan = AsgiLifespan(stalled_lifespan, timeout=0.05)
        with pytest.raises(TimeoutError):
            await lifespan.startup()
        assert task_cancelled.is_set()
        assert lifespan._task is not None
        assert lifespan._task.done()

    asyncio.run(_run_check())


class _SlottedDictStateApp:
    __slots__ = ("state",)

    def __init__(self) -> None:
        self.state: dict[str, Any] = {}


class _SlottedAttrStateApp:
    __slots__ = ("state",)

    def __init__(self) -> None:
        self.state = SimpleNamespace()


class _SlottedStatelessApp:
    __slots__ = ()


def _custom_exception_handler(_req: Any, _exc: Any) -> None:
    return None


@pytest.mark.parametrize("target_kind", ["dict_attr", "slotted_dict_state", "slotted_attr_state"])
def test_attached_fastpath_helpers_store_and_read_single_attr(target_kind: str) -> None:
    """set_attached_fastpath and get_attached_fastpath use __vertebra_fastpath__ across app and state."""
    sentinel = SimpleNamespace(dispatch=lambda *_args, **_kwargs: None)
    if target_kind == "dict_attr":
        app: Any = SimpleNamespace()
    elif target_kind == "slotted_dict_state":
        app = _SlottedDictStateApp()
    else:
        app = _SlottedAttrStateApp()

    set_attached_fastpath(app, sentinel)
    assert get_attached_fastpath(app) is sentinel
    if target_kind == "dict_attr":
        assert getattr(app, FASTPATH_ATTR) is sentinel
    elif target_kind == "slotted_dict_state":
        assert app.state[FASTPATH_ATTR] is sentinel
    else:
        assert getattr(app.state, FASTPATH_ATTR) is sentinel


def test_attached_fastpath_rejects_stateless_slots_and_legacy_aliases() -> None:
    """Slotted stateless apps raise TypeError and legacy alias attributes are ignored."""
    stateless = _SlottedStatelessApp()
    sentinel = SimpleNamespace(dispatch=lambda *_args, **_kwargs: None)
    with pytest.raises(TypeError, match="cannot attach"):
        set_attached_fastpath(stateless, sentinel)
    assert get_attached_fastpath(stateless) is None

    legacy_app = SimpleNamespace(
        fastpath=sentinel,
        _vertebra_fastpath=sentinel,
        state={"vertebra_fastpath_bypass": sentinel},
        extensions={"vertebra": SimpleNamespace(fastpath=sentinel)},
    )
    assert get_attached_fastpath(legacy_app) is None
    assert AsgiRunner._resolve_fastpath(legacy_app) is None


def test_compiled_route_base_defaults_and_custom_exception_handlers() -> None:
    """CompiledRouteBase provides shared fields and has_custom_exception_handlers filters builtin prefixes."""
    route = CompiledRouteBase(handler_id=7)
    assert route.handler_id == 7
    assert route.is_async is False
    assert route.status_code == 200
    assert route.param_converters == ()

    builtin_fn = SimpleNamespace(__module__="starlette.exceptions")
    assert has_custom_exception_handlers(None, ("starlette.",)) is False
    assert has_custom_exception_handlers({}, ("starlette.",)) is False
    assert has_custom_exception_handlers({Exception: builtin_fn}, ("starlette.",)) is False
    assert has_custom_exception_handlers({Exception: _custom_exception_handler}, ("starlette.",)) is True


@pytest.mark.parametrize(
    ("method", "path", "request_id", "suspend", "exc_type", "exc_message"),
    [
        ("GET", "/fail", 9101, False, RuntimeError, "asgi boom"),
        ("POST", "/slow", 9102, True, ValueError, "async boom"),
    ],
    ids=["inline", "suspended"],
)
async def test_drive_asgi_batch_exception_logs_exc_info_and_request_context(
    caplog: pytest.LogCaptureFixture,
    method: str,
    path: str,
    request_id: int,
    suspend: bool,
    exc_type: type[Exception],
    exc_message: str,
) -> None:
    """Verify unhandled ASGI exceptions log a full exc_info tuple with method, path, and request_id."""
    init_transport()
    loop = asyncio.get_running_loop()

    async def failing_asgi_handler(scope: Any, receive: Any, send: Any) -> None:
        if suspend:
            await asyncio.sleep(0)
        raise exc_type(exc_message)

    before = asyncio.all_tasks()
    with caplog.at_level(logging.ERROR, logger="vertebra.server"):
        inline = drive_asgi_batch(
            failing_asgi_handler,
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
    assert record.exc_info[0] is exc_type
    assert isinstance(record.exc_info[1], exc_type)
    assert record.exc_info[2] is not None
    rendered = "".join(traceback.format_exception(*record.exc_info))
    assert "failing_asgi_handler" in rendered
    assert exc_message in rendered
    message = record.getMessage()
    assert f"{method} {path}" in message
    assert f"request_id={request_id}" in message
    assert exc_message in message
    extra = record.__dict__
    assert extra["protocol"] == "ASGI"
    assert extra["method"] == method
    assert extra["path"] == path
    assert extra["request_id"] == request_id


@pytest.mark.parametrize("suspend", [False, True], ids=["inline", "suspended"])
async def test_drive_native_batch_exception_logs_exc_info_and_request_id(
    caplog: pytest.LogCaptureFixture, suspend: bool
) -> None:
    """Verify unhandled native coroutine exceptions log a full exc_info tuple with request_id."""
    init_transport()
    loop = asyncio.get_running_loop()

    async def failing_native_handler() -> int:
        if suspend:
            await asyncio.sleep(0)
        return 1 // int("0")

    before = asyncio.all_tasks()
    with caplog.at_level(logging.ERROR, logger="vertebra.server"):
        inline = drive_native_batch([(99, failing_native_handler(), 200)], loop_obj=loop)
        spawned = asyncio.all_tasks() - before
        await asyncio.gather(*spawned)

    assert inline == (0 if suspend else 1)
    records = [r for r in caplog.records if r.name == "vertebra.server" and r.levelno == logging.ERROR]
    assert len(records) == 1
    record = records[0]
    assert isinstance(record.exc_info, tuple)
    assert record.exc_info[0] is ZeroDivisionError
    assert record.exc_info[2] is not None
    assert "failing_native_handler" in "".join(traceback.format_exception(*record.exc_info))
    assert "request_id=99" in record.getMessage()
    extra = record.__dict__
    assert extra["protocol"] == "Native"
    assert extra["request_id"] == 99
    assert "method" not in extra
    assert "path" not in extra


@pytest.mark.parametrize(
    ("suspend_handler", "suspend_stream", "expected_protocol"),
    [
        (False, False, "ResponseStream"),
        (False, True, "ResponseStream"),
        (True, False, "Native"),
        (True, True, "Native"),
    ],
    ids=[
        "inline_handler_inline_stream",
        "inline_handler_suspended_stream",
        "suspended_handler_inline_stream",
        "suspended_handler_suspended_stream",
    ],
)
async def test_drive_native_batch_4tuple_stream_exception_logs_request_context(
    caplog: pytest.LogCaptureFixture,
    suspend_handler: bool,
    suspend_stream: bool,
    expected_protocol: str,
) -> None:
    """Verify 4-tuple ResponseStream and StreamDone failures log exc_info, request_id, method, and path."""
    init_transport()
    loop = asyncio.get_running_loop()
    request_id = 9200 + (10 if suspend_handler else 0) + (1 if suspend_stream else 0)
    req = Request.from_parts("POST", "/events/stream", request_id=request_id)

    class _FailingAiter:
        def __aiter__(self) -> AsyncIterator[bytes]:
            msg = "stream failed"
            raise RuntimeError(msg)

    async def stream_handler() -> Any:
        if suspend_handler:
            await asyncio.sleep(0)
        if suspend_stream:
            return StreamingStorageResponse(key="missing.bin", store=AsyncObjectStore("memory://"))
        return _FailingAiter()

    before = asyncio.all_tasks()
    with caplog.at_level(logging.ERROR, logger="vertebra.server"):
        drive_native_batch([(req.request_id, stream_handler(), 200, req)], loop_obj=loop)
        spawned = asyncio.all_tasks() - before
        await asyncio.gather(*spawned)

    records = [r for r in caplog.records if r.name == "vertebra.server" and r.levelno == logging.ERROR]
    assert len(records) == 1
    record = records[0]
    assert isinstance(record.exc_info, tuple)
    expected_exc: type[Exception] = FileNotFoundError if suspend_stream else RuntimeError
    assert record.exc_info[0] is not None and issubclass(record.exc_info[0], expected_exc)
    rendered = "".join(traceback.format_exception(*record.exc_info))
    assert ("to_async_fastpath_tuple" if suspend_stream else "__aiter__") in rendered
    message = record.getMessage()
    assert "POST /events/stream" in message
    assert f"request_id={request_id}" in message
    extra = record.__dict__
    assert extra["protocol"] == expected_protocol
    assert extra["method"] == "POST"
    assert extra["path"] == "/events/stream"
    assert extra["request_id"] == request_id


@pytest.mark.parametrize("suspend", [False, True], ids=["inline", "suspended"])
@pytest.mark.parametrize(
    ("case_id", "path", "expected_status", "expected_detail", "expect_error_log"),
    [
        ("not_found", "/items/404", 404, "item missing", False),
        ("param_validation", "/items", 400, "Validation failed for GET /items", False),
        ("permission_denied", "/secret", 403, "denied", False),
        ("runtime_error", "/boom", 500, "Internal Server Error", True),
        ("unserializable", "/bad-json", 500, "Internal Server Error", True),
    ],
)
async def test_drive_native_batch_4tuple_delegates_default_errors_lazily(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    suspend: bool,
    case_id: str,
    path: str,
    expected_status: int,
    expected_detail: str,
    expect_error_log: bool,
) -> None:
    """Verify 4-tuple drive_native_batch delegates default policy errors lazily for inline and suspended coroutines."""
    init_transport()
    loop = asyncio.get_running_loop()
    captured: list[Response] = []
    real_handle = handle_exception_sync

    def spy_handle_exception_sync(*args: Any, **kwargs: Any) -> Any:
        resp = real_handle(*args, **kwargs)
        if isinstance(resp, Response):
            captured.append(resp)
        return resp

    monkeypatch.setattr(_responses_mod, "handle_exception_sync", spy_handle_exception_sync)

    request_id = 9400 + (100 if suspend else 0) + expected_status
    req = Request.from_parts("GET", path, request_id=request_id)

    async def raw_handler() -> Any:
        if suspend:
            await asyncio.sleep(0)
        if case_id == "not_found":
            raise NotFoundException(detail="item missing")
        if case_id == "param_validation":
            raise ParamValidationError("bad")
        if case_id == "permission_denied":
            raise PermissionDeniedError("denied")
        if case_id == "runtime_error":
            msg = "boom"
            raise RuntimeError(msg)
        return object()

    before = asyncio.all_tasks()
    with caplog.at_level(logging.ERROR, logger="vertebra.server"):
        inline = drive_native_batch([(req.request_id, raw_handler(), 200, req)], loop_obj=loop)
        spawned = asyncio.all_tasks() - before
        await asyncio.gather(*spawned)

    assert inline == (0 if suspend else 1)
    assert len(captured) == 1
    resp = captured[0]
    assert resp.status == expected_status
    assert resp.request_id == request_id
    headers_map = {k.lower(): v for k, v in resp.headers}
    assert headers_map[b"content-type"] == b"application/json"
    body = msgspec.json.decode(resp.body)
    assert body["status_code"] == expected_status
    assert body["detail"] == expected_detail

    all_error_records = [r for r in caplog.records if r.levelno >= logging.ERROR]
    if expect_error_log:
        assert len(all_error_records) == 1
        record = all_error_records[0]
        assert record.name == "vertebra.server.exceptions"
        message = record.getMessage()
        assert "GET" in message
        assert path in message
        assert f"request_id={request_id}" in message
        assert record.exc_info is not None
    else:
        assert all_error_records == []


async def test_drive_native_batch_4tuple_drops_request_before_await() -> None:
    """Verify 4-tuple drive_native_batch releases Request before awaiting a suspended coroutine."""
    init_transport()
    loop = asyncio.get_running_loop()
    gate = asyncio.Event()

    async def suspended_handler() -> dict[str, bool]:
        await asyncio.wait_for(gate.wait(), timeout=2.0)
        return {"ok": True}

    def start_request() -> tuple[weakref.ref[Request], set[asyncio.Task[Any]]]:
        req = Request.from_parts("GET", "/suspended", request_id=9501)
        req_ref = weakref.ref(req)
        before = asyncio.all_tasks()
        inline = drive_native_batch([(req.request_id, suspended_handler(), 200, req)], loop_obj=loop)
        assert inline == 0
        spawned = asyncio.all_tasks() - before
        return req_ref, spawned

    req_ref, spawned = start_request()
    gc.collect()
    assert req_ref() is None
    gate.set()
    await asyncio.gather(*spawned)


async def test_drive_native_batch_reuses_cached_running_loop_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify repeated drive_native_batch calls reuse the cached asyncio._get_running_loop callable."""
    init_transport()
    loop = asyncio.get_running_loop()

    async def ok_coro() -> bytes:
        return b"ok"

    assert drive_native_batch([(9601, ok_coro(), 200)], loop_obj=loop) == 1

    def fail_lookup() -> Any:
        msg = "asyncio._get_running_loop must not be re-fetched after PyOnceLock initialization"
        raise AssertionError(msg)

    monkeypatch.setattr(asyncio, "_get_running_loop", fail_lookup)
    for idx in range(3):
        assert drive_native_batch([(9602 + idx, ok_coro(), 200)], loop_obj=loop) == 1


@pytest.mark.parametrize(
    ("err_method", "err_path", "expected_detail"),
    [
        ("-", "-", "Validation failed"),
        ("POST", "/widgets", "Validation failed for POST /widgets"),
    ],
    ids=["placeholder_stub", "explicit_method_path"],
)
async def test_await_async_item_lazy_error_stub_and_placeholder_validation_detail(
    err_method: str,
    err_path: str,
    expected_detail: str,
) -> None:
    """Verify _await_async_item accepts err_target=None and ignores placeholder dashes in validation details."""
    submitted: list[Response] = []

    async def failing_coro() -> Any:
        raise ParamValidationError("bad")

    await await_async_item(
        failing_coro(),
        9701,
        None,
        submitted.append,
        None,
        err_method=err_method,
        err_path=err_path,
    )
    assert len(submitted) == 1
    assert submitted[0].status == 400
    assert msgspec.json.decode(submitted[0].body)["detail"] == expected_detail

    hook_targets: list[tuple[str, str, int]] = []

    def before_send_hook(response: Response, request: Any) -> Response:
        hook_targets.append((request.method, request.path, request.request_id))
        return response

    bg_submitted: list[Response] = []

    async def bg_coro() -> BackgroundResponse:
        return BackgroundResponse(content={"ok": True}, background=())

    await await_async_item(
        bg_coro(),
        9702,
        None,
        bg_submitted.append,
        None,
        exception_context=ExceptionDispatchContext(before_send=(before_send_hook,)),
        err_method=err_method,
        err_path=err_path,
    )
    assert len(bg_submitted) == 1
    assert hook_targets == [(err_method, err_path, 9702)]


def test_send_processes_messages_synchronously() -> None:
    send = AsgiSend()
    start = {"type": "http.response.start", "status": 201}
    result = send(start)
    assert type(result) is EmptyAwaitable
    assert send.started
    with pytest.raises(AsgiProtocolError, match="Duplicate"):
        send(start)
    assert send({"type": "http.response.body", "body": b"ok"}) is result


async def test_ready_messages_need_no_future() -> None:
    channel = AsgiStreamChannel()
    assert channel.maxsize == 256
    event = {"type": "http.request"}
    for push, pop in ((channel.push_inbound, channel.receive), (channel.send, channel.pop_outbound)):
        sent = push(event)
        assert isinstance(sent, EmptyAwaitable)
        await sent
        result = pop()
        assert isinstance(result, ReadyAwaitable)
        assert await result is event


async def test_hysteresis_and_cancelled_writer() -> None:
    channel = AsgiStreamChannel(3, high_watermark=2, low_watermark=1)
    for index in range(3):
        await channel.send({"index": index})
    assert (channel.outbound_size, channel.is_send_paused) == (3, True)
    resumed = asyncio.ensure_future(channel.wait_until_send_resumed())
    cancelled = asyncio.ensure_future(channel.send({"index": -1}))
    writer = asyncio.ensure_future(channel.send({"index": 3}))
    assert cancelled.cancel()
    assert not writer.done()
    for index in range(2):
        assert await channel.pop_outbound() == {"index": index}
    assert writer.done()
    assert channel.outbound_size == 2
    assert not resumed.done()
    assert await channel.pop_outbound() == {"index": 2}
    await resumed
    assert not channel.is_send_paused
    assert await channel.pop_outbound() == {"index": 3}


async def test_disconnect_and_inbound_backpressure() -> None:
    channel = AsgiStreamChannel(0)
    assert channel.maxsize == 1
    channel.push_inbound_nowait({"index": 0})
    with pytest.raises(asyncio.QueueFull):
        channel.push_inbound_nowait({"index": 1})
    writer = asyncio.ensure_future(channel.push_inbound({"index": 2}))
    channel.close_inbound()
    with pytest.raises(ConnectionResetError):
        await writer
    assert channel.closed
    assert await channel.receive() == {"index": 0}
    assert await channel.receive() == {"type": "http.disconnect"}


async def test_disconnect_wakes_all_live_readers() -> None:
    channel = AsgiStreamChannel()
    cancelled, first, second = (asyncio.ensure_future(channel.receive()) for _ in range(3))
    assert cancelled.cancel()
    channel.close_inbound()
    assert await first == await second == {"type": "http.disconnect"}


def test_sse_encoding() -> None:
    assert encode_sse_message({}) == b""
    assert (
        encode_sse_message(
            {"comment": "c\nd", "id": "i\0d\r", "event": "e\nv", "retry": 0, "data": "a\r\nb\rc\u2028d\n"}
        )
        == b": c\r\n: d\r\nid: id\r\nevent: ev\r\nretry: 0\r\ndata: a\r\ndata: b\r\ndata: c\xe2\x80\xa8d\r\ndata: \r\n\r\n"
    )
    assert encode_sse_message({"event": "ping", "id": "1"}) == b"id: 1\r\nevent: ping\r\n\r\n"
    assert encode_sse_message({"data": None, "event": "ping", "id": "1"}) == b"id: 1\r\nevent: ping\r\n\r\n"


@pytest.mark.parametrize("inbound", [True, False])
async def test_cancel_after_reader_wakeup_preserves_event(inbound: bool) -> None:
    """The next reader gets the item when cancellation wins the scheduling race."""
    channel = AsgiStreamChannel(maxsize=1)
    pop = channel.receive if inbound else channel.pop_outbound
    push = channel.push_inbound if inbound else channel.send
    first = asyncio.ensure_future(pop())
    second = asyncio.ensure_future(pop())
    await asyncio.sleep(0)
    message = {"type": "http.request", "body": b"payload"}
    await push(message)
    assert first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert await asyncio.wait_for(second, 2) is message
    assert channel.inbound_size == channel.outbound_size == 0


async def test_dropped_reader_releases_waiter_without_a_producer() -> None:
    """An idle channel must release abandoned waiter futures even when no further data arrives."""
    channel = AsgiStreamChannel()
    reader = channel.receive().__await__()
    signal = next(reader)
    ref = weakref.ref(signal)
    signal.cancel()
    del signal, reader
    gc.collect()
    assert ref() is None
    await channel.push_inbound({"body": b"later"})
    assert await channel.receive() == {"body": b"later"}


async def test_channel_releases_cycles_through_pending_payloads() -> None:
    """A queued event can hold Python objects that refer back to the channel."""

    class Token:
        pass

    channel = AsgiStreamChannel()
    token = Token()
    ref = weakref.ref(token)
    await channel.send({"token": token, "channel": channel})
    del token, channel
    gc.collect()
    assert ref() is None


async def test_wsgi_unary() -> None:
    capture = WsgiMountCapture()

    def app(environ: Any, start_response: Any) -> list[bytes]:
        start_response("201 Created", [("X-Custom", "abc")])
        return [b"a", b"b"]

    await asyncio.to_thread(capture.run, app, {})
    assert await capture.next_event() == ("unary", b"ab")
    assert capture.status == 201
    assert capture.headers == [(b"x-custom", b"abc")]


async def test_wsgi_file(tmp_path: Path) -> None:
    capture = WsgiMountCapture()
    path = tmp_path / "payload"
    path.write_bytes(b"123")
    with path.open("rb") as handle:

        def app(environ: Any, start_response: Any) -> Any:
            start_response("200 OK", [])
            return WsgiFileWrapper(handle)

        await asyncio.to_thread(capture.run, app, {})
        assert await capture.next_event() == ("file", str(path))
        assert handle.closed


async def test_wsgi_cancel_releases_full_queue() -> None:
    capture = WsgiMountCapture(capacity=1)
    full = threading.Event()
    closed = threading.Event()

    def app(environ: Any, start_response: Any) -> Iterator[bytes]:
        write = start_response("200 OK", [])
        try:
            write(b"first")
            yield b"second"
            full.set()
            yield b"blocked"
            pytest.fail("Producer advanced past cancellation")
        finally:
            closed.set()

    task = asyncio.create_task(asyncio.to_thread(capture.run, app, {}))
    try:
        assert await asyncio.wait_for(capture.next_event(), 5) == ("chunk", b"first")
        assert await asyncio.to_thread(full.wait, 5)
        assert not task.done()
    finally:
        capture.cancel()
        await asyncio.wait_for(task, 5)
    assert closed.is_set()


async def test_wsgi_base_exception() -> None:
    capture = WsgiMountCapture()

    def app(environ: Any, start_response: Any) -> list[bytes]:
        raise SystemExit

    await asyncio.to_thread(capture.run, app, {})
    kind, error = await capture.next_event()
    assert kind == "error"
    assert isinstance(error, WsgiError)
    assert isinstance(error.__cause__, SystemExit)


async def test_rsgi_unary_and_file_range(tmp_path: Path) -> None:
    path = tmp_path / "file"
    path.write_bytes(b"abc")
    proto = RsgiMountProtocol(b"input")
    assert await proto.read() == b"input"
    with pytest.raises(RSGIProtocolError):
        await proto.read()
    proto.write(204, [])
    proto.write_str(200, [], "string")
    proto.write_bytes(200, [], b"bytes")
    proto.signal_exit()
    kind, response = await proto.next_event()
    assert kind == "unary"
    assert response.status == 204
    assert response.body == b""

    range_proto = RsgiMountProtocol(b"input")
    assert [chunk async for chunk in range_proto.reader()] == [b"input"]
    with pytest.raises(ValueError, match="less than"):
        range_proto.write_file_range(206, [], str(path), 1, 1)
    range_proto.write_file_range(206, [], str(path), 1, 3)
    range_proto.signal_exit()
    kind, range_resp = await range_proto.next_event()
    assert kind == "unary"
    assert range_resp.status == 206
    assert range_resp.body == b"bc"


async def test_rsgi_stream_order_and_disconnect() -> None:
    proto = RsgiMountProtocol(b"", capacity=1)
    disconnected = asyncio.ensure_future(proto.watch())
    writer = proto.writer(202, [("x-test", "yes")])
    kind, response = await proto.next_event()
    assert kind == "stream"
    assert response.status == 202
    await writer.write_bytes(b"first")
    second = asyncio.ensure_future(writer.write_str("second"))
    assert not second.done()
    assert await proto.next_event() == ("chunk", b"first")
    await second
    error = RuntimeError("failure")
    proto.signal_exit(error)
    assert await proto.next_event() == ("chunk", b"second")
    assert await proto.next_event() == ("error", error)
    assert not disconnected.done()
    await writer.aclose()
    await disconnected
    with pytest.raises(RSGIProtocolClosed):
        await writer.write_str("late")


async def test_wsgi_empty_yield_can_precede_start_response() -> None:
    """PEP 3333 permits delaying headers until the first nonempty body bytes."""
    capture = WsgiMountCapture()

    def app(environ: Any, start_response: Any) -> Iterator[bytes]:
        yield b""
        start_response("200 OK", [])
        yield b"body"

    await asyncio.to_thread(capture.run, app, {})
    assert await capture.next_event() == ("chunk", b"body")
    assert capture.status == 200
    assert await capture.next_event() == ("end", None)


@pytest.mark.parametrize("streaming", [True, False])
async def test_rsgi_cancelled_head_waiter_does_not_consume_response(streaming: bool) -> None:
    """A cancelled first read leaves the original head ahead of all stream data."""
    protocol = RsgiMountProtocol(b"", capacity=1)
    pending = asyncio.ensure_future(protocol.next_event())
    await asyncio.sleep(0)
    if streaming:
        writer = protocol.writer(200, [])
        await writer.write_bytes(b"chunk")
    else:
        protocol.write_bytes(200, [], b"body")
    protocol.signal_exit()
    assert pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    kind, head = await asyncio.wait_for(protocol.next_event(), 2)
    assert head.status == 200
    if streaming:
        assert kind == "stream"
        assert await protocol.next_event() == ("chunk", b"chunk")
        assert await protocol.next_event() == ("end", None)
    else:
        assert kind == "unary"
        assert head.body == b"body"


@pytest.mark.parametrize("streaming", [True, False])
async def test_rsgi_exit_error_releases_traceback(streaming: bool) -> None:
    """The queue exposes its terminal exception to cyclic garbage collection."""

    class Token:
        pass

    def raise_error() -> None:
        raise RuntimeError("failed")

    async def fail() -> weakref.ReferenceType[Token]:
        marker = Token()
        protocol = RsgiMountProtocol(b"")
        if streaming:
            writer = protocol.writer(200, [])
            assert writer is not None
            await protocol.next_event()
        try:
            raise_error()
        except RuntimeError as exc:
            protocol.signal_exit(exc)
        kind, error = await protocol.next_event()
        assert kind == "error"
        assert isinstance(error, RuntimeError)
        protocol.close()
        return weakref.ref(marker)

    token = await fail()
    gc.collect()
    assert token() is None


async def test_wsgi_cancelled_waiter_allows_retry_before_producer_starts() -> None:
    """Cancelling a pending read frees the single consumer slot without dropping the next event."""
    capture = WsgiMountCapture()
    reader = asyncio.ensure_future(capture.next_event())
    with pytest.raises(RuntimeError, match="already has a reader"):
        capture.next_event()
    assert reader.cancel()
    with pytest.raises(asyncio.CancelledError):
        await reader
    retry = capture.next_event()

    def app(environ: Any, start_response: Any) -> list[bytes]:
        start_response("200 OK", [])
        return [b"ok"]

    await asyncio.to_thread(capture.run, app, {})
    assert await asyncio.wait_for(retry, 2) == ("unary", b"ok")


async def test_asgi_protocol_reentrant_header_iterator_does_not_deadlock() -> None:
    """Verify reading protocol state inside a header generator does not deadlock send()."""
    proto = AsgiProtocol(b"", request_id=7)
    observed: list[bool] = []

    def headers() -> Any:
        observed.append(proto.started)
        yield (b"content-type", b"text/plain")

    await proto.send({"type": "http.response.start", "status": 200, "headers": headers()})
    await proto.send({"type": "http.response.body", "body": b"ok", "more_body": False})
    assert observed == [False]
    assert proto.started is True
    assert proto.complete is True
