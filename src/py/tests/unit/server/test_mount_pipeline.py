"""Unit tests for root middleware wrapped around protocol mounts."""

import asyncio
import inspect
import io
import sys
import threading
from collections.abc import AsyncGenerator, Callable, Iterable, Iterator, MutableMapping
from pathlib import Path
from typing import Any, Literal, cast

import pytest
from starlette.applications import Starlette
from starlette.responses import FileResponse
from starlette.routing import Route

from vertebra import get
from vertebra._vertebra import (
    STREAM_FLAG_ERROR,
    STREAM_FLAG_FINAL,
    STREAM_FLAG_HEADERS_SENT,
    STREAM_FLAG_STREAMING,
    STREAM_FLAG_TRAILERS,
    Request,
    Response,
    TopicSubscription,
)
from vertebra.framework.app import Vertebra
from vertebra.framework.middleware import NextHandler
from vertebra.framework.telemetry import TelemetryConfig, TelemetryPlugin
from vertebra.server import responses
from vertebra.server.dispatch.batch import _compile_worker_middleware_pipeline, _run_worker_middleware_request
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext
from vertebra.server.dispatch.handlers import compile_handler_table
from vertebra.server.loops import EventLoopPool
from vertebra.server.mounts import middleware as _mount_pipeline
from vertebra.server.mounts.middleware import MiddlewareMountRunner, _StreamHolder
from vertebra.server.mounts.runners import MountedAppRunner
from vertebra.server.mounts.spec import _AsgiMountRunner
from vertebra.server.protocols.asgi.queues import DEFAULT_STREAM_HIGH_WATERMARK
from vertebra.server.protocols.asgi.runner import AsgiRunner
from vertebra.server.protocols.rsgi import RsgiAdapter
from vertebra.server.protocols.wsgi.adapter import WsgiAdapter
from vertebra.server.responses import streaming as streaming_mod

type AsgiApp = Callable[..., Any]
type RsgiApp = Callable[[Any, Any], Any]
type Frame = tuple[int, int, list[tuple[bytes, bytes]] | None, bytes]

_RSGI_TEXT = [("content-type", "text/plain")]


@pytest.fixture
def pool() -> Iterator[EventLoopPool]:
    """Yield a one-loop pool and stop it after the test."""
    loop_pool = EventLoopPool(size=1)
    yield loop_pool
    loop_pool.stop()


class _Client:
    """Stream frames and unary responses a wrapped mount submits for one request."""

    def __init__(self, *, reset_at_frame: int | None = None) -> None:
        self.frames: list[Frame] = []
        self.responses: list[Response] = []
        self.done = asyncio.Event()
        self._reset_at_frame = reset_at_frame

    def stream(
        self,
        request_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]] | None,
        chunk: bytes,
    ) -> None:
        if self._reset_at_frame is not None and len(self.frames) == self._reset_at_frame:
            self.done.set()
            msg = "peer closed"
            raise ConnectionResetError(msg)
        self.frames.append((status, flags, headers, bytes(chunk)))
        if flags & (STREAM_FLAG_FINAL | STREAM_FLAG_ERROR):
            self.done.set()

    def submit(self, response: Response) -> None:
        self.responses.append(response)
        self.done.set()

    @property
    def body(self) -> bytes:
        return b"".join(frame[3] for frame in self.frames)


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> _Client:
    """Capture what a spawned wrapped mount sends to the client."""
    recorder = _Client()
    monkeypatch.setattr(responses.streaming, "submit_stream_frame", recorder.stream)
    monkeypatch.setattr(_mount_pipeline, "submit_response", recorder.submit)
    return recorder


async def _spawn(wrapped: MiddlewareMountRunner, client: _Client, request_id: int = 1) -> None:
    """Serve one request on the running loop and wait until the client has its answer."""
    wrapped.spawn_batch(
        [Request.from_parts("GET", "/api/stream", request_id=request_id)], loop=asyncio.get_running_loop()
    )
    await asyncio.wait_for(client.done.wait(), timeout=5)


async def _wait_until(predicate: Callable[[], bool]) -> None:
    """Poll ``predicate`` on the loop until it holds, failing after five seconds."""
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(0.005)


def _header(response: Response, name: str) -> str | None:
    """Return the first value of header ``name`` on a native response."""
    wanted = name.lower().encode("latin-1")
    for key, value in response.headers:
        if key.lower() == wanted:
            return value.decode("latin-1")
    return None


async def add_root_header(request: Request, call_next: NextHandler) -> Response:
    """Root middleware that tags every response with ``x-root``."""
    response = await call_next(request)
    response.append_header("x-root", "1")
    return response


def _inner(kind: str, app: AsgiApp, pool: EventLoopPool) -> Any:
    """Build the ASGI mount runner the worker would hold for ``app`` at ``/api``."""
    if kind == "sharded":
        return _AsgiMountRunner(app, pool, mount_prefix="/api")
    return AsgiRunner(app, loop=pool.primary_loop, mount_prefix="/api")


def _wrap(
    inner: Any,
    pool: EventLoopPool,
    *middlewares: Callable[[Request, NextHandler], Any],
    protocol: Literal["asgi", "wsgi", "rsgi"] = "asgi",
) -> MiddlewareMountRunner:
    """Wrap ``inner`` in root ``middlewares`` with the default exception context."""
    return MiddlewareMountRunner(
        inner,
        protocol,
        middlewares=middlewares,
        context=ExceptionDispatchContext(),
        scheduler=pool,
    )


def _unary_app(status: int, body: bytes, calls: list[dict[str, Any]] | None = None) -> AsgiApp:
    """Return an ASGI app that answers ``status`` and ``body`` and records each scope."""

    async def app(scope: Any, receive: Any, send: Any) -> None:
        if calls is not None:
            calls.append({"root_path": scope["root_path"], "path": scope["path"]})
        await send({"type": "http.response.start", "status": status, "headers": [(b"content-type", b"text/plain")]})
        await send({"type": "http.response.body", "body": body})

    return app


@pytest.mark.parametrize("kind", ["runner", "sharded"])
async def test_root_middleware_adds_header_to_unary_asgi_response(kind: str, pool: EventLoopPool) -> None:
    """Root middleware adds a header to a unary ASGI response for either mount runner."""
    wrapped = _wrap(_inner(kind, _unary_app(200, b"hello"), pool), pool, add_root_header)

    response = await wrapped.run_single(Request.from_parts("GET", "/api/hello", request_id=7))

    assert response.status == 200
    assert bytes(response.body) == b"hello"
    assert _header(response, "x-root") == "1"
    assert _header(response, "content-type") == "text/plain"
    assert response.request_id == 7


async def test_root_middleware_reads_app_status(pool: EventLoopPool) -> None:
    """Root middleware sees the status the ASGI app sent."""
    seen: list[int] = []

    async def record_status(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        seen.append(response.status)
        return response

    wrapped = _wrap(_inner("runner", _unary_app(201, b"made"), pool), pool, record_status)

    response = await wrapped.run_single(Request.from_parts("POST", "/api/items", request_id=1))

    assert seen == [201]
    assert response.status == 201


@pytest.mark.parametrize("protocol", ["asgi", "rsgi"])
async def test_wrapped_scope_matches_unwrapped_scope(protocol: Literal["asgi", "rsgi"], pool: EventLoopPool) -> None:
    """The app sees the same ``root_path`` and ``path`` with and without root middleware."""
    if protocol == "asgi":
        calls: list[dict[str, Any]] = []
        inner = _inner("runner", _unary_app(200, b"ok", calls), pool)
        wrapped = _wrap(inner, pool, add_root_header)
        await inner.run_single(Request.from_parts("GET", "/api/users/5?x=1", request_id=1))
        await wrapped.run_single(Request.from_parts("GET", "/api/users/5?x=1", request_id=2))
        assert calls[0]["root_path"] == "/api"
        assert calls[1] == calls[0]
        return

    rsgi_calls: list[tuple[str, str, str]] = []

    async def rsgi_app(scope: Any, proto: Any) -> None:
        rsgi_calls.append((scope.root_path, scope.path, scope.query_string))
        proto.response_empty(200, [])

    await RsgiAdapter(rsgi_app, mount_prefix="/api").run_single(
        Request.from_parts("GET", "/api/users/5?x=1", request_id=1)
    )
    await _wrap_rsgi(rsgi_app, pool, add_root_header).run_single(
        Request.from_parts("GET", "/api/users/5?x=1", request_id=2)
    )
    assert rsgi_calls[0][0] == "/api"
    assert rsgi_calls[1] == rsgi_calls[0]


async def test_short_circuit_middleware_keeps_app_from_running(pool: EventLoopPool) -> None:
    """Root middleware that answers itself never starts the ASGI app."""
    calls: list[dict[str, Any]] = []

    async def deny(request: Request, call_next: NextHandler) -> Response:
        return Response(403, b"denied", [("content-type", "text/plain")], request.request_id)

    wrapped = _wrap(_inner("runner", _unary_app(200, b"ok", calls), pool), pool, deny)

    response = await wrapped.run_single(Request.from_parts("GET", "/api/x", request_id=3))

    assert response.status == 403
    assert bytes(response.body) == b"denied"
    assert calls == []


async def _raise_before_start(scope: Any, receive: Any, send: Any) -> None:
    msg = "app failure"
    raise ValueError(msg)


async def _return_without_start(scope: Any, receive: Any, send: Any) -> None:
    return None


async def _pathsend_missing(scope: Any, receive: Any, send: Any) -> None:
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.pathsend", "path": "/nonexistent/vertebra-missing-file"})


async def _rsgi_raise(scope: Any, protocol: Any) -> None:
    msg = "app failure"
    raise RuntimeError(msg)


async def _rsgi_empty_range(scope: Any, protocol: Any) -> None:
    protocol.response_file_range(206, [], __file__, 5, 5)


async def _rsgi_missing_file(scope: Any, protocol: Any) -> None:
    protocol.response_file(200, [], "/nonexistent/vertebra-missing-file")


async def _rsgi_no_response(scope: Any, protocol: Any) -> None:
    await protocol()


def _rsgi_status(code: int) -> RsgiApp:
    async def app(scope: Any, protocol: Any) -> None:
        protocol.response_bytes(code, [], b"x")

    return app


async def _rsgi_stream_then_raise(scope: Any, protocol: Any) -> None:
    protocol.response_stream(200, [])
    msg = "failure before stream bytes"
    raise RuntimeError(msg)


def _rsgi_stream_status(code: int) -> RsgiApp:
    async def app(scope: Any, protocol: Any) -> None:
        transport = protocol.response_stream(code, [])
        await transport.send_bytes(b"x")
        await protocol.client_disconnect()

    return app


@pytest.mark.parametrize(
    ("protocol", "app"),
    [
        pytest.param("asgi", _raise_before_start, id="asgi-raises"),
        pytest.param("asgi", _return_without_start, id="asgi-no-start"),
        pytest.param("asgi", _pathsend_missing, id="asgi-missing-file"),
        pytest.param("rsgi", _rsgi_raise, id="rsgi-raises"),
        pytest.param("rsgi", _rsgi_empty_range, id="rsgi-empty-range"),
        pytest.param("rsgi", _rsgi_missing_file, id="rsgi-missing-file"),
        pytest.param("rsgi", _rsgi_no_response, id="rsgi-no-response"),
        pytest.param("rsgi", _rsgi_status(99), id="rsgi-status-99"),
        pytest.param("rsgi", _rsgi_status(600), id="rsgi-status-600"),
        pytest.param("rsgi", _rsgi_stream_then_raise, id="rsgi-stream-raises-before-bytes"),
        pytest.param("rsgi", _rsgi_stream_status(99), id="rsgi-stream-status-99"),
        pytest.param("rsgi", _rsgi_stream_status(600), id="rsgi-stream-status-600"),
    ],
)
async def test_app_failure_answers_500(protocol: Literal["asgi", "rsgi"], app: Any, pool: EventLoopPool) -> None:
    """An app that raises, never starts, sends a missing file, or uses an invalid status answers ``500``."""
    wrapped = (
        _wrap(_inner("runner", app, pool), pool, add_root_header)
        if protocol == "asgi"
        else _wrap_rsgi(app, pool, add_root_header)
    )

    response = await wrapped.run_single(Request.from_parts("GET", "/api/boom", request_id=4))

    assert response.status == 500
    assert response.request_id == 4


async def test_starlette_file_response_uses_pathsend_under_root_middleware(
    pool: EventLoopPool,
    tmp_path: Path,
) -> None:
    """A Starlette ``FileResponse`` returns its file bytes and content type through ``pathsend``."""
    asset = tmp_path / "asset.css"
    asset.write_bytes(b"body { color: red; }")

    async def serve_file(request: Any) -> FileResponse:
        return FileResponse(asset)

    starlette_app = Starlette(routes=[Route("/asset", serve_file)])
    sent_types: list[str] = []

    async def recording_app(scope: Any, receive: Any, send: Any) -> None:
        async def record(message: MutableMapping[str, Any]) -> None:
            sent_types.append(message["type"])
            await send(message)

        await starlette_app(scope, receive, record)

    wrapped = _wrap(_inner("runner", recording_app, pool), pool, add_root_header)

    response = await wrapped.run_single(Request.from_parts("GET", "/api/asset", request_id=5))

    assert response.status == 200
    assert bytes(response.body) == b"body { color: red; }"
    assert (_header(response, "content-type") or "").startswith("text/css")
    assert _header(response, "x-root") == "1"
    assert sent_types == ["http.response.start", "http.response.pathsend"]


@pytest.mark.parametrize("buffer", [b"zero-copy", bytearray(b"zero-copy"), memoryview(b"zero-copy")])
async def test_zerocopysend_body_returns_buffer_bytes(buffer: Any, pool: EventLoopPool) -> None:
    """An app sending ``zerocopysend`` returns the buffer bytes with the root header."""

    async def app(scope: Any, receive: Any, send: Any) -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.zerocopysend", "buffer": buffer})

    wrapped = _wrap(_inner("runner", app, pool), pool, add_root_header)

    response = await wrapped.run_single(Request.from_parts("GET", "/api/zc", request_id=6))

    assert bytes(response.body) == b"zero-copy"
    assert _header(response, "x-root") == "1"


class _CountingStream:
    """Async byte iterator that counts how often it is closed."""

    def __init__(self) -> None:
        self.closed = 0

    def __aiter__(self) -> "_CountingStream":
        return self

    async def __anext__(self) -> bytes:
        raise StopAsyncIteration

    async def aclose(self) -> None:
        self.closed += 1


async def test_holder_closes_unconsumed_stream_once() -> None:
    """A registered stream nobody iterated is closed once, however often the holder runs."""
    stream = _CountingStream()
    holder = _StreamHolder()
    holder.register(stream)

    await holder.aclose_if_unconsumed()
    await holder.aclose_if_unconsumed()

    assert stream.closed == 1


async def test_holder_closes_unstarted_async_generator() -> None:
    """A registered async generator that never started ends closed."""

    async def chunks() -> AsyncGenerator[bytes]:
        yield b"never"

    generator = chunks()
    holder = _StreamHolder()
    holder.register(generator)

    await holder.aclose_if_unconsumed()

    assert inspect.getasyncgenstate(generator) == inspect.AGEN_CLOSED


async def test_holder_leaves_consumed_stream_open() -> None:
    """A registered generator a consumer already iterated is not closed by the holder."""
    finalized: list[str] = []

    async def chunks() -> AsyncGenerator[bytes]:
        try:
            yield b"a"
            yield b"b"
        finally:
            finalized.append("done")

    holder = _StreamHolder()
    iterator = aiter(holder.register(chunks()))
    assert await anext(iterator) == b"a"

    await holder.aclose_if_unconsumed()

    assert finalized == []
    assert await anext(iterator) == b"b"
    with pytest.raises(StopAsyncIteration):
        await anext(iterator)
    assert finalized == ["done"]


def _chunked_app(
    chunks: list[bytes],
    *,
    trailers: list[tuple[bytes, bytes]] | None = None,
    status: int = 200,
) -> AsgiApp:
    """Return an ASGI app that starts ``status``, streams ``chunks``, and then sends ``trailers`` when given."""

    async def app(scope: Any, receive: Any, send: Any) -> None:
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [(b"content-type", b"text/plain")],
                "trailers": trailers is not None,
            }
        )
        for index, chunk in enumerate(chunks):
            await send({"type": "http.response.body", "body": chunk, "more_body": index < len(chunks) - 1})
        if trailers is not None:
            await send({"type": "http.response.trailers", "headers": trailers, "more_trailers": False})

    return app


async def _rsgi_stream_live(scope: Any, protocol: Any) -> None:
    transport = protocol.response_stream(200, _RSGI_TEXT)
    await transport.send_bytes(b"a")
    await asyncio.sleep(0)
    await transport.send_str("b")
    await asyncio.sleep(0)
    await transport.send_bytes(b"c")


async def _rsgi_stream_then_return(scope: Any, protocol: Any) -> None:
    transport = protocol.response_stream(200, _RSGI_TEXT)
    for chunk in (b"a", b"b", b"c"):
        await transport.send_bytes(chunk)


@pytest.mark.parametrize(
    ("protocol", "app"),
    [
        pytest.param("asgi", _chunked_app([b"a", b"b", b"c"]), id="asgi"),
        pytest.param("rsgi", _rsgi_stream_live, id="rsgi-live"),
        pytest.param("rsgi", _rsgi_stream_then_return, id="rsgi-queued-at-task-end"),
    ],
)
async def test_streamed_chunks_arrive_in_order_with_root_header(
    protocol: Literal["asgi", "rsgi"],
    app: Any,
    pool: EventLoopPool,
    client: _Client,
) -> None:
    """A streamed body reaches the client chunk by chunk with the root header on the first frame."""
    wrapped = (
        _wrap(_inner("runner", app, pool), pool, add_root_header)
        if protocol == "asgi"
        else _wrap_rsgi(app, pool, add_root_header)
    )

    await _spawn(wrapped, client)

    first_status, first_flags, first_headers, _ = client.frames[0]
    assert first_status == 200
    assert first_flags == STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT
    assert (b"x-root", b"1") in (first_headers or [])
    if protocol == "rsgi":
        assert (b"content-type", b"text/plain") in (first_headers or [])
    assert [frame[3] for frame in client.frames[1:] if frame[3]] == [b"a", b"b", b"c"]
    assert client.frames[-1][1] == STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL
    assert client.responses == []


async def _sse_app(scope: Any, receive: Any, send: Any) -> None:
    await send({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"text/event-stream")]})
    await send({"type": "http.response.sse", "event": "tick", "data": "one", "more_body": True})
    await send({"type": "http.response.sse", "data": "two\nlines", "id": "2", "more_body": True})
    await send({"type": "http.response.sse", "comment": "bye", "more_body": False})


async def test_sse_streams_same_bytes_as_unwrapped_path(pool: EventLoopPool, client: _Client) -> None:
    """SSE events stream the same ``event:``/``data:`` bytes the unwrapped runner produces."""
    inner = _inner("runner", _sse_app, pool)
    wrapped = _wrap(inner, pool, add_root_header)

    unwrapped = await inner.run_single(Request.from_parts("GET", "/api/events", request_id=2))
    await _spawn(wrapped, client)

    assert client.body == bytes(unwrapped.body)
    assert b"event: tick\r\ndata: one\r\n\r\n" in client.body
    assert (b"x-root", b"1") in (client.frames[0][2] or [])
    assert client.frames[-1][1] == STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL


async def test_app_send_waits_at_high_watermark_until_drained(pool: EventLoopPool, client: _Client) -> None:
    """The app's ``send`` stays pending at the high watermark until the client drains the stream."""
    total = DEFAULT_STREAM_HIGH_WATERMARK + 100
    attempted: list[int] = []
    sent: list[int] = []
    release = asyncio.Event()

    async def app(scope: Any, receive: Any, send: Any) -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        for index in range(total):
            attempted.append(index)
            await send({"type": "http.response.body", "body": b"%d," % index, "more_body": index < total - 1})
            sent.append(index)

    async def hold(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        await release.wait()
        return response

    wrapped = _wrap(_inner("runner", app, pool), pool, hold)
    wrapped.spawn_batch([Request.from_parts("GET", "/api/stream", request_id=3)], loop=asyncio.get_running_loop())
    await _wait_until(lambda: len(attempted) > len(sent))
    held = len(sent)

    release.set()
    await asyncio.wait_for(client.done.wait(), timeout=5)

    assert held < DEFAULT_STREAM_HIGH_WATERMARK
    assert held > DEFAULT_STREAM_HIGH_WATERMARK - 4
    assert len(sent) == total
    assert client.body == b"".join(b"%d," % index for index in range(total))


async def test_trailers_arrive_on_last_frame(pool: EventLoopPool, client: _Client) -> None:
    """Trailers the app sends after its body ride on the final frame."""
    trailers = [(b"x-checksum", b"abc"), (b"grpc-status", b"0")]
    wrapped = _wrap(_inner("runner", _chunked_app([b"a", b"b"], trailers=trailers), pool), pool, add_root_header)

    await _spawn(wrapped, client)

    assert client.body == b"ab"
    assert client.frames[-1] == (200, STREAM_FLAG_STREAMING | STREAM_FLAG_TRAILERS | STREAM_FLAG_FINAL, trailers, b"")


def _lingering_app(outcome: list[str], finished: asyncio.Event) -> AsgiApp:
    """Return an app that streams one chunk, then waits for the client and records how it ended."""

    async def app(scope: Any, receive: Any, send: Any) -> None:
        await receive()
        try:
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"first", "more_body": True})
            message = await receive()
            outcome.append(message["type"])
        except asyncio.CancelledError:
            outcome.append("cancelled")
            raise
        finally:
            outcome.append("finally")
            finished.set()

    return app


async def test_client_disconnect_stops_app(pool: EventLoopPool, monkeypatch: pytest.MonkeyPatch) -> None:
    """A client gone mid-stream ends the app with ``http.disconnect`` or cancellation."""
    recorder = _Client(reset_at_frame=1)
    monkeypatch.setattr(responses.streaming, "submit_stream_frame", recorder.stream)
    outcome: list[str] = []
    finished = asyncio.Event()
    wrapped = _wrap(_inner("runner", _lingering_app(outcome, finished), pool), pool, add_root_header)

    await _spawn(wrapped, recorder)
    await asyncio.wait_for(finished.wait(), timeout=5)

    assert outcome[0] in {"http.disconnect", "cancelled"}
    assert outcome.count("finally") == 1


@pytest.mark.parametrize("protocol", ["asgi", "rsgi"])
async def test_app_error_mid_stream_ends_with_error_flag(
    protocol: Literal["asgi", "rsgi"],
    pool: EventLoopPool,
    client: _Client,
) -> None:
    """An app that raises after streaming a chunk ends the stream with the error flag."""
    if protocol == "asgi":

        async def asgi_app(scope: Any, receive: Any, send: Any) -> None:
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"partial", "more_body": True})
            msg = "mid-stream failure"
            raise ValueError(msg)

        wrapped = _wrap(_inner("runner", asgi_app, pool), pool, add_root_header)
    else:

        async def rsgi_app(scope: Any, proto: Any) -> None:
            transport = proto.response_stream(200, [])
            await transport.send_bytes(b"partial")
            await asyncio.sleep(0)
            msg = "mid-stream failure"
            raise ValueError(msg)

        wrapped = _wrap_rsgi(rsgi_app, pool, add_root_header)

    await _spawn(wrapped, client)

    assert client.body == b"partial"
    assert client.frames[-1][1] == STREAM_FLAG_STREAMING | STREAM_FLAG_ERROR
    assert client.responses == []


async def _replace_response(request: Request, call_next: NextHandler) -> Response:
    await call_next(request)
    return Response(202, b"replaced", [("content-type", "text/plain")], request.request_id)


async def _raise_after_call_next(request: Request, call_next: NextHandler) -> Response:
    await call_next(request)
    msg = "middleware failure"
    raise RuntimeError(msg)


@pytest.mark.parametrize(
    ("middleware", "status", "body"),
    [
        pytest.param(_replace_response, 202, b"replaced", id="replaced"),
        pytest.param(_raise_after_call_next, 500, None, id="raised"),
    ],
)
async def test_dropped_stream_stops_app_once(
    middleware: Callable[[Request, NextHandler], Any],
    status: int,
    body: bytes | None,
    pool: EventLoopPool,
    client: _Client,
) -> None:
    """A stream root middleware drops is closed, so the app ends and its ``finally`` runs once."""
    outcome: list[str] = []
    finished = asyncio.Event()
    wrapped = _wrap(_inner("runner", _lingering_app(outcome, finished), pool), pool, middleware)

    await _spawn(wrapped, client)
    await asyncio.wait_for(finished.wait(), timeout=5)

    assert [response.status for response in client.responses] == [status]
    if body is not None:
        assert bytes(client.responses[0].body) == body
    assert client.frames == []
    assert outcome.count("finally") == 1


@pytest.mark.parametrize("protocol", ["asgi", "rsgi"])
async def test_buffered_stream_over_bound_returns_whole_body(
    protocol: Literal["asgi", "rsgi"],
    pool: EventLoopPool,
) -> None:
    """``run_single`` reads a stream longer than the queue bound into one body."""
    if protocol == "asgi":
        chunks = [b"%d;" % index for index in range(400)]
        wrapped = _wrap(_inner("runner", _chunked_app(chunks), pool), pool, add_root_header)
    else:
        chunks = [b"%d;" % index for index in range(DEFAULT_STREAM_HIGH_WATERMARK * 3)]

        async def rsgi_app(scope: Any, proto: Any) -> None:
            transport = proto.response_stream(200, _RSGI_TEXT)
            for chunk in chunks:
                await transport.send_bytes(chunk)

        wrapped = _wrap_rsgi(rsgi_app, pool, add_root_header)

    response = await wrapped.run_single(Request.from_parts("GET", "/api/stream", request_id=9))

    assert response.status == 200
    assert bytes(response.body) == b"".join(chunks)
    assert _header(response, "x-root") == "1"


@pytest.mark.parametrize("status", [99, 600])
@pytest.mark.parametrize("chunks", [[b"one"], [b"a", b"b"]], ids=["unary", "streamed"])
async def test_out_of_range_asgi_status_answers_500(
    status: int,
    chunks: list[bytes],
    pool: EventLoopPool,
    client: _Client,
) -> None:
    """An ASGI start status outside 100-599 answers ``500`` for a unary or streamed body."""
    wrapped = _wrap(_inner("runner", _chunked_app(chunks, status=status), pool), pool, add_root_header)

    await _spawn(wrapped, client)

    assert [response.status for response in client.responses] == [500]
    assert client.frames == []


def _stalled_app(messages: list[dict[str, Any]], outcome: list[str]) -> AsgiApp:
    """Return an app that sends ``messages``, then never polls ``receive`` and waits forever."""

    async def app(scope: Any, receive: Any, send: Any) -> None:
        try:
            for message in messages:
                await send(message)
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            outcome.append("cancelled")
            raise
        finally:
            outcome.append("finally")

    return app


async def _answer_504_on_timeout(request: Request, call_next: NextHandler) -> Response:
    try:
        async with asyncio.timeout(0.01):
            return await call_next(request)
    except TimeoutError:
        return Response(504, b"timeout", None, request.request_id)


_START = {"type": "http.response.start", "status": 200, "headers": []}


@pytest.mark.parametrize(
    ("messages", "middleware", "status"),
    [
        pytest.param([], _answer_504_on_timeout, 504, id="timeout-before-start"),
        pytest.param([_START], _answer_504_on_timeout, 504, id="timeout-before-body"),
        pytest.param(
            [{**_START, "status": 600}, {"type": "http.response.body", "body": b"x", "more_body": True}],
            add_root_header,
            500,
            id="out-of-range-status",
        ),
        pytest.param([_START, {"type": "http.response.unknown"}], add_root_header, 500, id="unsupported-message"),
    ],
)
async def test_endpoint_failure_before_stream_cancels_app(
    messages: list[dict[str, Any]],
    middleware: Callable[[Request, NextHandler], Any],
    status: int,
    pool: EventLoopPool,
    client: _Client,
) -> None:
    """An endpoint that ends before the stream exists cancels an app that never polls ``receive``."""
    outcome: list[str] = []
    wrapped = _wrap(_inner("runner", _stalled_app(messages, outcome), pool), pool, middleware)

    await _spawn(wrapped, client)

    assert [response.status for response in client.responses] == [status]
    assert outcome == ["cancelled", "finally"]


type WsgiApp = Callable[..., Iterable[bytes]]


def _wrap_wsgi(
    app: WsgiApp, pool: EventLoopPool, *middlewares: Callable[[Request, NextHandler], Any]
) -> MiddlewareMountRunner:
    """Wrap the WSGI ``app`` mounted at ``/api`` in root ``middlewares``."""
    return _wrap(WsgiAdapter(app, mount_prefix="/api"), pool, *middlewares, protocol="wsgi")


class _Body:
    """WSGI body iterable that yields numbered chunks and records how it ends.

    Attributes:
        yielded: Number of chunks handed out so far.
        closes: Number of ``close()`` calls.
        close_thread: Name of the thread that last called ``close()``.
        closed: Set once ``close()`` runs.
        reached: Set once ``bound`` chunks were handed out.
        release: Set by the test once the consumer may drain past ``bound``.
        overran: Whether a chunk past ``bound`` was requested before ``release`` was set.
    """

    def __init__(
        self,
        limit: int | None = None,
        *,
        gate: threading.Event | None = None,
        bound: int | None = None,
    ) -> None:
        self.yielded = 0
        self.closes = 0
        self.close_thread = ""
        self.closed = threading.Event()
        self.reached = threading.Event()
        self.release = threading.Event()
        self.overran = False
        self._limit = limit
        self._gate = gate
        self._bound = bound

    def __iter__(self) -> "_Body":
        return self

    def __next__(self) -> bytes:
        if self._limit is not None and self.yielded >= self._limit:
            raise StopIteration
        if self._gate is not None and self.yielded == 1:
            self._gate.wait(5)
        if self.yielded == self._bound and not self.release.is_set():
            self.overran = True
        self.yielded += 1
        if self.yielded == self._bound:
            self.reached.set()
        return b"%d," % (self.yielded - 1)

    def close(self) -> None:
        self.closes += 1
        self.close_thread = threading.current_thread().name
        self.closed.set()

    def expected(self, count: int) -> bytes:
        """Return the bytes of the first ``count`` chunks."""
        return b"".join(b"%d," % index for index in range(count))


def _body_app(body: Iterable[bytes]) -> WsgiApp:
    """Return a WSGI app that starts a ``200`` and returns ``body``."""

    def app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        start_response("200 OK", [("Content-Type", "text/plain")])
        return body

    return app


async def _wait_closed(body: _Body) -> None:
    """Wait until the WSGI thread called ``body.close()``."""
    assert await asyncio.to_thread(body.closed.wait, 5)


_FULL = DEFAULT_STREAM_HIGH_WATERMARK + 2


async def test_wsgi_list_body_returns_one_response_with_root_header(pool: EventLoopPool, client: _Client) -> None:
    """A WSGI list body reaches the client as one response carrying the root header."""
    calls: list[tuple[str, str]] = []

    def app(environ: dict[str, Any], start_response: Callable[..., Any]) -> list[bytes]:
        calls.append((environ["SCRIPT_NAME"], environ["PATH_INFO"]))
        start_response("201 Created", [("Content-Type", "text/plain")])
        return [b"hel", b"lo"]

    await _spawn(_wrap_wsgi(app, pool, add_root_header), client)

    assert client.frames == []
    assert len(client.responses) == 1
    response = client.responses[0]
    assert response.status == 201
    assert bytes(response.body) == b"hello"
    assert _header(response, "x-root") == "1"
    assert _header(response, "content-type") == "text/plain"
    assert calls == [("/api", "/stream")]


async def test_wsgi_generator_body_streams_frames_in_order(pool: EventLoopPool, client: _Client) -> None:
    """A WSGI generator body streams chunk by chunk with the root header on the first frame."""
    gate = threading.Event()
    body = _Body(3, gate=gate)

    async def open_gate(request: Request, call_next: NextHandler) -> Response:
        response = await add_root_header(request, call_next)
        gate.set()
        return response

    await _spawn(_wrap_wsgi(_body_app(body), pool, open_gate), client)

    assert client.responses == []
    assert client.frames[0][1] == STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT
    assert (b"x-root", b"1") in (client.frames[0][2] or [])
    assert [frame[3] for frame in client.frames[1:] if frame[3]] == [b"0,", b"1,", b"2,"]
    assert client.frames[-1][1] == STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL
    await _wait_closed(body)
    assert body.closes == 1


def _write_then_list(environ: dict[str, Any], start_response: Callable[..., Any]) -> list[bytes]:
    write = start_response("200 OK", [])
    write(b"w1")
    write(b"")
    write(b"w2")
    return [b"i1", b"i2"]


def _write_then_generator(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterator[bytes]:
    write = start_response("200 OK", [])
    write(b"w1")
    write(b"w2")
    yield b"i1"
    yield b"i2"


def _fail(message: str) -> None:
    raise ValueError(message)


def _late_start_response(environ: dict[str, Any], start_response: Callable[..., Any]) -> list[bytes]:
    start_response("200 OK", [("x-first", "1")])
    try:
        _fail("handler failed")
    except ValueError:
        start_response("503 Service Unavailable", [("x-second", "1")], sys.exc_info())
    return [b"unavailable"]


@pytest.mark.parametrize("app", [_write_then_list, _write_then_generator])
async def test_wsgi_write_bytes_precede_iterable_bytes(app: WsgiApp, pool: EventLoopPool) -> None:
    """Bytes passed to ``write()`` come before the bytes of the returned iterable."""
    response = await _wrap_wsgi(app, pool, add_root_header).run_single(
        Request.from_parts("GET", "/api/w", request_id=3)
    )

    assert response.status == 200
    assert bytes(response.body) == b"w1w2i1i2"
    assert _header(response, "x-root") == "1"
    assert response.request_id == 3


async def test_wsgi_exc_info_before_first_bytes_replaces_status(pool: EventLoopPool) -> None:
    """``start_response`` with ``exc_info`` before any body bytes replaces the status and headers."""
    response = await _wrap_wsgi(_late_start_response, pool, add_root_header).run_single(
        Request.from_parts("GET", "/api/late", request_id=4)
    )

    assert response.status == 503
    assert bytes(response.body) == b"unavailable"
    assert _header(response, "x-second") == "1"
    assert _header(response, "x-first") is None
    assert _header(response, "x-root") == "1"


async def test_wsgi_exc_info_after_first_bytes_reraises(pool: EventLoopPool) -> None:
    """``start_response`` with ``exc_info`` after body bytes re-raises, so the buffered request answers ``500``."""

    def app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterator[bytes]:
        write = start_response("200 OK", [])
        write(b"partial")
        try:
            _fail("late failure")
        except ValueError:
            start_response("500 Internal Server Error", [], sys.exc_info())
        yield b"never"

    response = await _wrap_wsgi(app, pool, add_root_header).run_single(
        Request.from_parts("GET", "/api/late", request_id=4)
    )

    assert response.status == 500


def _no_start_response(environ: dict[str, Any], start_response: Callable[..., Any]) -> list[bytes]:
    return [b"body"]


def _raise_in_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> list[bytes]:
    msg = "wsgi failure"
    raise ValueError(msg)


@pytest.mark.parametrize("app", [_no_start_response, _raise_in_app])
async def test_wsgi_app_failure_answers_500(app: WsgiApp, pool: EventLoopPool) -> None:
    """A WSGI app that raises or never calls ``start_response`` answers ``500``."""
    response = await _wrap_wsgi(app, pool, add_root_header).run_single(
        Request.from_parts("GET", "/api/boom", request_id=5)
    )

    assert response.status == 500
    assert response.request_id == 5


async def test_wsgi_generator_blocks_at_bound_until_drained(pool: EventLoopPool, client: _Client) -> None:
    """A generator producing past the queue bound blocks until the client drains the stream."""
    total = DEFAULT_STREAM_HIGH_WATERMARK + 100
    body = _Body(total, bound=_FULL)
    release = asyncio.Event()

    async def hold(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        await release.wait()
        return response

    wrapped = _wrap_wsgi(_body_app(body), pool, hold)
    wrapped.spawn_batch([Request.from_parts("GET", "/api/stream", request_id=6)], loop=asyncio.get_running_loop())
    assert await asyncio.to_thread(body.reached.wait, 5)

    body.release.set()
    release.set()
    await asyncio.wait_for(client.done.wait(), timeout=5)

    assert not body.overran
    assert client.body == body.expected(total)
    await _wait_closed(body)
    assert body.closes == 1


async def test_wsgi_early_close_calls_iterable_close_once(pool: EventLoopPool, monkeypatch: pytest.MonkeyPatch) -> None:
    """A client gone after the first chunk closes the iterable once, on the WSGI thread."""
    recorder = _Client(reset_at_frame=1)
    monkeypatch.setattr(responses.streaming, "submit_stream_frame", recorder.stream)
    gate = threading.Event()
    body = _Body(gate=gate)

    async def open_gate(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        gate.set()
        return response

    await _spawn(_wrap_wsgi(_body_app(body), pool, open_gate), recorder)
    await _wait_closed(body)

    assert body.closes == 1
    assert body.close_thread.startswith("vertebra-worker")


async def test_wsgi_early_close_with_full_queue_stops_thread(
    pool: EventLoopPool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Closing the stream while the thread waits on a full queue unblocks it and stops it before another put."""
    recorder = _Client(reset_at_frame=1)
    monkeypatch.setattr(responses.streaming, "submit_stream_frame", recorder.stream)
    body = _Body(bound=_FULL)
    release = asyncio.Event()

    async def hold(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        await release.wait()
        return response

    _wrap_wsgi(_body_app(body), pool, hold).spawn_batch(
        [Request.from_parts("GET", "/api/stream", request_id=7)], loop=asyncio.get_running_loop()
    )
    assert await asyncio.to_thread(body.reached.wait, 5)

    body.release.set()
    release.set()
    await _wait_closed(body)

    assert not body.overran
    assert body.closes == 1
    assert body.yielded in {_FULL, _FULL + 1}
    assert recorder.body == b""


async def test_wsgi_buffered_body_over_bound_returns_whole_body(pool: EventLoopPool) -> None:
    """``run_single`` reads a generator longer than the queue bound into one body while it runs."""
    total = DEFAULT_STREAM_HIGH_WATERMARK * 2
    body = _Body(total)

    response = await _wrap_wsgi(_body_app(body), pool, add_root_header).run_single(
        Request.from_parts("GET", "/api/stream", request_id=8)
    )

    assert response.status == 200
    assert bytes(response.body) == body.expected(total)
    assert _header(response, "x-root") == "1"
    await _wait_closed(body)
    assert body.closes == 1


def _drop_when_full(body: _Body, *, raise_error: bool) -> Callable[[Request, NextHandler], Any]:
    """Return root middleware that waits for a full queue, then replaces the stream or raises."""

    async def middleware(request: Request, call_next: NextHandler) -> Response:
        await call_next(request)
        await _wait_until(lambda: body.yielded >= _FULL)
        if raise_error:
            msg = "middleware failure"
            raise RuntimeError(msg)
        return Response(202, b"replaced", [("content-type", "text/plain")], request.request_id)

    return middleware


@pytest.mark.parametrize(
    ("raise_error", "status", "content"),
    [
        pytest.param(False, 202, b"replaced", id="replaced"),
        pytest.param(True, 500, None, id="raised"),
    ],
)
async def test_wsgi_dropped_stream_stops_thread_once(
    raise_error: bool,
    status: int,
    content: bytes | None,
    pool: EventLoopPool,
    client: _Client,
) -> None:
    """A stream root middleware drops while the queue is full stops the thread and closes the iterable once."""
    body = _Body()

    await _spawn(_wrap_wsgi(_body_app(body), pool, _drop_when_full(body, raise_error=raise_error)), client)
    await _wait_closed(body)

    assert [response.status for response in client.responses] == [status]
    if content is not None:
        assert bytes(client.responses[0].body) == content
    assert client.frames == []
    assert body.closes == 1
    assert body.yielded in {_FULL, _FULL + 1}


def _bad_status_list(status: str) -> WsgiApp:
    def app(environ: dict[str, Any], start_response: Callable[..., Any]) -> list[bytes]:
        start_response(status, [])
        return [b"one"]

    return app


def _bad_status_generator(status: str) -> WsgiApp:
    def app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterator[bytes]:
        start_response(status, [])
        yield b"a"
        yield b"b"

    return app


@pytest.mark.parametrize("status", ["600 Custom", "99 Low"])
@pytest.mark.parametrize("factory", [_bad_status_list, _bad_status_generator], ids=["unary", "streamed"])
async def test_out_of_range_wsgi_status_answers_500(
    status: str,
    factory: Callable[[str], WsgiApp],
    pool: EventLoopPool,
    client: _Client,
) -> None:
    """A WSGI status outside 100-599 answers ``500`` for a list or generator body."""
    await _spawn(_wrap_wsgi(factory(status), pool, add_root_header), client)

    assert [response.status for response in client.responses] == [500]
    assert client.frames == []


@pytest.mark.parametrize("error", [KeyboardInterrupt, SystemExit])
async def test_wsgi_base_exception_before_body_answers_500(
    error: type[BaseException],
    pool: EventLoopPool,
    client: _Client,
) -> None:
    """A WSGI app raising a ``BaseException`` before its body answers ``500``."""

    def app(environ: dict[str, Any], start_response: Callable[..., Any]) -> list[bytes]:
        start_response("200 OK", [])
        raise error

    await _spawn(_wrap_wsgi(app, pool, add_root_header), client)

    assert [response.status for response in client.responses] == [500]


@pytest.mark.parametrize("error", [KeyboardInterrupt, SystemExit])
async def test_wsgi_base_exception_mid_stream_ends_with_error_flag(
    error: type[BaseException],
    pool: EventLoopPool,
    client: _Client,
) -> None:
    """A WSGI app raising a ``BaseException`` after its first chunk ends the stream with the error flag."""
    gate = threading.Event()

    def app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterator[bytes]:
        start_response("200 OK", [])
        yield b"partial"
        gate.wait(5)
        raise error

    async def open_gate(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        gate.set()
        return response

    await _spawn(_wrap_wsgi(app, pool, open_gate), client)

    assert client.responses == []
    assert client.body == b"partial"
    assert client.frames[-1][1] == STREAM_FLAG_STREAMING | STREAM_FLAG_ERROR


class _RecordingFile(io.FileIO):
    """Disk file that records the thread that first closed it."""

    close_thread = ""

    def close(self) -> None:
        if not self.closed:
            self.close_thread = threading.current_thread().name
        super().close()


async def test_wsgi_file_wrapper_returns_file_response(
    pool: EventLoopPool,
    client: _Client,
    tmp_path: Path,
) -> None:
    """A ``wsgi.file_wrapper`` body over a disk file reaches root middleware as one file response."""
    payload = bytes(range(256)) * (16 * (DEFAULT_STREAM_HIGH_WATERMARK + 10))
    asset = tmp_path / "asset.bin"
    asset.write_bytes(payload)
    opened: list[_RecordingFile] = []

    def app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        start_response("200 OK", [("Content-Type", "application/octet-stream")])
        handle = _RecordingFile(str(asset), "rb")
        opened.append(handle)
        return cast("Iterable[bytes]", environ["wsgi.file_wrapper"](handle, 4096))

    await _spawn(_wrap_wsgi(app, pool, add_root_header), client)

    assert client.frames == []
    assert len(client.responses) == 1
    response = client.responses[0]
    assert response.status == 200
    assert bytes(response.body) == payload
    assert _header(response, "content-length") == str(len(payload))
    assert _header(response, "x-root") == "1"
    assert opened[0].closed
    assert opened[0].close_thread.startswith("vertebra-worker")


@pytest.mark.parametrize("started", [False, True])
async def test_cancelled_asgi_app_notifies_mount_consumer(started: bool, pool: EventLoopPool, client: _Client) -> None:
    """A child task cancelled before or after the response head must wake the waiting middleware."""

    async def app(scope: Any, receive: Any, send: Any) -> None:
        if started:
            await send({"type": "http.response.start", "status": 200})
        raise asyncio.CancelledError

    wrapped = _wrap(_inner("runner", app, pool), pool, add_root_header)
    await _spawn(wrapped, client)
    assert [response.status for response in client.responses] == [500]
    assert client.frames == []


@pytest.mark.parametrize("mode", ["in-place-headers", "wrapped-replacement-headers", "short-circuit-body"])
async def test_worker_middleware_stream_wrapping_and_abandoned_generator_cleanup(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    """Stacked Python middleware preserves progressive streaming on header wraps and closes abandoned generators."""
    closed = False
    aclose_called = False
    frames: list[tuple[int, int, int, Any, bytes]] = []
    submitted: list[Response] = []
    monkeypatch.setattr(
        streaming_mod,
        "submit_stream_frame",
        lambda req_id, status, flags, headers, body: frames.append((req_id, status, flags, headers, body)),
    )

    class _TrackedAsyncStream:
        def __init__(self) -> None:
            self._items = iter([b"part-1", b"part-2"])

        def __aiter__(self) -> "_TrackedAsyncStream":
            return self

        async def __anext__(self) -> bytes:
            try:
                return next(self._items)
            except StopIteration:
                raise StopAsyncIteration from None

        async def aclose(self) -> None:
            nonlocal closed, aclose_called
            aclose_called = True
            closed = True

    @get("/events")
    async def events() -> Any:
        return (200, [("content-type", "text/plain")], _TrackedAsyncStream())

    app = Vertebra(route_handlers=[events])
    compiled = compile_handler_table(app._handlers)
    hid = next(iter(compiled))

    async def mw_inner(request: Request, call_next: NextHandler) -> Response:
        resp = await call_next(request)
        if mode == "in-place-headers":
            resp.append_header("x-inner", "mutated")
            return resp
        if mode == "wrapped-replacement-headers":
            headers = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in resp.headers]
            headers.append(("x-inner", "wrapped"))
            return Response(202, bytes(resp.body), headers, resp.request_id)
        return Response(403, b"forbidden", [("content-type", "text/plain")], resp.request_id)

    async def mw_outer(request: Request, call_next: NextHandler) -> Response:
        resp = await call_next(request)
        resp.append_header("x-outer", "outer-ok")
        return resp

    pipeline = _compile_worker_middleware_pipeline(
        [mw_outer, mw_inner],
        compiled,
        ExceptionDispatchContext(),
        None,
    )
    req = Request.from_parts("GET", "/events", handler_id=hid, request_id=812)
    await _run_worker_middleware_request(pipeline, req, ExceptionDispatchContext(), submitted.append)

    if mode == "short-circuit-body":
        assert frames == []
        assert len(submitted) == 1
        assert submitted[0].status == 403
        assert bytes(submitted[0].body) == b"forbidden"
        assert closed is True
        return

    assert submitted == []
    assert closed is True
    assert frames[0][2] == (STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT)
    header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in (frames[0][3] or [])}
    assert header_map["x-outer"] == "outer-ok"
    if mode == "in-place-headers":
        assert frames[0][1] == 200
        assert header_map["x-inner"] == "mutated"
    else:
        assert frames[0][1] == 202
        assert header_map["x-inner"] == "wrapped"
    assert [chunk for _, _, _, _, chunk in frames if chunk] == [b"part-1", b"part-2"]
    assert frames[-1][2] == (STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL)


@pytest.mark.parametrize("mode", ["stream-ok", "middleware-replaced"])
async def test_mounted_app_runner_streaming_preserves_telemetry_span_until_completion_or_replacement(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    """MountedAppRunner keeps parent TelemetryPlugin spans open during streaming and closes them on finish or replace."""
    frames: list[tuple[int, int, int, Any, bytes]] = []
    submitted: list[Response] = []
    monkeypatch.setattr(
        streaming_mod,
        "submit_stream_frame",
        lambda req_id, status, flags, headers, body: frames.append((req_id, status, flags, headers, body)),
    )

    plugin = TelemetryPlugin(TelemetryConfig(service_name="nested-mw-telemetry", span_capacity=16))
    parent_hook_calls = 0

    def parent_header_hook(response: Response, _request: Request) -> Response:
        nonlocal parent_hook_calls
        parent_hook_calls += 1
        response.append_header("x-parent-hook", "1")
        return response

    parent = Vertebra(before_send=[parent_header_hook])
    child = Vertebra(plugins=[plugin])
    observed_open_spans: list[int] = []
    stream_closed = False

    class _NestedStream:
        def __init__(self) -> None:
            self._items = iter([b"nested-1", b"nested-2"])

        def __aiter__(self) -> "_NestedStream":
            return self

        async def __anext__(self) -> bytes:
            observed_open_spans.append(len(plugin._open_spans))
            try:
                return next(self._items)
            except StopIteration:
                raise StopAsyncIteration from None

        async def aclose(self) -> None:
            nonlocal stream_closed
            stream_closed = True

    @child.get("/events")
    async def child_events() -> Any:
        return (200, [("content-type", "text/plain")], _NestedStream())

    async def parent_mw(request: Request, call_next: NextHandler) -> Response:
        resp = await call_next(request)
        if mode == "middleware-replaced":
            return Response(403, b"blocked", [("content-type", "text/plain")], resp.request_id)
        resp.append_header("x-parent-mw", "1")
        return resp

    child_ctx = ExceptionDispatchContext(before_send=(plugin._make_before_send_hook(),))
    parent_ctx = ExceptionDispatchContext(before_send=(parent_header_hook,))
    runner = MountedAppRunner(
        child,
        prefix="/sub",
        joined_prefix="/sub",
        context=child_ctx,
        middlewares=(),
        children=(),
        parent_middlewares=(parent_mw,),
        parent_context=parent_ctx,
    )
    req = Request.from_parts("GET", "/sub/events", request_id=955, app=parent)

    await runner.run(req, submitted.append)

    assert stream_closed is True
    assert parent_hook_calls == 1
    assert len(plugin._open_spans) == 0
    spans = plugin.span_exporter.drain_spans()
    assert len(spans) == 1
    if mode == "middleware-replaced":
        assert frames == []
        assert observed_open_spans == []
        assert [r.status for r in submitted] == [403]
        assert spans[0].status_code == 403
        return

    assert submitted == []
    assert observed_open_spans == [1, 1, 1]
    header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in (frames[0][3] or [])}
    assert header_map["x-parent-hook"] == "1"
    assert header_map["x-parent-mw"] == "1"
    assert "traceparent" in header_map
    assert spans[0].status_code == 200


@pytest.mark.parametrize("empty_status", [200, 202])
async def test_worker_middleware_empty_2xx_replacement_is_not_treated_as_stream_continuation(
    monkeypatch: pytest.MonkeyPatch,
    empty_status: int,
) -> None:
    """Middleware replacing a stream sentinel with an unrelated empty 2xx Response abandons the stream cleanly."""
    closed = False
    frames: list[tuple[int, int, int, Any, bytes]] = []
    submitted: list[Response] = []
    monkeypatch.setattr(
        streaming_mod,
        "submit_stream_frame",
        lambda req_id, status, flags, headers, body: frames.append((req_id, status, flags, headers, body)),
    )

    class _TrackedStream:
        def __aiter__(self) -> "_TrackedStream":
            return self

        async def __anext__(self) -> bytes:
            raise StopAsyncIteration

        async def aclose(self) -> None:
            nonlocal closed
            closed = True

    @get("/events")
    async def events() -> Any:
        return (200, [("content-type", "text/plain")], _TrackedStream())

    app = Vertebra(route_handlers=[events])
    compiled = compile_handler_table(app._handlers)
    hid = next(iter(compiled))

    async def replace_empty(request: Request, call_next: NextHandler) -> Response:
        _ = await call_next(request)
        return Response(empty_status, b"", [("x-replaced", "empty")], request.request_id)

    pipeline = _compile_worker_middleware_pipeline([replace_empty], compiled, ExceptionDispatchContext(), None)
    req = Request.from_parts("GET", "/events", handler_id=hid, request_id=915)
    await _run_worker_middleware_request(pipeline, req, ExceptionDispatchContext(), submitted.append)

    assert closed is True
    assert frames == []
    assert len(submitted) == 1
    assert submitted[0].status == empty_status
    assert bytes(submitted[0].body) == b""
    assert (b"x-replaced", b"empty") in submitted[0].headers


@pytest.mark.parametrize("async_hook", [False, True], ids=["sync-direct-hook", "async-direct-hook"])
async def test_dispatch_stream_topic_subscription_applies_before_send_direct_header_hooks(
    monkeypatch: pytest.MonkeyPatch,
    async_hook: bool,
) -> None:
    """TopicSubscription direct submits execute sync and async before_send direct header hooks."""
    captured: list[tuple[int, TopicSubscription, int, Any]] = []
    statuses: list[int] = []
    monkeypatch.setattr(
        streaming_mod,
        "submit_topic_subscription",
        lambda req_id, sub, status=200, headers=None: captured.append((req_id, sub, status, headers)),
    )

    class _AsyncTopicHeaderHook:
        def __call__(self, response: Response, _request: Request) -> Response:
            return response

        async def on_direct_headers(self, response: Response, _request: Request) -> Response:
            await asyncio.sleep(0)
            response.append_header("x-topic-hook", "applied")
            return response

    class _SyncTopicHeaderHook:
        def __call__(self, response: Response, _request: Request) -> Response:
            return response

        def on_direct_headers(self, response: Response, _request: Request) -> Response:
            response.append_header("x-topic-hook", "applied")
            return response

    hook: Any = _AsyncTopicHeaderHook() if async_hook else _SyncTopicHeaderHook()
    sub = TopicSubscription("updates")
    req = Request.from_parts("GET", "/topic", request_id=444)
    ctx = ExceptionDispatchContext(before_send=(hook,))
    res = streaming_mod._dispatch_stream(
        (201, [("x-initial", "yes")], sub),
        444,
        lambda _resp: None,
        before_send_ctx=ctx,
        request=req,
        on_status=statuses.append,
    )
    if inspect.iscoroutine(res):
        await res

    assert statuses == [201]
    assert len(captured) == 1
    req_id, sent_sub, sent_status, sent_headers = captured[0]
    assert req_id == 444
    assert sent_sub is sub
    assert sent_status == 201
    assert (b"x-initial", b"yes") in sent_headers
    assert (b"x-topic-hook", b"applied") in sent_headers


def test_middleware_mount_runner_spawn_batch_executes_on_idle_inline_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """MiddlewareMountRunner.spawn_batch executes requests on an idle inline EventLoopPool without dropping them."""
    inline_pool = EventLoopPool(size=1, inline_single_loop=True)
    submitted: list[Response] = []
    monkeypatch.setattr("vertebra.server.mounts.middleware.submit_response", submitted.append)

    async def app(scope: Any, _receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            return
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"inline-ok", "more_body": False})

    try:
        wrapped = _wrap(_inner("runner", app, inline_pool), inline_pool, add_root_header)
        assert not inline_pool.primary_loop.is_running()
        wrapped.spawn_batch([Request.from_parts("GET", "/api/inline", request_id=881)])
        wrapped.spawn_batch(
            [Request.from_parts("GET", "/api/inline-explicit", request_id=882)],
            loop=inline_pool.primary_loop,
        )
    finally:
        inline_pool.stop()

    assert [resp.request_id for resp in submitted] == [881, 882]
    assert all(resp.status == 200 and bytes(resp.body) == b"inline-ok" for resp in submitted)
    assert all(_header(resp, "x-root") == "1" for resp in submitted)


@pytest.mark.parametrize("mode", ["rebuilt", "replaced_empty", "replaced_body", "raised"])
@pytest.mark.parametrize("layer", ["child", "parent"])
async def test_nested_mount_pending_stream_middleware_lifecycle(
    mode: str,
    layer: str,
    client: _Client,
) -> None:
    """MountedAppRunner middleware rebuilding, replacing, or failing on a stream closes unconsumed generators."""
    closed = False
    created_gens: list[Any] = []

    async def body() -> AsyncGenerator[bytes, None]:
        nonlocal closed
        try:
            yield b"nested-"
            yield b"ok"
        finally:
            closed = True

    @get("/stream")
    def stream_handler() -> tuple[int, list[tuple[str, str]], AsyncGenerator[bytes, None]]:
        gen = body()
        created_gens.append(gen)
        return (200, [("x-origin", "nested")], gen)

    async def stream_mw(request: Request, call_next: NextHandler) -> Response:
        resp = await call_next(request)
        if mode == "rebuilt":
            headers = [*resp.headers, (f"x-{layer}-mw".encode(), b"1")]
            return Response(resp.status, resp.body, headers, resp.request_id)
        if mode == "replaced_empty":
            return Response(202, b"", [("x-replaced", "empty")], resp.request_id)
        if mode == "replaced_body":
            return Response(202, b"replaced", [("x-replaced", "body")], resp.request_id)
        msg = "nested stream middleware failure"
        raise RuntimeError(msg)

    child_app = Vertebra(route_handlers=[stream_handler])
    runner = MountedAppRunner(
        child_app,
        prefix="/sub",
        joined_prefix="/sub",
        context=ExceptionDispatchContext(),
        middlewares=(stream_mw,) if layer == "child" else (),
        children=(),
        parent_middlewares=(stream_mw,) if layer == "parent" else (),
        parent_context=ExceptionDispatchContext(),
    )

    await runner.run(Request.from_parts("GET", "/sub/stream", request_id=901), client.submit)

    assert len(created_gens) == 1
    assert created_gens[0].ag_frame is None
    if mode == "rebuilt":
        assert closed is True
        assert client.responses == []
        header_map = {k.lower(): v for k, v in (client.frames[0][2] or [])}
        assert header_map[f"x-{layer}-mw".encode()] == b"1"
        assert header_map[b"x-origin"] == b"nested"
        assert streaming_mod._STREAM_SENTINEL_HEADER not in header_map
        assert client.body == b"nested-ok"
    else:
        assert client.frames == []
        assert len(client.responses) == 1
        sent = client.responses[0]
        header_map = {k.lower(): v for k, v in sent.headers}
        assert streaming_mod._STREAM_SENTINEL_HEADER not in header_map
        assert sent.status == (500 if mode == "raised" else 202)
        if mode == "replaced_empty":
            assert bytes(sent.body) == b""
        elif mode == "replaced_body":
            assert bytes(sent.body) == b"replaced"


def _wrap_rsgi(
    app: RsgiApp, pool: EventLoopPool, *middlewares: Callable[[Request, NextHandler], Any]
) -> MiddlewareMountRunner:
    """Wrap the RSGI mount of ``app`` at ``/api`` in root ``middlewares``."""
    return _wrap(RsgiAdapter(app, mount_prefix="/api"), pool, *middlewares, protocol="rsgi")


async def _serve_rsgi(
    wrapped: MiddlewareMountRunner,
    branch: str,
    monkeypatch: pytest.MonkeyPatch,
    request: Request,
) -> Response:
    """Serve ``request`` through ``run_single`` or through ``spawn_batch`` and its native submit."""
    if branch == "run_single":
        return await wrapped.run_single(request)
    submitted: asyncio.Future[Response] = asyncio.get_running_loop().create_future()
    monkeypatch.setattr(_mount_pipeline, "submit_response", submitted.set_result)
    wrapped.spawn_batch([request], loop=asyncio.get_running_loop())
    return await asyncio.wait_for(submitted, timeout=5)


async def _respond_empty(scope: Any, protocol: Any) -> None:
    protocol.response_empty(204, _RSGI_TEXT)


async def _respond_str(scope: Any, protocol: Any) -> None:
    protocol.response_str(200, _RSGI_TEXT, "héllo")


async def _respond_bytes(scope: Any, protocol: Any) -> None:
    protocol.response_bytes(200, _RSGI_TEXT, memoryview(b"hello"))


def _respond_sync(scope: Any, protocol: Any) -> None:
    protocol.response_bytes(200, _RSGI_TEXT, b"sync")


class _RsgiObject:
    """RSGI app exposed through ``__rsgi__``."""

    async def __rsgi__(self, scope: Any, protocol: Any) -> None:
        protocol.response_bytes(201, _RSGI_TEXT, b"object")


@pytest.mark.parametrize("branch", ["run_single", "spawn_batch"])
@pytest.mark.parametrize(
    ("app", "status", "body"),
    [
        pytest.param(_respond_empty, 204, b"", id="empty"),
        pytest.param(_respond_str, 200, "héllo".encode(), id="str"),
        pytest.param(_respond_bytes, 200, b"hello", id="bytes"),
        pytest.param(_respond_sync, 200, b"sync", id="sync-callable"),
        pytest.param(_RsgiObject(), 201, b"object", id="rsgi-object"),
    ],
)
async def test_root_middleware_adds_header_to_unary_rsgi_response(
    app: RsgiApp,
    status: int,
    body: bytes,
    branch: str,
    pool: EventLoopPool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Root middleware adds a header to a unary RSGI response on either submit branch."""
    wrapped = _wrap_rsgi(app, pool, add_root_header)

    response = await _serve_rsgi(wrapped, branch, monkeypatch, Request.from_parts("GET", "/api/hello", request_id=7))

    assert isinstance(response, Response)
    assert response.status == status
    assert bytes(response.body) == body
    assert _header(response, "x-root") == "1"
    assert _header(response, "content-type") == "text/plain"
    assert response.request_id == 7


async def _echo_call(scope: Any, protocol: Any) -> None:
    protocol.response_bytes(200, _RSGI_TEXT, await protocol())


async def _echo_iter(scope: Any, protocol: Any) -> None:
    protocol.response_bytes(200, _RSGI_TEXT, b"".join([chunk async for chunk in protocol]))


@pytest.mark.parametrize("app", [_echo_call, _echo_iter], ids=["call", "iterate"])
async def test_rsgi_app_reads_request_body(app: RsgiApp, pool: EventLoopPool) -> None:
    """An RSGI app reading the protocol gets the request body."""
    wrapped = _wrap_rsgi(app, pool, add_root_header)

    response = await wrapped.run_single(Request.from_parts("POST", "/api/echo", body=b"payload", request_id=2))

    assert bytes(response.body) == b"payload"


@pytest.mark.parametrize(
    ("file_range", "expected"),
    [pytest.param(None, b"0123456789", id="whole"), pytest.param((2, 5), b"234", id="range")],
)
async def test_rsgi_file_response_returns_file_bytes(
    file_range: tuple[int, int] | None,
    expected: bytes,
    pool: EventLoopPool,
    tmp_path: Path,
) -> None:
    """``response_file`` and ``response_file_range`` answer with the file bytes they name."""
    asset = tmp_path / "asset.bin"
    asset.write_bytes(b"0123456789")

    async def app(scope: Any, protocol: Any) -> None:
        if file_range is None:
            protocol.response_file(200, [("content-type", "application/octet-stream")], str(asset))
        else:
            protocol.response_file_range(206, [("content-type", "application/octet-stream")], str(asset), *file_range)

    response = await _wrap_rsgi(app, pool, add_root_header).run_single(
        Request.from_parts("GET", "/api/f", request_id=3)
    )

    assert response.status == (200 if file_range is None else 206)
    assert bytes(response.body) == expected
    assert _header(response, "content-length") == str(len(expected))
    assert _header(response, "content-type") == "application/octet-stream"
    assert _header(response, "x-root") == "1"


async def _str_then_bytes(scope: Any, protocol: Any) -> None:
    protocol.response_str(200, _RSGI_TEXT, "first")
    protocol.response_bytes(202, [("content-type", "application/octet-stream")], b"second")


async def _file_then_empty(scope: Any, protocol: Any) -> None:
    protocol.response_file(200, [], __file__)
    protocol.response_empty(204, [])


@pytest.mark.parametrize(
    ("app", "status", "body"),
    [
        pytest.param(_str_then_bytes, 202, b"second", id="str-then-bytes"),
        pytest.param(_file_then_empty, 204, b"", id="file-then-empty"),
    ],
)
async def test_rsgi_last_response_call_wins(app: RsgiApp, status: int, body: bytes, pool: EventLoopPool) -> None:
    """The last ``response_*`` call sets the status, headers, and body."""
    response = await _wrap_rsgi(app, pool).run_single(Request.from_parts("GET", "/api/x", request_id=4))

    assert response.status == status
    assert bytes(response.body) == body


async def test_rsgi_empty_file_range_raises_value_error(pool: EventLoopPool) -> None:
    """``response_file_range`` with ``start >= end`` raises ``ValueError`` inside the app."""
    errors: list[BaseException] = []

    async def app(scope: Any, protocol: Any) -> None:
        try:
            protocol.response_file_range(206, [], __file__, 3, 2)
        except ValueError as exc:
            errors.append(exc)
        protocol.response_empty(416, [])

    response = await _wrap_rsgi(app, pool).run_single(Request.from_parts("GET", "/api/x", request_id=6))

    assert response.status == 416
    assert [type(error) for error in errors] == [ValueError]


def _send_missing_file(protocol: Any) -> None:
    protocol.response_file(200, [], "/nonexistent/vertebra-missing-file")


def _send_missing_range(protocol: Any) -> None:
    protocol.response_file_range(206, [], "/nonexistent/vertebra-missing-file", 0, 4)


def _send_reversed_range(protocol: Any) -> None:
    protocol.response_file_range(206, [], __file__, 3, 2)


@pytest.mark.parametrize(
    "send",
    [
        pytest.param(_send_missing_file, id="missing-file"),
        pytest.param(_send_missing_range, id="missing-range"),
        pytest.param(_send_reversed_range, id="reversed-range"),
    ],
)
async def test_rsgi_file_call_raises_inside_app_like_native_protocol(
    send: Callable[[Any], None], pool: EventLoopPool
) -> None:
    """A failing ``response_file*`` call raises inside the app with the native protocol's error."""
    errors: list[tuple[type[BaseException], str]] = []

    async def app(scope: Any, protocol: Any) -> None:
        try:
            send(protocol)
        except (OSError, ValueError) as exc:
            errors.append((type(exc), str(exc)))
            protocol.response_empty(404, [])

    native = await RsgiAdapter(app, mount_prefix="/api").run_single(Request.from_parts("GET", "/api/f", request_id=1))
    wrapped = await _wrap_rsgi(app, pool, add_root_header).run_single(Request.from_parts("GET", "/api/f", request_id=2))

    assert (native.status, wrapped.status) == (404, 404)
    assert _header(wrapped, "x-root") == "1"
    assert len(errors) == 2
    assert errors[1] == errors[0]


@pytest.mark.parametrize("cleanup_awaits_disconnect", [False, True], ids=["waiting", "cleanup-awaits-disconnect"])
async def test_rsgi_middleware_cancel_stops_app_before_returning(
    cleanup_awaits_disconnect: bool, pool: EventLoopPool
) -> None:
    """Middleware that abandons the endpoint gets control back only after the app task stops."""
    started = asyncio.Event()
    outcome: list[str] = []

    async def app(scope: Any, protocol: Any) -> None:
        started.set()
        try:
            if cleanup_awaits_disconnect:
                await asyncio.sleep(100)
            else:
                await protocol.client_disconnect()
        except asyncio.CancelledError:
            if cleanup_awaits_disconnect:
                await protocol.client_disconnect()
            outcome.append("cancelled")
            raise

    async def abandon(request: Request, call_next: NextHandler) -> Response:
        pending = asyncio.ensure_future(call_next(request))
        await started.wait()
        pending.cancel()
        await asyncio.wait((pending,))
        outcome.append("middleware")
        return Response(504, b"gone", None, request.request_id)

    response = await asyncio.wait_for(
        _wrap_rsgi(app, pool, abandon).run_single(Request.from_parts("GET", "/api/wait", request_id=8)), timeout=5
    )

    assert response.status == 504
    assert outcome == ["cancelled", "middleware"]


async def test_rsgi_client_disconnect_resolves_after_response(pool: EventLoopPool) -> None:
    """``client_disconnect()`` resolves once the endpoint has the app's response."""
    watchers: list[asyncio.Task[None]] = []

    async def app(scope: Any, protocol: Any) -> None:
        watchers.append(asyncio.ensure_future(protocol.client_disconnect()))
        protocol.response_bytes(200, _RSGI_TEXT, b"ok")

    response = await _wrap_rsgi(app, pool).run_single(Request.from_parts("GET", "/api/x", request_id=9))

    assert bytes(response.body) == b"ok"
    await asyncio.wait_for(watchers[0], timeout=5)


class _FloodingApp:
    """RSGI app that streams more chunks than the queue bound and records how it ended."""

    def __init__(self, total: int) -> None:
        self.total = total
        self.blocked = asyncio.Event()
        self.finished = asyncio.Event()
        self.sent: list[int] = []
        self.outcome: list[str] = []
        self.disconnects: list[asyncio.Future[None]] = []

    async def __call__(self, scope: Any, protocol: Any) -> None:
        self.disconnects.append(asyncio.ensure_future(protocol.client_disconnect()))
        transport = protocol.response_stream(200, [])
        try:
            for index in range(self.total):
                if index == DEFAULT_STREAM_HIGH_WATERMARK:
                    self.blocked.set()
                await transport.send_bytes(b"%d," % index)
                self.sent.append(index)
        except asyncio.CancelledError:
            self.outcome.append("cancelled")
            try:
                await transport.send_bytes(b"late")
            except ConnectionResetError:
                self.outcome.append("reset")
            raise
        finally:
            self.outcome.append("finally")
            self.finished.set()

    def body(self) -> bytes:
        return b"".join(b"%d," % index for index in range(self.total))

    async def hold_until_blocked(self, request: Request, call_next: NextHandler) -> Response:
        """Root middleware that returns the stream once the app waits on a full queue."""
        response = await call_next(request)
        await self.blocked.wait()
        self.outcome.append(f"held:{len(self.sent)}")
        return response


async def test_rsgi_send_waits_at_queue_bound_until_drained(pool: EventLoopPool, client: _Client) -> None:
    """``send_bytes`` stays pending once the queue is full and resumes as the client drains it."""
    app = _FloodingApp(DEFAULT_STREAM_HIGH_WATERMARK + 100)

    await _spawn(_wrap_rsgi(app, pool, app.hold_until_blocked), client)
    await asyncio.wait_for(app.finished.wait(), timeout=5)

    assert app.outcome == [f"held:{DEFAULT_STREAM_HIGH_WATERMARK}", "finally"]
    assert len(app.sent) == app.total
    assert client.body == app.body()
    assert client.frames[-1][1] == STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL


async def test_rsgi_early_close_with_full_queue_stops_app(pool: EventLoopPool, monkeypatch: pytest.MonkeyPatch) -> None:
    """Closing the stream while the app waits on a full queue ends the app and resolves ``client_disconnect()``."""
    recorder = _Client(reset_at_frame=0)
    monkeypatch.setattr(responses.streaming, "submit_stream_frame", recorder.stream)
    app = _FloodingApp(DEFAULT_STREAM_HIGH_WATERMARK + 100)

    await _spawn(_wrap_rsgi(app, pool, app.hold_until_blocked), recorder)
    await asyncio.wait_for(app.finished.wait(), timeout=5)
    await asyncio.wait_for(app.disconnects[0], timeout=5)

    assert app.outcome == [f"held:{DEFAULT_STREAM_HIGH_WATERMARK}", "cancelled", "reset", "finally"]
    assert recorder.frames == []


def _replace_rsgi_stream(app: _FloodingApp) -> Callable[[Request, NextHandler], Any]:
    async def middleware(request: Request, call_next: NextHandler) -> Response:
        await app.hold_until_blocked(request, call_next)
        return Response(202, b"replaced", [("content-type", "text/plain")], request.request_id)

    return middleware


def _raise_after_rsgi_stream(app: _FloodingApp) -> Callable[[Request, NextHandler], Any]:
    async def middleware(request: Request, call_next: NextHandler) -> Response:
        await app.hold_until_blocked(request, call_next)
        msg = "middleware failure"
        raise RuntimeError(msg)

    return middleware


@pytest.mark.parametrize(
    ("middleware", "status", "body"),
    [
        pytest.param(_replace_rsgi_stream, 202, b"replaced", id="replaced"),
        pytest.param(_raise_after_rsgi_stream, 500, None, id="raised"),
    ],
)
async def test_rsgi_dropped_stream_stops_app_once(
    middleware: Callable[[_FloodingApp], Callable[[Request, NextHandler], Any]],
    status: int,
    body: bytes | None,
    pool: EventLoopPool,
    client: _Client,
) -> None:
    """A stream root middleware drops while the app waits on a full queue ends the app, whose ``finally`` runs once."""
    app = _FloodingApp(DEFAULT_STREAM_HIGH_WATERMARK + 100)

    await _spawn(_wrap_rsgi(app, pool, middleware(app)), client)
    await asyncio.wait_for(app.finished.wait(), timeout=5)

    assert [response.status for response in client.responses] == [status]
    if body is not None:
        assert bytes(client.responses[0].body) == body
    assert client.frames == []
    assert app.outcome.count("finally") == 1
    assert "cancelled" in app.outcome


def test_mount_pipeline_uses_native_protocols() -> None:
    for name in ("_WsgiCall", "_RsgiHttpShim", "_RsgiTransportShim"):
        assert not hasattr(_mount_pipeline, name)
