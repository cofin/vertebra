"""Unit tests for root middleware wrapped around RSGI protocol mounts."""

import asyncio
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from vertebra._vertebra import (
    STREAM_FLAG_ERROR,
    STREAM_FLAG_FINAL,
    STREAM_FLAG_HEADERS_SENT,
    STREAM_FLAG_STREAMING,
    Request,
    Response,
)
from vertebra.framework.middleware import NextHandler
from vertebra.server import responses
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext
from vertebra.server.loops import EventLoopPool
from vertebra.server.mounts import middleware as _mount_pipeline
from vertebra.server.mounts.middleware import MiddlewareMountRunner
from vertebra.server.protocols.asgi.queues import DEFAULT_STREAM_HIGH_WATERMARK
from vertebra.server.protocols.rsgi import RsgiAdapter

pytestmark = pytest.mark.anyio

type RsgiApp = Callable[[Any, Any], Any]
type Frame = tuple[int, int, list[tuple[bytes, bytes]] | None, bytes]

_TEXT = [("content-type", "text/plain")]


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


def _wrap(
    app: RsgiApp, pool: EventLoopPool, *middlewares: Callable[[Request, NextHandler], Any]
) -> MiddlewareMountRunner:
    """Wrap the RSGI mount of ``app`` at ``/api`` in root ``middlewares``."""
    return MiddlewareMountRunner(
        RsgiAdapter(app, mount_prefix="/api"),
        "rsgi",
        middlewares=middlewares,
        context=ExceptionDispatchContext(),
        scheduler=pool,
    )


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


async def _serve(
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
    protocol.response_empty(204, _TEXT)


async def _respond_str(scope: Any, protocol: Any) -> None:
    protocol.response_str(200, _TEXT, "héllo")


async def _respond_bytes(scope: Any, protocol: Any) -> None:
    protocol.response_bytes(200, _TEXT, memoryview(b"hello"))


def _respond_sync(scope: Any, protocol: Any) -> None:
    protocol.response_bytes(200, _TEXT, b"sync")


class _RsgiObject:
    """RSGI app exposed through ``__rsgi__``."""

    async def __rsgi__(self, scope: Any, protocol: Any) -> None:
        protocol.response_bytes(201, _TEXT, b"object")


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
    wrapped = _wrap(app, pool, add_root_header)

    response = await _serve(wrapped, branch, monkeypatch, Request.from_parts("GET", "/api/hello", request_id=7))

    assert isinstance(response, Response)
    assert response.status == status
    assert bytes(response.body) == body
    assert _header(response, "x-root") == "1"
    assert _header(response, "content-type") == "text/plain"
    assert response.request_id == 7


async def _echo_call(scope: Any, protocol: Any) -> None:
    protocol.response_bytes(200, _TEXT, await protocol())


async def _echo_iter(scope: Any, protocol: Any) -> None:
    protocol.response_bytes(200, _TEXT, b"".join([chunk async for chunk in protocol]))


@pytest.mark.parametrize("app", [_echo_call, _echo_iter], ids=["call", "iterate"])
async def test_app_reads_request_body(app: RsgiApp, pool: EventLoopPool) -> None:
    """An app reading the protocol gets the request body."""
    wrapped = _wrap(app, pool, add_root_header)

    response = await wrapped.run_single(Request.from_parts("POST", "/api/echo", body=b"payload", request_id=2))

    assert bytes(response.body) == b"payload"


async def test_wrapped_scope_matches_unwrapped_scope(pool: EventLoopPool) -> None:
    """The app sees the same ``root_path`` and ``path`` with and without root middleware."""
    calls: list[tuple[str, str, str]] = []

    async def app(scope: Any, protocol: Any) -> None:
        calls.append((scope.root_path, scope.path, scope.query_string))
        protocol.response_empty(200, [])

    await RsgiAdapter(app, mount_prefix="/api").run_single(Request.from_parts("GET", "/api/users/5?x=1", request_id=1))
    await _wrap(app, pool, add_root_header).run_single(Request.from_parts("GET", "/api/users/5?x=1", request_id=2))

    assert calls[0][0] == "/api"
    assert calls[1] == calls[0]


@pytest.mark.parametrize(
    ("file_range", "expected"),
    [pytest.param(None, b"0123456789", id="whole"), pytest.param((2, 5), b"234", id="range")],
)
async def test_file_response_returns_file_bytes(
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

    response = await _wrap(app, pool, add_root_header).run_single(Request.from_parts("GET", "/api/f", request_id=3))

    assert response.status == (200 if file_range is None else 206)
    assert bytes(response.body) == expected
    assert _header(response, "content-length") == str(len(expected))
    assert _header(response, "content-type") == "application/octet-stream"
    assert _header(response, "x-root") == "1"


async def _str_then_bytes(scope: Any, protocol: Any) -> None:
    protocol.response_str(200, _TEXT, "first")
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
async def test_last_response_call_wins(app: RsgiApp, status: int, body: bytes, pool: EventLoopPool) -> None:
    """The last ``response_*`` call sets the status, headers, and body."""
    response = await _wrap(app, pool).run_single(Request.from_parts("GET", "/api/x", request_id=4))

    assert response.status == status
    assert bytes(response.body) == body


async def _raise(scope: Any, protocol: Any) -> None:
    msg = "app failure"
    raise RuntimeError(msg)


async def _empty_range(scope: Any, protocol: Any) -> None:
    protocol.response_file_range(206, [], __file__, 5, 5)


async def _missing_file(scope: Any, protocol: Any) -> None:
    protocol.response_file(200, [], "/nonexistent/vertebra-missing-file")


async def _no_response(scope: Any, protocol: Any) -> None:
    await protocol()


def _status(code: int) -> RsgiApp:
    async def app(scope: Any, protocol: Any) -> None:
        protocol.response_bytes(code, [], b"x")

    return app


async def _stream_then_raise(scope: Any, protocol: Any) -> None:
    protocol.response_stream(200, [])
    msg = "failure before stream bytes"
    raise RuntimeError(msg)


def _stream_status(code: int) -> RsgiApp:
    async def app(scope: Any, protocol: Any) -> None:
        transport = protocol.response_stream(code, [])
        await transport.send_bytes(b"x")
        await protocol.client_disconnect()

    return app


@pytest.mark.parametrize(
    "app",
    [
        pytest.param(_raise, id="raises"),
        pytest.param(_empty_range, id="empty-range"),
        pytest.param(_missing_file, id="missing-file"),
        pytest.param(_no_response, id="no-response"),
        pytest.param(_status(99), id="status-99"),
        pytest.param(_status(600), id="status-600"),
        pytest.param(_stream_then_raise, id="stream-raises-before-bytes"),
        pytest.param(_stream_status(99), id="stream-status-99"),
        pytest.param(_stream_status(600), id="stream-status-600"),
    ],
)
async def test_app_failure_answers_500(app: RsgiApp, pool: EventLoopPool) -> None:
    """An app that raises, sends no response, an empty or missing file, or a status outside 100-599 answers ``500``."""
    response = await _wrap(app, pool, add_root_header).run_single(Request.from_parts("GET", "/api/boom", request_id=5))

    assert response.status == 500
    assert response.request_id == 5


async def test_empty_file_range_raises_value_error(pool: EventLoopPool) -> None:
    """``response_file_range`` with ``start >= end`` raises ``ValueError`` inside the app."""
    errors: list[BaseException] = []

    async def app(scope: Any, protocol: Any) -> None:
        try:
            protocol.response_file_range(206, [], __file__, 3, 2)
        except ValueError as exc:
            errors.append(exc)
        protocol.response_empty(416, [])

    response = await _wrap(app, pool).run_single(Request.from_parts("GET", "/api/x", request_id=6))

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
async def test_file_call_raises_inside_app_like_native_protocol(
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
    wrapped = await _wrap(app, pool, add_root_header).run_single(Request.from_parts("GET", "/api/f", request_id=2))

    assert (native.status, wrapped.status) == (404, 404)
    assert _header(wrapped, "x-root") == "1"
    assert len(errors) == 2
    assert errors[1] == errors[0]


@pytest.mark.parametrize("cleanup_awaits_disconnect", [False, True], ids=["waiting", "cleanup-awaits-disconnect"])
async def test_middleware_cancel_stops_app_before_returning(
    cleanup_awaits_disconnect: bool, pool: EventLoopPool
) -> None:
    """Middleware that abandons the endpoint gets control back only after the app task stops.

    An app whose cancellation cleanup awaits ``client_disconnect()`` finishes instead of hanging.
    """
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
        _wrap(app, pool, abandon).run_single(Request.from_parts("GET", "/api/wait", request_id=8)), timeout=5
    )

    assert response.status == 504
    assert outcome == ["cancelled", "middleware"]


async def test_client_disconnect_resolves_after_response(pool: EventLoopPool) -> None:
    """``client_disconnect()`` resolves once the endpoint has the app's response."""
    watchers: list[asyncio.Task[None]] = []

    async def app(scope: Any, protocol: Any) -> None:
        watchers.append(asyncio.ensure_future(protocol.client_disconnect()))
        protocol.response_bytes(200, _TEXT, b"ok")

    response = await _wrap(app, pool).run_single(Request.from_parts("GET", "/api/x", request_id=9))

    assert bytes(response.body) == b"ok"
    await asyncio.wait_for(watchers[0], timeout=5)


async def _stream_live(scope: Any, protocol: Any) -> None:
    transport = protocol.response_stream(200, _TEXT)
    await transport.send_bytes(b"a")
    await asyncio.sleep(0)
    await transport.send_str("b")
    await asyncio.sleep(0)
    await transport.send_bytes(b"c")


async def _stream_then_return(scope: Any, protocol: Any) -> None:
    transport = protocol.response_stream(200, _TEXT)
    for chunk in (b"a", b"b", b"c"):
        await transport.send_bytes(chunk)


@pytest.mark.parametrize(
    "app",
    [pytest.param(_stream_live, id="live"), pytest.param(_stream_then_return, id="queued-at-task-end")],
)
async def test_streamed_chunks_arrive_in_order_with_root_header(
    app: RsgiApp, pool: EventLoopPool, client: _Client
) -> None:
    """Every streamed chunk reaches the client in order, then the final frame, with the root header first."""
    await _spawn(_wrap(app, pool, add_root_header), client)

    first_status, first_flags, first_headers, _ = client.frames[0]
    assert first_status == 200
    assert first_flags == STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT
    assert (b"x-root", b"1") in (first_headers or [])
    assert (b"content-type", b"text/plain") in (first_headers or [])
    assert [frame[3] for frame in client.frames[1:] if frame[3]] == [b"a", b"b", b"c"]
    assert client.frames[-1][1] == STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL
    assert client.responses == []


class _FloodingApp:
    """RSGI app that streams more chunks than the queue bound and records how it ended.

    Attributes:
        blocked: Set right before the send that finds the queue full.
        finished: Set once the app's ``finally`` ran.
        sent: Indexes whose ``send_bytes`` completed.
        outcome: How the app ended, in order.
        disconnects: Watchers of ``client_disconnect()`` started with the app.
    """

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


async def test_send_waits_at_queue_bound_until_drained(pool: EventLoopPool, client: _Client) -> None:
    """``send_bytes`` stays pending once the queue is full and resumes as the client drains it."""
    app = _FloodingApp(DEFAULT_STREAM_HIGH_WATERMARK + 100)

    await _spawn(_wrap(app, pool, app.hold_until_blocked), client)
    await asyncio.wait_for(app.finished.wait(), timeout=5)

    assert app.outcome == [f"held:{DEFAULT_STREAM_HIGH_WATERMARK}", "finally"]
    assert len(app.sent) == app.total
    assert client.body == app.body()
    assert client.frames[-1][1] == STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL


async def test_early_close_with_full_queue_stops_app(pool: EventLoopPool, monkeypatch: pytest.MonkeyPatch) -> None:
    """Closing the stream while the app waits on a full queue ends the app and resolves ``client_disconnect()``."""
    recorder = _Client(reset_at_frame=0)
    monkeypatch.setattr(responses.streaming, "submit_stream_frame", recorder.stream)
    app = _FloodingApp(DEFAULT_STREAM_HIGH_WATERMARK + 100)

    await _spawn(_wrap(app, pool, app.hold_until_blocked), recorder)
    await asyncio.wait_for(app.finished.wait(), timeout=5)
    await asyncio.wait_for(app.disconnects[0], timeout=5)

    assert app.outcome == [f"held:{DEFAULT_STREAM_HIGH_WATERMARK}", "cancelled", "reset", "finally"]
    assert recorder.frames == []


async def test_buffered_stream_over_bound_returns_whole_body(pool: EventLoopPool) -> None:
    """``run_single`` reads a stream longer than the queue bound into one body."""
    chunks = [b"%d;" % index for index in range(DEFAULT_STREAM_HIGH_WATERMARK * 3)]

    async def app(scope: Any, protocol: Any) -> None:
        transport = protocol.response_stream(200, _TEXT)
        for chunk in chunks:
            await transport.send_bytes(chunk)

    response = await _wrap(app, pool, add_root_header).run_single(Request.from_parts("GET", "/api/s", request_id=9))

    assert response.status == 200
    assert bytes(response.body) == b"".join(chunks)
    assert _header(response, "x-root") == "1"


async def test_app_error_mid_stream_ends_with_error_flag(pool: EventLoopPool, client: _Client) -> None:
    """An app that raises after streaming a chunk ends the stream with the error flag."""

    async def app(scope: Any, protocol: Any) -> None:
        transport = protocol.response_stream(200, [])
        await transport.send_bytes(b"partial")
        await asyncio.sleep(0)
        msg = "mid-stream failure"
        raise ValueError(msg)

    await _spawn(_wrap(app, pool, add_root_header), client)

    assert client.body == b"partial"
    assert client.frames[-1][1] == STREAM_FLAG_STREAMING | STREAM_FLAG_ERROR
    assert client.responses == []


def _replace_stream(app: _FloodingApp) -> Callable[[Request, NextHandler], Any]:
    async def middleware(request: Request, call_next: NextHandler) -> Response:
        await app.hold_until_blocked(request, call_next)
        return Response(202, b"replaced", [("content-type", "text/plain")], request.request_id)

    return middleware


def _raise_after_stream(app: _FloodingApp) -> Callable[[Request, NextHandler], Any]:
    async def middleware(request: Request, call_next: NextHandler) -> Response:
        await app.hold_until_blocked(request, call_next)
        msg = "middleware failure"
        raise RuntimeError(msg)

    return middleware


@pytest.mark.parametrize(
    ("middleware", "status", "body"),
    [
        pytest.param(_replace_stream, 202, b"replaced", id="replaced"),
        pytest.param(_raise_after_stream, 500, None, id="raised"),
    ],
)
async def test_dropped_stream_stops_app_once(
    middleware: Callable[[_FloodingApp], Callable[[Request, NextHandler], Any]],
    status: int,
    body: bytes | None,
    pool: EventLoopPool,
    client: _Client,
) -> None:
    """A stream root middleware drops while the app waits on a full queue ends the app, whose ``finally`` runs once."""
    app = _FloodingApp(DEFAULT_STREAM_HIGH_WATERMARK + 100)

    await _spawn(_wrap(app, pool, middleware(app)), client)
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
