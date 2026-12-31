"""Root Python middleware around protocol mounts served by the worker."""

import asyncio
import contextlib
import contextvars
import inspect
import logging
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Callable, Coroutine, Iterable
from typing import TYPE_CHECKING, Any, Literal, cast

import msgspec

from vertebra._vertebra import (
    AsgiStreamChannel,
    Request,
    Response,
    RsgiMountProtocol,
    WsgiMountCapture,
    encode_sse_message,
)
from vertebra.framework.middleware.pipeline import compile_middleware_chain
from vertebra.server.dispatch.batch import run_worker_middleware_request
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext, apply_before_send_async
from vertebra.server.dispatch.handlers import EXCLUDED_STATE_KEYS
from vertebra.server.loops import get_loop_task_set, spawn_loop_task
from vertebra.server.mounts.spec import AsgiMountRunner
from vertebra.server.protocols.asgi.queues import (
    DEFAULT_STREAM_HIGH_WATERMARK,
    AsgiProtocolError,
)
from vertebra.server.protocols.asgi.runner import AsgiRunner
from vertebra.server.protocols.rsgi.adapter import RsgiAdapter
from vertebra.server.protocols.wsgi.adapter import WsgiAdapter
from vertebra.server.responses import PendingStream, get_worker_executor, submit_response

if TYPE_CHECKING:
    from vertebra.framework.middleware.pipeline import MiddlewareCallable, NextHandler
    from vertebra.server.loops import EventLoopPool

__all__ = (
    "MiddlewareMountRunner",
    "drive_asgi_mount",
    "drive_rsgi_mount",
    "drive_wsgi_mount",
    "mount_stream_scope",
    "wrap_mount_runners",
)

_logger = logging.getLogger(__name__)

_APP_EXIT = "vertebra.app.exit"
_BODY_MESSAGES = frozenset({"http.response.body", "http.response.zerocopysend", "http.response.sse"})
_CURRENT_HOLDER: contextvars.ContextVar["_StreamHolder | None"] = contextvars.ContextVar(
    "_vertebra_mount_stream_holder",
    default=None,
)
_WRAPPED_PROTOCOLS = frozenset({"asgi", "rsgi", "wsgi"})

type _BodyStream = _AsgiBodyStream | _MountBodyStream


class MiddlewareMountRunner:
    """Run the root app's Python middleware around requests to a protocol mount.

    The middleware chain is compiled once around a protocol endpoint that drives the mounted
    app and returns a native ``Response``, so middleware can read and change its status and headers.
    WSGI apps run on the worker executor. ASGI and RSGI apps run on the request loop.
    """

    __slots__ = ("_asgi", "_chain", "_context", "_inner", "_rsgi", "_scheduler", "_wsgi")

    def __init__(
        self,
        inner: Any,
        protocol: Literal["asgi", "rsgi", "wsgi"],
        *,
        middlewares: "tuple[MiddlewareCallable, ...]",
        context: ExceptionDispatchContext,
        scheduler: "EventLoopPool",
    ) -> None:
        """Compile the root middleware chain around the mount's protocol endpoint.

        Args:
            inner: Mount runner the worker built for the mount. An ``_AsgiMountRunner`` is
                served through its ``AsgiRunner``; WSGI and RSGI mounts pass their ``WsgiAdapter``
                or ``RsgiAdapter``.
            protocol: Interface the mounted app speaks.
            middlewares: Root app Python middleware, outer to inner.
            context: Exception dispatch context of the root app.
            scheduler: Event loop pool that runs scheduled requests.
        """
        self._inner = inner
        self._context = context
        self._scheduler = scheduler
        if protocol == "wsgi":
            self._wsgi: WsgiAdapter = inner
            endpoint = self._wsgi_endpoint
        elif protocol == "rsgi":
            self._rsgi: RsgiAdapter = inner
            endpoint = self._rsgi_endpoint
        else:
            self._asgi: AsgiRunner = inner.runner if isinstance(inner, AsgiMountRunner) else inner
            endpoint = self._asgi_endpoint
        if context.before_send:
            base_endpoint = endpoint

            async def _endpoint_with_before_send(request: Request) -> Response:
                response = await base_endpoint(request)
                return cast("Response", await apply_before_send_async(response, request, context.before_send))

            final_endpoint: NextHandler = _endpoint_with_before_send
        else:
            final_endpoint = endpoint
        self._chain: NextHandler = compile_middleware_chain(middlewares, final_endpoint)

    @property
    def inner(self) -> Any:
        """Mount runner this wrapper serves."""
        return self._inner

    def spawn_batch(self, requests: Iterable[Request], *, loop: asyncio.AbstractEventLoop | None = None) -> None:
        """Schedule each request through the middleware chain and submit its response natively.

        Args:
            requests: Requests routed to this mount.
            loop: Event loop that runs the requests; ``None`` delegates to the scheduler.
        """
        coros = [self._serve(request, submit_response) for request in requests]
        if not coros:
            return
        if loop is None or (loop is self._scheduler.primary_loop and not loop.is_running()):
            self._scheduler.spawn_batch(coros)
            return
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:
            self._spawn_all(loop, coros)
        else:
            loop.call_soon_threadsafe(self._spawn_all, loop, coros)

    async def run_single(self, request: Request) -> Response:
        """Serve one request through the middleware chain and return the buffered response.

        Args:
            request: Request routed to this mount.

        Returns:
            The response root middleware returned, with any stream read into its body.

        Raises:
            RuntimeError: When the chain submitted no response.
        """
        submitted: list[Response] = []
        await self._serve(request, submitted.append, buffered=True)
        if not submitted:
            msg = f"Mount middleware submitted no response for request {request.request_id}"
            raise RuntimeError(msg)
        return submitted[-1]

    @staticmethod
    def _spawn_all(loop: asyncio.AbstractEventLoop, coros: list[Any]) -> None:
        """Start ``coros`` as tasks on ``loop``, retained until they finish."""
        for coro in coros:
            spawn_loop_task(loop, coro)

    async def _serve(
        self,
        request: Request,
        submit: Callable[[Any], None],
        *,
        buffered: bool = False,
    ) -> None:
        """Run ``request`` through the chain, submit the result, and close any stream middleware dropped."""
        async with mount_stream_scope(buffered=buffered):
            await run_worker_middleware_request(self._chain, request, self._context, submit)

    async def _asgi_endpoint(self, request: Request) -> Response:
        """Drive the ASGI app on an eager task and return its response."""
        return await drive_asgi_mount(self._asgi, request)

    async def _wsgi_endpoint(self, request: Request) -> Response:
        """Run the WSGI app on a worker-executor thread and return its response."""
        return await drive_wsgi_mount(self._wsgi, request)

    async def _rsgi_endpoint(self, request: Request) -> Response:
        """Return the app's last unary response or hand its live stream to root middleware."""
        return await drive_rsgi_mount(self._rsgi, request)


@contextlib.asynccontextmanager
async def mount_stream_scope(*, buffered: bool = False) -> AsyncGenerator["_StreamHolder"]:
    """Provide a per-request ``_StreamHolder`` and close any dropped stream on exit."""
    holder = _StreamHolder()
    holder.buffered = buffered
    token = _CURRENT_HOLDER.set(holder)
    try:
        yield holder
    finally:
        _CURRENT_HOLDER.reset(token)
        await holder.aclose_if_unconsumed()


async def drive_asgi_mount(runner: AsgiRunner, request: Request) -> Response:
    """Drive an ASGI mount on an eager task and return a response or streaming placeholder."""
    request.state["_vertebra_mount_matched"] = True
    pair = AsgiStreamChannel()
    pair.push_inbound_nowait({"type": "http.request", "body": request.body or b"", "more_body": False})
    task = _start_eager_task(_drive_app(runner.dispatch_app, runner._build_scope(request), pair))
    exit_seen = False
    responded = False
    stream: _AsgiBodyStream | None = None
    try:
        start = await pair.pop_outbound()
        if start["type"] == _APP_EXIT:
            exit_seen = True
            _raise_app_exit(start, "returned without sending 'http.response.start'")
        if start["type"] != "http.response.start":
            msg = f"Expected 'http.response.start', received {start['type']!r}"
            raise AsgiProtocolError(msg)
        status = int(start["status"])
        if not 100 <= status <= 599:
            msg = f"ASGI response status out of range: {status}"
            raise AsgiProtocolError(msg)
        headers = list(start.get("headers", ()))
        expects_trailers = bool(start.get("trailers"))
        message = await pair.pop_outbound()
        msg_type = message["type"]
        request_id = request.request_id
        if msg_type == "http.response.pathsend":
            response = Response.from_file(str(message["path"]), status=status, headers=headers, request_id=request_id)
        elif msg_type == _APP_EXIT:
            exit_seen = True
            _raise_app_exit(message, None)
            response = Response(status, b"", headers, request_id)
        elif msg_type in _BODY_MESSAGES and not expects_trailers and not message.get("more_body"):
            response = Response(status, _body_chunk(message), headers, request_id)
        else:
            if msg_type not in _BODY_MESSAGES and not (expects_trailers and msg_type == "http.response.trailers"):
                msg = f"Unsupported ASGI message {msg_type!r} for a mount response"
                raise AsgiProtocolError(msg)
            stream = _AsgiBodyStream(pair, task, message, expects_trailers=expects_trailers)
            holder = _CURRENT_HOLDER.get()
            placeholder = holder.hand_off(status, headers, stream, request_id) if holder is not None else None
            if placeholder is None:
                response = Response(status, await _join(stream), headers, request_id)
            else:
                response = placeholder
        responded = True
    finally:
        if stream is None:
            pair.close_inbound()
            if not responded and not task.done():
                task.cancel()
                await asyncio.wait((task,))
            task.add_done_callback(_consume_failure if exit_seen else _log_app_failure)
    return response


async def drive_wsgi_mount(adapter: WsgiAdapter, request: Request) -> Response:
    """Run a WSGI mount on a worker-executor thread and return a response or streaming placeholder."""
    request.state["_vertebra_mount_matched"] = True
    environ = request.wsgi_environ()
    adapter._apply_mount_prefix(environ)
    if adapter._inherit_state and request.state:
        inherited = {key: value for key, value in request.state.items() if key not in EXCLUDED_STATE_KEYS}
        if inherited:
            environ["vertebra.state"] = inherited
    loop = asyncio.get_running_loop()
    capture = WsgiMountCapture(DEFAULT_STREAM_HIGH_WATERMARK)
    thread = loop.run_in_executor(get_worker_executor(), capture.run, adapter.app, environ)
    thread.add_done_callback(_consume_failure)
    handed_off = False
    try:
        kind, payload = await capture.next_event()
        if kind == "error":
            raise payload
        request_id = request.request_id
        status, headers = capture.status, capture.headers
        if kind == "file":
            return Response.from_file(payload, status=status, headers=headers, request_id=request_id)
        if kind in {"unary", "end"}:
            return Response(status, payload, headers, request_id)
        stream = _MountBodyStream(capture, first=payload)
        holder = _CURRENT_HOLDER.get()
        placeholder = holder.hand_off(status, headers, stream, request_id) if holder is not None else None
        if placeholder is None:
            return Response(status, await _join(stream), headers, request_id)
        handed_off = True
        return placeholder
    finally:
        if not handed_off:
            capture.cancel()


class _RsgiScopeProxy:
    """Delegate RSGI scope attributes while exposing inherited request state."""

    __slots__ = ("_inner", "state")

    def __init__(self, inner: Any, state: dict[str, Any]) -> None:
        self._inner = inner
        self.state = state

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


async def drive_rsgi_mount(adapter: RsgiAdapter, request: Request) -> Response:
    """Drive an RSGI 2.0 mount and return a unary response or streaming placeholder."""
    request.state["_vertebra_mount_matched"] = True
    scope: Any = request.rsgi_scope(
        scheme=adapter._scheme,
        server=adapter._server,
        client=adapter._client,
        root_path=adapter._mount_prefix,
    )
    if adapter._inherit_state and request.state:
        inherited = {key: value for key, value in request.state.items() if key not in EXCLUDED_STATE_KEYS}
        if inherited:
            scope = _RsgiScopeProxy(scope, inherited)
    if adapter.is_sync:
        loop = asyncio.get_running_loop()
        sync_protocol = request.rsgi_sync_protocol()
        try:
            await loop.run_in_executor(get_worker_executor(), adapter._target, scope, sync_protocol)
        finally:
            sync_protocol.close()
        sync_response = sync_protocol.take_response()
        sync_response.request_id = request.request_id
        return sync_response
    protocol = RsgiMountProtocol(request.body or b"", capacity=DEFAULT_STREAM_HIGH_WATERMARK)
    task = _start_eager_task(_drive_rsgi(adapter._target, scope, protocol))
    task.add_done_callback(_consume_failure)
    stream = _MountBodyStream(protocol, task=task)
    handed_off = False
    try:
        kind, payload = await protocol.next_event()
        if kind == "error":
            raise payload
        response: Response = payload
        response.request_id = request.request_id
        if kind == "unary":
            return response
        holder = _CURRENT_HOLDER.get()
        placeholder = (
            holder.hand_off(response.status, response.headers, stream, request.request_id)
            if holder is not None
            else None
        )
        if placeholder is None:
            return Response(response.status, await _join(stream), response.headers, request.request_id)
        handed_off = True
        return placeholder
    finally:
        if not handed_off:
            await stream.aclose()


def wrap_mount_runners(
    mount_runners: list[tuple[str, Any, str]],
    *,
    middlewares: "tuple[MiddlewareCallable, ...]",
    context: ExceptionDispatchContext,
    scheduler: "EventLoopPool",
) -> list[tuple[str, Any, str]]:
    """Wrap a worker's ASGI, RSGI, and WSGI mount runners in the root app's Python middleware and hooks.

    ``Vertebra`` mounts keep their runner, which already runs the root middleware and hooks.

    Args:
        mount_runners: Top-level ``(prefix, runner, protocol)`` entries the worker built.
        middlewares: Root app Python middleware that runs under the server, outer to inner.
        context: Exception dispatch context of the root app.
        scheduler: Event loop pool that runs mount requests.

    Returns:
        ``mount_runners`` itself when neither ``middlewares`` nor ``context.before_send`` is set,
        otherwise a new list with eligible protocol mount runners wrapped in ``MiddlewareMountRunner``.
    """
    if not middlewares and not context.before_send:
        return mount_runners
    wrapped: list[tuple[str, Any, str]] = []
    for prefix, raw_runner, protocol in mount_runners:
        runner = raw_runner
        if protocol in _WRAPPED_PROTOCOLS:
            inherit_before_send = getattr(runner, "_inherit_before_send", True)
            effective_context = context if inherit_before_send else msgspec.structs.replace(context, before_send=())
            if middlewares or effective_context.before_send:
                runner = MiddlewareMountRunner(
                    runner,
                    cast('Literal["asgi", "rsgi", "wsgi"]', protocol),
                    middlewares=middlewares,
                    context=effective_context,
                    scheduler=scheduler,
                )
        wrapped.append((prefix, runner, protocol))
    return wrapped


class _StreamHolder:
    """Per-request record of the streams endpoint calls create.

    A stream counts as consumed once a consumer takes its iterator with ``aiter()``; that
    consumer then owns closing it. ``aclose_if_unconsumed`` closes every stream no consumer took,
    which happens when root middleware replaced the streamed response or raised.
    """

    __slots__ = ("_streams", "buffered")

    def __init__(self) -> None:
        self._streams: list[_TrackedStream] = []
        self.buffered = False

    def register(self, body_iter: AsyncIterable[bytes]) -> AsyncIterable[bytes]:
        """Record ``body_iter`` and return the iterable to hand to the response.

        Args:
            body_iter: Stream an endpoint call created.

        Returns:
            Iterable that marks the stream consumed when a consumer takes its iterator.
        """
        tracked = _TrackedStream(body_iter)
        self._streams.append(tracked)
        return tracked

    def hand_off(
        self,
        status: int,
        headers: list[tuple[str, str]] | list[tuple[bytes, bytes]],
        stream: _BodyStream,
        request_id: int,
    ) -> Response | None:
        """Register ``stream`` for the dispatcher to send after middleware and return its placeholder.

        Args:
            status: Status code of the streamed response.
            headers: Header pairs of the streamed response.
            stream: Body stream an endpoint call created.
            request_id: Id of the request the response answers.

        Returns:
            An empty-body placeholder ``Response``, or ``None`` when the request is buffered or
            runs outside the worker middleware dispatcher, so the caller reads ``stream`` whole.
        """
        pending = PendingStream.current()
        if self.buffered or pending is None:
            return None
        placeholder = Response(status, b"", headers, request_id)
        return pending.mark(
            (status, list(placeholder.headers), self.register(stream)),
            placeholder,
            status_code=status,
        )

    async def aclose_if_unconsumed(self) -> None:
        """Close each recorded stream no consumer took, once."""
        streams = self._streams
        self._streams = []
        for tracked in streams:
            if tracked.started:
                continue
            aclose = getattr(tracked.inner, "aclose", None)
            if aclose is None:
                continue
            try:
                await aclose()
            except Exception:
                _logger.exception("Closing a dropped mount stream failed")


class _TrackedStream:
    """Async iterable that records when a consumer takes the wrapped stream's iterator."""

    __slots__ = ("inner", "started")

    def __init__(self, inner: AsyncIterable[bytes]) -> None:
        self.inner = inner
        self.started = False

    def __aiter__(self) -> AsyncIterator[bytes]:
        self.started = True
        return aiter(self.inner)

    @property
    def trailers(self) -> Any:
        """Trailer pairs of the wrapped stream, or ``None`` when it has none."""
        return getattr(self.inner, "trailers", None)


class _AsgiBodyStream:
    """Async iterator over the body messages an ASGI app sends through its queue pair.

    It yields each body chunk, collects ``http.response.trailers`` pairs into ``trailers``,
    and ends once the body is complete and every expected trailer arrived. Closing it before
    the end pushes ``http.disconnect`` to the app and cancels the app task.

    Attributes:
        trailers: Trailer pairs the app sent, complete once iteration ends.
    """

    __slots__ = ("_body_open", "_closed", "_exit_seen", "_pair", "_pending", "_task", "_trailers_open", "trailers")

    def __init__(
        self,
        pair: AsgiStreamChannel,
        task: "asyncio.Task[None]",
        first: dict[str, Any],
        *,
        expects_trailers: bool,
    ) -> None:
        self._pair = pair
        self._task = task
        self._pending: dict[str, Any] | None = first
        self._body_open = True
        self._trailers_open = expects_trailers
        self._exit_seen = False
        self._closed = False
        self.trailers: list[tuple[bytes, bytes]] = []

    def __aiter__(self) -> "_AsgiBodyStream":
        return self

    async def __anext__(self) -> bytes:
        while self._body_open or self._trailers_open:
            message = self._pending
            if message is None:
                message = await self._pair.pop_outbound()
            else:
                self._pending = None
            chunk = self._read(message)
            if chunk:
                return chunk
        await self._finish(cancel=False)
        raise StopAsyncIteration

    async def aclose(self) -> None:
        """Release the app: push ``http.disconnect`` and cancel it when it is still running."""
        await self._finish(cancel=True)

    def _read(self, message: dict[str, Any]) -> bytes:
        """Apply one outbound message and return the body bytes it carries.

        Raises:
            Exception: The exception the app raised, when ``message`` is its exit.
            AsgiProtocolError: When ``message`` is not a body, trailers, or exit message.
        """
        msg_type = message["type"]
        if msg_type in _BODY_MESSAGES:
            self._body_open = bool(message.get("more_body"))
            return _body_chunk(message)
        if msg_type == "http.response.trailers":
            self.trailers.extend(
                (
                    key if isinstance(key, bytes) else str(key).encode("latin-1"),
                    value if isinstance(value, bytes) else str(value).encode("latin-1"),
                )
                for key, value in message.get("headers", ())
            )
            self._trailers_open = bool(message.get("more_trailers"))
            return b""
        if msg_type == _APP_EXIT:
            self._exit_seen = True
            self._body_open = False
            self._trailers_open = False
            _raise_app_exit(message, None)
            return b""
        msg = f"Unsupported ASGI message {msg_type!r} in a streamed mount response"
        raise AsgiProtocolError(msg)

    async def _finish(self, *, cancel: bool) -> None:
        """Push ``http.disconnect``, cancel a running app when ``cancel`` is set, and watch its outcome once."""
        if self._closed:
            return
        self._closed = True
        task = self._task
        self._pair.close_inbound()
        if cancel and not task.done():
            task.cancel()
            await asyncio.wait((task,))
        task.add_done_callback(_consume_failure if self._exit_seen else _log_app_failure)


class _MountBodyStream:
    """Read native mount events and release the producer when middleware drops the body."""

    __slots__ = ("_closed", "_first", "_source", "_task")

    def __init__(
        self,
        source: WsgiMountCapture | RsgiMountProtocol,
        *,
        first: bytes | None = None,
        task: asyncio.Task[None] | None = None,
    ) -> None:
        self._source = source
        self._first = first
        self._task = task
        self._closed = False

    def __aiter__(self) -> "_MountBodyStream":
        return self

    async def __anext__(self) -> bytes:
        if self._closed:
            raise StopAsyncIteration
        if self._first is not None:
            first, self._first = self._first, None
            return first
        kind, payload = await self._source.next_event()
        if kind == "chunk":
            return cast("bytes", payload)
        await self.aclose()
        if kind == "error":
            raise payload
        raise StopAsyncIteration

    async def aclose(self) -> None:
        """Stop a blocked producer and resolve RSGI disconnect listeners before awaiting cleanup."""
        if self._closed:
            return
        self._closed = True
        if isinstance(self._source, WsgiMountCapture):
            self._source.cancel()
            return
        task = self._task
        if task is not None and not task.done():
            task.cancel()
        self._source.close()
        if task is not None and not task.done():
            await asyncio.wait((task,))


async def _drive_app(app: Callable[..., Any], scope: Any, pair: AsgiStreamChannel) -> None:
    """Run the ASGI app, then send an exit message carrying any exception it raised.

    The app's ``send`` waits once the outbound queue reaches the pair's high watermark and
    resumes when the consumer drains it to the low watermark.
    """

    async def send(message: dict[str, Any]) -> None:
        await pair.send(message)
        await pair.wait_until_send_resumed()

    try:
        await app(scope, pair.receive, send)
    except asyncio.CancelledError:
        if not pair.closed:
            await pair.send({"type": _APP_EXIT, "error": AsgiProtocolError("ASGI application was cancelled")})
        raise
    except BaseException as exc:
        if not pair.closed:
            await pair.send({"type": _APP_EXIT, "error": exc})
        raise
    if not pair.closed:
        await pair.send({"type": _APP_EXIT, "error": None})


async def _drive_rsgi(target: Callable[..., Any], scope: Any, protocol: RsgiMountProtocol) -> None:
    """Publish completion after every queued chunk, including application failures."""
    try:
        result = target(scope, protocol)
        if inspect.isawaitable(result):
            await result
    except asyncio.CancelledError:
        protocol.signal_exit(RuntimeError("RSGI application was cancelled mid-stream"))
        raise
    except BaseException as exc:
        protocol.signal_exit(exc)
        raise
    else:
        protocol.signal_exit()


def _start_eager_task(coro: Coroutine[Any, Any, None]) -> "asyncio.Task[None]":
    """Start ``coro`` eagerly on the running loop, retained in the loop's task set until it finishes."""
    loop = asyncio.get_running_loop()
    task: asyncio.Task[None] = asyncio.Task(coro, loop=loop, eager_start=True)
    if not task.done():
        task_set = get_loop_task_set(loop)
        task_set.add(task)
        task.add_done_callback(task_set.discard)
    return task


async def _join(stream: _BodyStream) -> bytes:
    """Read the whole of ``stream``, close it, and return its bytes."""
    try:
        return b"".join([chunk async for chunk in stream])
    finally:
        await stream.aclose()


def _body_chunk(message: dict[str, Any]) -> bytes:
    """Return the body bytes of an ``http.response.body``, ``zerocopysend``, or ``sse`` message."""
    msg_type = message["type"]
    if msg_type == "http.response.sse":
        return encode_sse_message(message)
    chunk = message.get("body" if msg_type == "http.response.body" else "buffer") or b""
    return chunk if type(chunk) is bytes else bytes(chunk)


def _raise_app_exit(message: dict[str, Any], protocol_error: str | None) -> None:
    """Re-raise the app's exception from an exit message, or a protocol error when one is given.

    Raises:
        Exception: The exception the app raised.
        AsgiProtocolError: When the app exited cleanly and ``protocol_error`` is set.
    """
    error = message["error"]
    if error is not None:
        raise error
    if protocol_error is not None:
        msg = f"ASGI application {protocol_error}"
        raise AsgiProtocolError(msg)


def _consume_failure(future: "asyncio.Future[None]") -> None:
    """Retrieve the exception of an app task or WSGI thread whose failure was already raised or logged."""
    if not future.cancelled():
        future.exception()


def _log_app_failure(task: "asyncio.Task[None]") -> None:
    """Log an exception the app raised after its mount response was returned."""
    if task.cancelled():
        return
    error = task.exception()
    if error is not None:
        _logger.error("ASGI application raised after its mount response was returned", exc_info=error)
