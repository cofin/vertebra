"""Root Python middleware around protocol mounts served by the worker."""

import asyncio
import contextvars
import inspect
import logging
from collections.abc import AsyncIterable, AsyncIterator, Callable, Coroutine, Iterable
from typing import TYPE_CHECKING, Any, Literal, cast

from vertebra._vertebra import Request, Response, WsgiFileWrapper, submit_response
from vertebra.framework.middleware._pipeline import compile_middleware_chain
from vertebra.server._asgi._queues import (
    DEFAULT_STREAM_HIGH_WATERMARK,
    AsgiProtocolError,
    AsgiStreamQueuePair,
    _encode_sse_message,
)
from vertebra.server._asgi._runner import AsgiRunner
from vertebra.server._dispatch import _WORKER_MW_SPECIAL, _run_worker_middleware_request
from vertebra.server._exception_policy import ExceptionDispatchContext
from vertebra.server._loops import get_loop_task_set, spawn_loop_task
from vertebra.server._mounts import _AsgiMountRunner
from vertebra.server._responses import get_worker_executor
from vertebra.server._rsgi._adapter import RsgiAdapter
from vertebra.server._wsgi._adapter import WsgiAdapter, WsgiError

if TYPE_CHECKING:
    from vertebra.framework.middleware._types import MiddlewareCallable, NextHandler
    from vertebra.server._loops import EventLoopPool

__all__ = ("MiddlewareMountRunner", "wrap_mount_runners")

_logger = logging.getLogger(__name__)

_APP_EXIT = "vertebra.app.exit"
_BODY_MESSAGES = frozenset({"http.response.body", "http.response.zerocopysend", "http.response.sse"})
_CURRENT_HOLDER: contextvars.ContextVar["_StreamHolder"] = contextvars.ContextVar("_vertebra_mount_stream_holder")
_WRAPPED_PROTOCOLS = frozenset({"asgi", "rsgi", "wsgi"})

type _BodyStream = _AsgiBodyStream | _RsgiBodyStream | _WsgiBodyStream


class MiddlewareMountRunner:
    """Run the root app's Python middleware around requests to a protocol mount.

    The middleware chain is compiled once around a protocol endpoint that drives the mounted
    app and returns a native ``Response``, so middleware can read and change its status and headers.
    WSGI mounts run on the worker executor, RSGI mounts run against a Python protocol shim, and
    every other protocol is served as ASGI.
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
            self._asgi: AsgiRunner = inner.runner if isinstance(inner, _AsgiMountRunner) else inner
            endpoint = self._asgi_endpoint
        self._chain: NextHandler = compile_middleware_chain(middlewares, endpoint)

    @property
    def inner(self) -> Any:
        """Mount runner this wrapper serves."""
        return self._inner

    def spawn_batch(self, requests: Iterable[Request], *, loop: asyncio.AbstractEventLoop | None = None) -> None:
        """Schedule each request through the middleware chain and submit its response natively.

        Args:
            requests: Requests routed to this mount.
            loop: Event loop that runs the requests; ``None`` takes the scheduler's next loop.
        """
        coros = [self._serve(request, submit_response) for request in requests]
        if not coros:
            return
        target = loop if loop is not None else self._scheduler.next_loop()
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is target:
            self._spawn_all(target, coros)
        else:
            target.call_soon_threadsafe(self._spawn_all, target, coros)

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
        holder = _StreamHolder()
        holder.buffered = buffered
        token = _CURRENT_HOLDER.set(holder)
        try:
            await _run_worker_middleware_request(self._chain, request, self._context, submit)
        finally:
            _CURRENT_HOLDER.reset(token)
            await holder.aclose_if_unconsumed()

    async def _asgi_endpoint(self, request: Request) -> Response:
        """Drive the ASGI app on an eager task and return its response.

        A unary body returns as a plain ``Response``. A body sent over several messages, or one
        followed by trailers, returns a streaming placeholder whose stream the dispatcher sends
        after middleware; buffered requests read the whole stream into the returned ``Response``.

        When the endpoint ends before the stream exists, by an error or by middleware
        cancelling it, it cancels the app task and waits for it to finish.

        Raises:
            AsgiProtocolError: When the app returns without starting a response, starts one
                with a status outside 100-599, or sends a message this endpoint does not serve.
            OSError: When a ``pathsend`` file cannot be read.
        """
        request.state["_vertebra_mount_matched"] = True
        runner = self._asgi
        pair = AsgiStreamQueuePair()
        await pair.push_inbound({"type": "http.request", "body": request.body or b"", "more_body": False})
        task = _start_eager_task(_drive_app(runner.dispatch_app, runner._build_scope(request), pair))
        exit_seen = False
        responded = False
        stream: _AsgiBodyStream | None = None
        try:
            start = await pair.pop_outbound()
            if start["type"] == _APP_EXIT:
                exit_seen = True
                _raise_app_exit(start, "returned without sending 'http.response.start'")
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
                response = Response.from_file(
                    str(message["path"]), status=status, headers=headers, request_id=request_id
                )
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
                placeholder = _CURRENT_HOLDER.get().hand_off(status, headers, stream, request_id)
                if placeholder is None:
                    response = Response(status, await _join(stream), headers, request_id)
                else:
                    response = placeholder
            responded = True
        finally:
            if stream is None:
                if not responded and not task.done():
                    task.cancel()
                    await asyncio.wait((task,))
                pair.receive_queue.put_nowait({"type": "http.disconnect"})
                task.add_done_callback(_consume_failure if exit_seen else _log_app_failure)
        return response

    async def _wsgi_endpoint(self, request: Request) -> Response:
        """Run the WSGI app on a worker-executor thread and return its response.

        The endpoint waits for the first body bytes or for the app to finish. A finished app
        returns a plain ``Response``, or a file response when its body is a
        ``wsgi.file_wrapper`` over a disk file; otherwise it returns a streaming placeholder
        whose bounded stream the dispatcher sends after middleware. Buffered requests read the
        stream while the app runs.

        Raises:
            WsgiError: When the app breaks PEP 3333 by skipping ``start_response``, passes a
                status outside 100-599, or raises a ``BaseException`` that is not an ``Exception``.
            Exception: The exception the app raised before its first body bytes.
            OSError: When the wrapped file cannot be read.
        """
        request.state["_vertebra_mount_matched"] = True
        adapter = self._wsgi
        environ = request.wsgi_environ()
        adapter._apply_mount_prefix(environ)
        loop = asyncio.get_running_loop()
        call = _WsgiCall(loop)
        thread = loop.run_in_executor(get_worker_executor(), call.run, adapter.app, environ)
        thread.add_done_callback(_consume_failure)
        handed_off = False
        try:
            first = await call.queue.get()
            request_id = request.request_id
            if isinstance(first, _WsgiEnd):
                if first.error is not None:
                    raise first.error
                if first.path is not None:
                    return Response.from_file(
                        first.path, status=call.status, headers=call.headers, request_id=request_id
                    )
                return Response(call.status, first.body, call.headers, request_id)
            stream = _WsgiBodyStream(call, first)
            placeholder = (
                None if thread.done() else _CURRENT_HOLDER.get().hand_off(call.status, call.headers, stream, request_id)
            )
            if placeholder is None:
                return Response(call.status, await _join(stream), call.headers, request_id)
            handed_off = True
            return placeholder
        finally:
            if not handed_off:
                call.close()

    async def _rsgi_endpoint(self, request: Request) -> Response:
        """Run the RSGI app against a protocol shim on an eager task and return its response.

        The endpoint waits for the app to finish or to start a stream. A finished app's last
        ``response_*`` call sets the response, and a file call returns a file response. A
        started stream returns a streaming placeholder whose bounded stream the dispatcher sends
        after middleware; buffered requests read the stream while the app runs.

        When the endpoint ends before the app does without handing off a stream, it cancels the
        app task and waits for it to finish. ``client_disconnect()`` resolves once the endpoint
        is done, or once a handed-off stream closes.

        Raises:
            RuntimeError: When the app returns without calling a ``response_*`` method.
            ValueError: When the response status is outside 100-599.
            Exception: The exception the app raised before sending any stream bytes.
        """
        request.state["_vertebra_mount_matched"] = True
        adapter = self._rsgi
        shim = _RsgiHttpShim(request)
        scope = request.rsgi_scope(
            scheme=adapter._scheme,
            server=adapter._server,
            client=adapter._client,
            root_path=adapter._mount_prefix,
        )
        task = _start_eager_task(_drive_rsgi(adapter._target, scope, shim))
        handed_off = False
        stream: _RsgiBodyStream | None = None
        try:
            if not task.done():
                await asyncio.wait((task, shim.stream_started), return_when=asyncio.FIRST_COMPLETED)
            stream = shim.stream
            request_id = request.request_id
            if stream is None or (
                task.done() and not stream.sent and not task.cancelled() and task.exception() is not None
            ):
                task.result()
                return shim.build(request_id)
            stream.attach(task)
            status = shim.status
            if not 100 <= status <= 599:
                msg = f"RSGI response status out of range: {status}"
                raise ValueError(msg)
            placeholder = _CURRENT_HOLDER.get().hand_off(status, shim.headers, stream, request_id)
            if placeholder is None:
                return Response(status, await _join(stream), shim.headers, request_id)
            handed_off = True
            return placeholder
        finally:
            if not handed_off:
                shim.notify_disconnect()
                if stream is not None:
                    await stream.aclose()
                if not task.done():
                    task.cancel()
                    await asyncio.wait((task,))


def wrap_mount_runners(
    mount_runners: list[tuple[str, Any, str]],
    *,
    middlewares: "tuple[MiddlewareCallable, ...]",
    context: ExceptionDispatchContext,
    scheduler: "EventLoopPool",
) -> list[tuple[str, Any, str]]:
    """Wrap a worker's ASGI, RSGI, and WSGI mount runners in the root app's Python middleware.

    ``Vertebra`` mounts keep their runner, which already runs the root middleware.

    Args:
        mount_runners: Top-level ``(prefix, runner, protocol)`` entries the worker built.
        middlewares: Root app Python middleware that runs under the server, outer to inner.
        context: Exception dispatch context of the root app.
        scheduler: Event loop pool that runs mount requests.

    Returns:
        ``mount_runners`` itself when ``middlewares`` is empty, otherwise a new list with each
        protocol mount runner wrapped in a ``MiddlewareMountRunner``.
    """
    if not middlewares:
        return mount_runners
    wrapped: list[tuple[str, Any, str]] = []
    for prefix, runner, protocol in mount_runners:
        if protocol in _WRAPPED_PROTOCOLS:
            runner = MiddlewareMountRunner(
                runner,
                cast('Literal["asgi", "rsgi", "wsgi"]', protocol),
                middlewares=middlewares,
                context=context,
                scheduler=scheduler,
            )
        wrapped.append((prefix, runner, protocol))
    return wrapped


class _RsgiHttpShim:
    """RSGI 1.6 HTTP protocol over a request, recording the response the app sets.

    Each ``response_*`` call replaces the response recorded before it, and
    ``response_stream`` starts a stream that ends the response. File calls read the file
    during the call, as the native protocol does, so a read error reaches the app.

    Attributes:
        status: Status code of the recorded response.
        headers: Header pairs of the recorded response.
        body: Body bytes of a unary response.
        file: Response read from the file of a file call, ``None`` for a unary one.
        started: Whether the app called a ``response_*`` method.
        stream: Stream ``response_stream`` started, ``None`` until it is called.
        stream_started: Resolved once ``response_stream`` is called.
    """

    __slots__ = (
        "_body",
        "_gone",
        "body",
        "file",
        "headers",
        "started",
        "status",
        "stream",
        "stream_started",
    )

    def __init__(self, request: Request) -> None:
        self._body = request.body or b""
        self._gone = asyncio.Event()
        self.status = 200
        self.headers: list[tuple[str, str]] = []
        self.body = b""
        self.file: Response | None = None
        self.started = False
        self.stream: _RsgiBodyStream | None = None
        self.stream_started: asyncio.Future[None] = asyncio.get_running_loop().create_future()

    async def __call__(self) -> bytes:
        """Return the whole request body."""
        return self._body

    async def __aiter__(self) -> AsyncIterator[bytes]:
        """Yield the request body as one chunk."""
        yield self._body

    async def client_disconnect(self) -> None:
        """Wait until the endpoint marks the client gone."""
        await self._gone.wait()

    def notify_disconnect(self) -> None:
        """Mark the client gone, resolving ``client_disconnect()`` waiters."""
        self._gone.set()

    def response_empty(self, status: int, headers: list[tuple[str, str]]) -> None:
        """Record an empty-body response."""
        self._record(status, headers, b"")

    def response_str(self, status: int, headers: list[tuple[str, str]], body: str) -> None:
        """Record a response whose body is ``body`` encoded as UTF-8."""
        self._record(status, headers, body.encode())

    def response_bytes(self, status: int, headers: list[tuple[str, str]], body: Any) -> None:
        """Record a response whose body is the bytes of buffer ``body``."""
        self._record(status, headers, bytes(body))

    def response_file(self, status: int, headers: list[tuple[str, str]], file: str) -> None:
        """Record a response that sends the whole of ``file``.

        Raises:
            OSError: When ``file`` cannot be read.
        """
        self._record(status, headers, b"", Response.from_file(file, status=status, headers=headers))

    def response_file_range(
        self,
        status: int,
        headers: list[tuple[str, str]],
        file: str,
        start: int,
        end: int,
    ) -> None:
        """Record a response that sends bytes ``[start, end)`` of ``file``.

        Raises:
            ValueError: When ``start`` is not less than ``end``.
            OSError: When the range of ``file`` cannot be read.
        """
        if start >= end:
            msg = "Invalid file range: start must be less than end"
            raise ValueError(msg)
        try:
            response = Response.from_file(file, status=status, headers=headers, offset=start, length=end - start)
        except OSError as exc:
            detail = str(exc).removeprefix(f"failed to read file {file}: ")
            msg = f"failed to read range from {file}: {detail}"
            raise OSError(msg) from None
        self._record(status, headers, b"", response)

    def response_stream(self, status: int, headers: list[tuple[str, str]]) -> "_RsgiTransportShim":
        """Start a streaming response and return the transport the app sends its body through.

        Returns:
            Transport whose sends wait while the stream's queue is full.
        """
        self._record(status, headers, b"")
        stream = _RsgiBodyStream(self)
        self.stream = stream
        if not self.stream_started.done():
            self.stream_started.set_result(None)
        return _RsgiTransportShim(stream)

    def build(self, request_id: int) -> Response:
        """Return the recorded response as a native ``Response``.

        Raises:
            RuntimeError: When the app called no ``response_*`` method.
            ValueError: When the status is outside 100-599.
        """
        if not self.started:
            msg = "RSGI application returned without sending a response"
            raise RuntimeError(msg)
        status = self.status
        if not 100 <= status <= 599:
            msg = f"RSGI response status out of range: {status}"
            raise ValueError(msg)
        response = self.file
        if response is None:
            return Response(status, self.body, self.headers, request_id)
        response.request_id = request_id
        return response

    def _record(
        self,
        status: int,
        headers: list[tuple[str, str]],
        body: bytes,
        file: Response | None = None,
    ) -> None:
        """Replace the recorded response."""
        self.started = True
        self.status = status
        self.headers = list(headers)
        self.body = body
        self.file = file


class _RsgiTransportShim:
    """RSGI stream transport that puts each body chunk on a bounded stream queue."""

    __slots__ = ("_stream",)

    def __init__(self, stream: "_RsgiBodyStream") -> None:
        self._stream = stream

    async def send_bytes(self, data: bytes) -> None:
        """Queue ``data``, waiting while the queue is full.

        Raises:
            ConnectionResetError: When the stream is closed.
        """
        await self._stream.put(bytes(data))

    async def send_str(self, data: str) -> None:
        """Queue ``data`` encoded as UTF-8, waiting while the queue is full.

        Raises:
            ConnectionResetError: When the stream is closed.
        """
        await self._stream.put(data.encode())


class _RsgiEnd:
    """End marker of an RSGI stream, carrying the exception the app raised."""

    __slots__ = ("error",)

    def __init__(self, error: BaseException | None) -> None:
        self.error = error


class _RsgiBodyStream:
    """Async iterator over the body chunks an RSGI app sends through its transport.

    Chunks wait on a queue bounded at the stream high watermark. Once the app task ends, its
    end marker follows the chunks already queued, so iteration yields every chunk and then
    stops, or raises the app's exception. ``aclose`` is idempotent: it marks the stream
    closed, resolves ``client_disconnect()``, drains the queue, and cancels a running app.

    Attributes:
        queue: Body chunks and the end marker.
        closed: Set once the stream closes; later sends raise ``ConnectionResetError``.
        sent: Whether the app queued body bytes.
    """

    __slots__ = ("_done", "_end", "_shim", "_task", "closed", "queue", "sent")

    def __init__(self, shim: _RsgiHttpShim) -> None:
        self._shim = shim
        self._task: asyncio.Task[None] | None = None
        self._end: _RsgiEnd | None = None
        self._done = False
        self.queue: asyncio.Queue[bytes | _RsgiEnd] = asyncio.Queue(maxsize=DEFAULT_STREAM_HIGH_WATERMARK)
        self.closed = False
        self.sent = False

    def __aiter__(self) -> "_RsgiBodyStream":
        return self

    async def __anext__(self) -> bytes:
        if self._done:
            raise StopAsyncIteration
        item = await self.queue.get()
        end = self._end
        if end is not None:
            self._end = None
            self.queue.put_nowait(end)
        if not isinstance(item, _RsgiEnd):
            return item
        self._done = True
        if item.error is not None:
            raise item.error
        raise StopAsyncIteration

    def attach(self, task: "asyncio.Task[None]") -> None:
        """Bind the app task whose end closes the stream.

        Args:
            task: Task running the RSGI app.
        """
        self._task = task
        task.add_done_callback(self._on_app_done)

    async def put(self, chunk: bytes) -> None:
        """Queue non-empty ``chunk``, waiting while the queue is full.

        Raises:
            ConnectionResetError: When the stream is closed.
        """
        if self.closed:
            msg = "stream closed by peer"
            raise ConnectionResetError(msg)
        if chunk:
            self.sent = True
            await self.queue.put(chunk)

    async def aclose(self) -> None:
        """Close the stream, resolve ``client_disconnect()``, and cancel a running app."""
        if self.closed:
            return
        self.closed = True
        self._done = True
        self._shim.notify_disconnect()
        queue = self.queue
        while not queue.empty():
            queue.get_nowait()
        task = self._task
        if task is not None and not task.done():
            task.cancel()
            await asyncio.wait((task,))

    def _on_app_done(self, task: "asyncio.Task[None]") -> None:
        """Queue the end marker after the chunks already queued, or log an error no consumer sees."""
        cancelled = task.cancelled()
        error = None if cancelled else task.exception()
        if self.closed:
            if error is not None and not isinstance(error, ConnectionResetError):
                _logger.error("RSGI application raised after its mount stream closed", exc_info=error)
            return
        if cancelled:
            error = RuntimeError("RSGI application was cancelled mid-stream")
        end = _RsgiEnd(error)
        try:
            self.queue.put_nowait(end)
        except asyncio.QueueFull:
            self._end = end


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
        headers: list[tuple[str, str]],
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
        special = _WORKER_MW_SPECIAL.get()
        if self.buffered or special is None:
            return None
        placeholder = Response(status, b"", headers, request_id)
        special.append((placeholder, (status, list(placeholder.headers), self.register(stream)), status))
        return placeholder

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
        pair: AsgiStreamQueuePair,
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
        self._pair.receive_queue.put_nowait({"type": "http.disconnect"})
        if cancel and not task.done():
            task.cancel()
            await asyncio.wait((task,))
        task.add_done_callback(_consume_failure if self._exit_seen else _log_app_failure)


class _ClientGone(Exception):
    """Raised on the WSGI thread when it would put an event after its stream closed."""


class _WsgiEnd:
    """Last event of a WSGI call: the body bytes still unsent, the file to send, and any app exception."""

    __slots__ = ("body", "error", "path")

    def __init__(self, body: bytes, error: Exception | None, path: str | None = None) -> None:
        self.body = body
        self.error = error
        self.path = path


class _WsgiCall:
    """One WSGI app call on a worker-executor thread feeding a bounded queue on the event loop.

    The thread puts each non-empty body chunk on ``queue`` and ends with a ``_WsgiEnd``. A list
    or tuple body arrives whole in the ``_WsgiEnd``, and a ``wsgi.file_wrapper`` over a disk
    file returned before any ``write()`` bytes arrives as the file's path. Headers count as sent
    once the first body chunk is put, so ``status`` and ``headers`` no longer change once a
    chunk is on the queue.

    Attributes:
        queue: Body chunks and the end event, bounded at the stream high watermark.
        status: Status code from ``start_response``, ``0`` until it is called.
        headers: Response headers from ``start_response``.
        headers_sent: Whether body bytes were put on the queue.
        closed: Set once the consumer closes the stream; the thread stops before its next put.
    """

    __slots__ = ("_loop", "closed", "headers", "headers_sent", "queue", "status")

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self.queue: asyncio.Queue[bytes | _WsgiEnd] = asyncio.Queue(maxsize=DEFAULT_STREAM_HIGH_WATERMARK)
        self.status = 0
        self.headers: list[tuple[str, str]] = []
        self.headers_sent = False
        self.closed = False

    def run(self, app: Callable[..., Iterable[bytes]], environ: Any) -> None:
        """Run ``app`` on the calling thread, put its body and end event, and close its iterable.

        Args:
            app: PEP 3333 application.
            environ: WSGI environ of the request.

        Raises:
            BaseException: The exception the app raised, after its end event was put on the
                queue; one that is not an ``Exception`` reaches the queue as a ``WsgiError``.
        """
        result: Any = None
        tail = b""
        path: str | None = None
        try:
            try:
                result = app(environ, self.start_response)
                if isinstance(result, list | tuple):
                    tail = b"".join([bytes(chunk) for chunk in result])
                elif isinstance(result, WsgiFileWrapper) and result.path and self.status and not self.headers_sent:
                    path = result.path
                else:
                    for chunk in result:
                        if not self.status:
                            msg = "WSGI application yielded body bytes before calling start_response"
                            raise WsgiError(msg)
                        self.write(chunk)
                if not self.status:
                    msg = "WSGI application returned without calling start_response"
                    raise WsgiError(msg)
            finally:
                close = getattr(result, "close", None)
                if callable(close):
                    close()
        except _ClientGone:
            return
        except Exception as exc:
            self._end(_WsgiEnd(b"", exc))
            raise
        except BaseException as exc:
            msg = f"WSGI application raised {type(exc).__name__}"
            error = WsgiError(msg)
            error.__cause__ = exc
            self._end(_WsgiEnd(b"", error))
            raise
        self._end(_WsgiEnd(tail, None, path))

    def start_response(
        self,
        status: str,
        headers: list[tuple[str, str]],
        exc_info: tuple[type[BaseException] | None, BaseException | None, Any] | None = None,
    ) -> Callable[[bytes], None]:
        """Record the status and headers, replacing them on an ``exc_info`` call before any body bytes.

        Args:
            status: Status line such as ``"200 OK"``.
            headers: Response header pairs.
            exc_info: Exception triple of an error response.

        Returns:
            The ``write`` callable.

        Raises:
            BaseException: The ``exc_info`` exception, when body bytes were already sent.
            WsgiError: When called again without ``exc_info`` or with an invalid status.
        """
        if exc_info is not None:
            error = exc_info[1]
            if self.headers_sent and error is not None:
                raise error.with_traceback(exc_info[2])
        elif self.status:
            msg = "start_response called a second time without exc_info"
            raise WsgiError(msg)
        try:
            code = int(status.split(" ", 1)[0])
        except ValueError as exc:
            msg = f"Invalid WSGI status string: {status!r}"
            raise WsgiError(msg) from exc
        if not 100 <= code <= 599:
            msg = f"WSGI status code out of range: {code}"
            raise WsgiError(msg)
        self.status = code
        self.headers = [(str(key).lower(), str(value)) for key, value in headers]
        return self.write

    def write(self, data: bytes) -> None:
        """Put non-empty ``data`` on the queue, marking the headers sent.

        Args:
            data: Body bytes.
        """
        if data:
            self.headers_sent = True
            self._put(bytes(data))

    def close(self) -> None:
        """Set ``closed`` and drain the queue, so a put blocked on a full queue completes."""
        self.closed = True
        queue = self.queue
        while not queue.empty():
            queue.get_nowait()

    def _put(self, item: "bytes | _WsgiEnd") -> None:
        """Put ``item`` from the thread, blocking while the queue is full.

        Raises:
            _ClientGone: When the stream is closed.
        """
        if self.closed:
            raise _ClientGone
        asyncio.run_coroutine_threadsafe(self._put_on_loop(item), self._loop).result()

    async def _put_on_loop(self, item: "bytes | _WsgiEnd") -> None:
        """Put ``item`` unless the stream closed after the thread checked.

        Raises:
            _ClientGone: When the stream is closed.
        """
        if self.closed:
            raise _ClientGone
        await self.queue.put(item)

    def _end(self, end: _WsgiEnd) -> None:
        """Put the end event, logging an app error no consumer will see once the stream closed."""
        try:
            self._put(end)
        except _ClientGone:
            if end.error is not None:
                _logger.error("WSGI application raised after its mount stream closed", exc_info=end.error)


class _WsgiBodyStream:
    """Async iterator over the body chunks a ``_WsgiCall`` puts on its queue.

    It yields the first chunk, then each queued chunk, then the end event's bytes, and raises
    the app's exception when the end event carries one. ``aclose`` is idempotent and closes the
    call, so the thread stops before its next put.
    """

    __slots__ = ("_call", "_done", "_pending")

    def __init__(self, call: _WsgiCall, first: bytes) -> None:
        self._call = call
        self._pending: bytes | None = first
        self._done = False

    def __aiter__(self) -> "_WsgiBodyStream":
        return self

    async def __anext__(self) -> bytes:
        pending = self._pending
        if pending is not None:
            self._pending = None
            return pending
        if self._done:
            raise StopAsyncIteration
        item = await self._call.queue.get()
        if not isinstance(item, _WsgiEnd):
            return item
        self._done = True
        if item.error is not None:
            raise item.error
        if item.body:
            return item.body
        raise StopAsyncIteration

    async def aclose(self) -> None:
        """Stop iteration and close the call."""
        self._done = True
        self._pending = None
        self._call.close()


async def _drive_app(app: Callable[..., Any], scope: Any, pair: AsgiStreamQueuePair) -> None:
    """Run the ASGI app, then send an exit message carrying any exception it raised.

    The app's ``send`` waits once the outbound queue reaches the pair's high watermark and
    resumes when the consumer drains it to the low watermark.
    """

    async def send(message: dict[str, Any]) -> None:
        await pair.send(message)
        await pair.wait_until_send_resumed()

    try:
        await app(scope, pair.receive, send)
    except Exception as exc:
        await pair.send({"type": _APP_EXIT, "error": exc})
        raise
    await pair.send({"type": _APP_EXIT, "error": None})


async def _drive_rsgi(target: Callable[..., Any], scope: Any, shim: _RsgiHttpShim) -> None:
    """Call the RSGI ``target`` and await its result when it returns an awaitable."""
    result = target(scope, shim)
    if inspect.isawaitable(result):
        await result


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
        return _encode_sse_message(message)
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
