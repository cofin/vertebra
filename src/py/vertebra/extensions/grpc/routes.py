"""Native routes that serve unary and server-streaming gRPC with HTTP/2 trailers.

Each helper returns a ``POST`` :class:`~vertebra.framework.routing.router.Route` whose endpoint
decodes one protobuf request, drives a :class:`~vertebra._vertebra.GrpcResponseStream`,
maps errors to ``grpc-status`` trailers, enforces ``grpc-timeout``, and stops when the
client closes the stream. Rust frames every message and writes headers and trailers.
"""

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Buffer, Callable

from vertebra._vertebra import GrpcResponseStream, Request, grpc_timeout_seconds
from vertebra.extensions.grpc.status import GrpcError, GrpcStatus
from vertebra.framework.routing.router import Route

__all__ = ("GrpcStreamCall", "GrpcUnaryCall", "grpc_stream_route", "grpc_unary_route")

type GrpcUnaryCall[RequestT] = Callable[[RequestT, Request], Awaitable[Buffer]]
type GrpcStreamCall[RequestT] = Callable[[RequestT, Request], AsyncIterator[Buffer]]

_DEFAULT_MAX_MESSAGE_BYTES = 4 * 1024 * 1024


def grpc_unary_route[RequestT](
    path: str,
    request_type: type[RequestT],
    call: GrpcUnaryCall[RequestT],
    *,
    max_message_bytes: int = _DEFAULT_MAX_MESSAGE_BYTES,
) -> Route:
    """Serve one unary gRPC method from a native route.

    Args:
        path: Route path, such as ``/pkg.Service/Method``.
        request_type: Protobuf message class with ``FromString``.
        call: Coroutine that receives the decoded message and the request and returns the
            serialized response message.
        max_message_bytes: Largest response message; larger replies end with status ``8``.

    Returns:
        A ``POST`` route tagged ``grpc``.
    """

    async def endpoint(request: Request) -> GrpcResponseStream:
        await _ensure_task()
        stream = GrpcResponseStream(request.request_id, _CONTENT_TYPE, max_message_bytes)
        timeout = request.headers.get("grpc-timeout")
        message = _decode(request, request_type)
        if message is None:
            stream.finish(GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
            return stream
        try:
            if timeout is None:
                payload = await call(message, request)
            else:
                scope = asyncio.timeout(grpc_timeout_seconds(timeout))
                try:
                    async with scope:
                        payload = await call(message, request)
                except TimeoutError:
                    if not scope.expired():
                        raise
                    stream.finish(GrpcStatus.DEADLINE_EXCEEDED, _DEADLINE)
                    return stream
        except GrpcError as error:
            _end_with_error(stream, error)
            return stream
        except asyncio.CancelledError:
            _end(stream, GrpcStatus.UNAVAILABLE, _SHUTDOWN)
            raise
        except Exception as error:
            _logger.exception("gRPC handler for %s failed", path, exc_info=error)
            _end(stream, GrpcStatus.UNKNOWN, type(error).__name__)
            return stream
        try:
            stream.reply(payload)
        except ValueError:
            stream.finish(GrpcStatus.RESOURCE_EXHAUSTED, _OVERSIZE)
        except ConnectionResetError:
            pass
        return stream

    return Route(method="POST", path=path, handler=endpoint, tags=_TAGS)


def grpc_stream_route[RequestT](
    path: str,
    request_type: type[RequestT],
    call: GrpcStreamCall[RequestT],
    *,
    max_message_bytes: int = _DEFAULT_MAX_MESSAGE_BYTES,
    close_poll_seconds: float = 1.0,
) -> Route:
    """Serve one server-streaming gRPC method from a native route.

    Args:
        path: Route path, such as ``/pkg.Service/Method``.
        request_type: Protobuf message class with ``FromString``.
        call: Async iterator factory that receives the decoded message and the request and
            yields serialized response messages.
        max_message_bytes: Largest response message; a larger one ends the call with
            status ``8``.
        close_poll_seconds: Interval between client-close checks while the stream is open.

    Returns:
        A ``POST`` route tagged ``grpc``.
    """

    async def endpoint(request: Request) -> GrpcResponseStream:
        task = await _ensure_task()
        stream = GrpcResponseStream(request.request_id, _CONTENT_TYPE, max_message_bytes)
        timeout = request.headers.get("grpc-timeout")
        message = _decode(request, request_type)
        if message is None:
            stream.finish(GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
            return stream
        watch = _CloseWatch(stream, task, close_poll_seconds)
        try:
            if timeout is None:
                status = await _pump(stream, call(message, request), watch)
            else:
                scope = asyncio.timeout(grpc_timeout_seconds(timeout))
                try:
                    async with scope:
                        status = await _pump(stream, call(message, request), watch)
                except TimeoutError:
                    if not scope.expired():
                        raise
                    status = GrpcStatus.DEADLINE_EXCEEDED
            if status is not None:
                _end(stream, status, _STATUS_MESSAGES.get(status, ""))
        except GrpcError as error:
            _end_with_error(stream, error)
        except asyncio.CancelledError:
            if not watch.peer_closed:
                _end(stream, GrpcStatus.UNAVAILABLE, _SHUTDOWN)
                raise
            task.uncancel()
        except Exception as error:
            _logger.exception("gRPC handler for %s failed", path, exc_info=error)
            _end(stream, GrpcStatus.UNKNOWN, type(error).__name__)
        finally:
            watch.cancel()
        return stream

    return Route(method="POST", path=path, handler=endpoint, tags=_TAGS)


_logger = logging.getLogger(__name__)
_CONTENT_TYPE = "application/grpc+proto"
_TAGS = ("grpc",)
_UNDECODABLE = "request message could not be decoded"
_OVERSIZE = "response message exceeds max_message_bytes"
_DEADLINE = "deadline exceeded"
_SHUTDOWN = "server shutting down"
_STATUS_MESSAGES = {GrpcStatus.DEADLINE_EXCEEDED: _DEADLINE, GrpcStatus.RESOURCE_EXHAUSTED: _OVERSIZE}


class _CloseWatch:
    """Re-armed ``loop.call_later`` timer that cancels the endpoint task once the peer closes."""

    __slots__ = ("_handle", "_interval", "_loop", "_stream", "_task", "peer_closed")

    def __init__(self, stream: GrpcResponseStream, task: asyncio.Task[object], interval: float) -> None:
        self._stream = stream
        self._task = task
        self._interval = interval
        self._loop = task.get_loop()
        self._handle: asyncio.TimerHandle | None = None
        self.peer_closed = False

    def arm(self) -> None:
        """Start polling ``stream.closed`` after the first message went out."""
        if self._handle is None and not self.peer_closed:
            self._handle = self._loop.call_later(self._interval, self._check)

    def cancel(self) -> None:
        """Stop polling."""
        if self._handle is not None:
            self._handle.cancel()
            self._handle = None

    def _check(self) -> None:
        if self._stream.closed:
            self._handle = None
            self.peer_closed = True
            self._task.cancel()
            return
        self._handle = self._loop.call_later(self._interval, self._check)


def _end(stream: GrpcResponseStream, status: int, message: str = "", details: bytes | None = None) -> None:
    """Write trailers unless the call already ended."""
    if not stream.finished:
        stream.finish(status, message, details)


def _end_with_error(stream: GrpcResponseStream, error: GrpcError) -> None:
    _end(stream, error.status, error.details, error.status_details)


def _decode[RequestT](request: Request, request_type: type[RequestT]) -> RequestT | None:
    """Decode exactly one Length-Prefixed protobuf message, or return ``None``."""
    try:
        messages = request.decode_grpc_frames(request_type, "proto")
    except Exception:
        _logger.debug("Failed to decode gRPC request frame", exc_info=True)
        return None
    return messages[0] if len(messages) == 1 else None


async def _ensure_task() -> asyncio.Task[object]:
    """Return the running task, yielding once when the coroutine is stepped inline without one."""
    task = asyncio.current_task()
    if task is None:
        await asyncio.sleep(0)
        task = asyncio.current_task()
    if task is None:
        msg = "gRPC route endpoint requires a running asyncio task"
        raise RuntimeError(msg)
    return task


async def _pump(stream: GrpcResponseStream, items: AsyncIterator[Buffer], watch: _CloseWatch) -> GrpcStatus | None:
    """Send every item, returning the status to finish with, or ``None`` when the peer is gone."""
    try:
        async for item in items:
            try:
                stream.send(item)
            except ValueError:
                return GrpcStatus.RESOURCE_EXHAUSTED
            except ConnectionResetError:
                return None
            watch.arm()
        return GrpcStatus.OK
    finally:
        aclose = getattr(items, "aclose", None)
        if aclose is not None:
            await aclose()
