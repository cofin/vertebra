"""Native routes that serve unary and server-streaming gRPC with HTTP/2 trailers.

Each helper returns a ``POST`` :class:`~vertebra.framework.routing.router.Route` whose endpoint
decodes one protobuf request, drives a :class:`~vertebra._vertebra.GrpcResponseStream`,
maps errors to ``grpc-status`` trailers, enforces ``grpc-timeout``, and stops when the
client closes the stream. Rust frames every message and writes headers and trailers.
"""

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Buffer, Callable
from typing import cast

from vertebra._vertebra import GrpcResponseStream, Request, grpc_timeout_seconds
from vertebra.framework.routing.router import Route
from vertebra.utils.grpc import (
    _DEFAULT_MAX_MESSAGE_BYTES,
    _LPM_HEADER_STRUCT,
    GrpcError,
    GrpcStatus,
    decode_lpm_frames,
)

__all__ = ("GrpcStreamCall", "GrpcUnaryCall", "grpc_stream_route", "grpc_unary_route")

type GrpcUnaryCall[RequestT] = Callable[[RequestT, Request], Awaitable[Buffer]]
type GrpcStreamCall[RequestT] = Callable[[RequestT, Request], AsyncIterator[Buffer]]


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
        timeout_seconds: float | None = None
        if timeout is not None:
            try:
                timeout_seconds = grpc_timeout_seconds(timeout)
            except ValueError:
                stream.finish(GrpcStatus.INVALID_ARGUMENT, _INVALID_TIMEOUT)
                return stream
        message, decode_error = _decode(request, request_type, max_message_bytes)
        if decode_error is not None or message is None:
            status, detail = decode_error or (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
            stream.finish(status, detail)
            return stream
        try:
            if timeout_seconds is None:
                payload = await call(message, request)
            else:
                scope = asyncio.timeout(timeout_seconds)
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
            _end(stream, GrpcStatus.CANCELLED, _CANCELLED)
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
        timeout_seconds: float | None = None
        if timeout is not None:
            try:
                timeout_seconds = grpc_timeout_seconds(timeout)
            except ValueError:
                stream.finish(GrpcStatus.INVALID_ARGUMENT, _INVALID_TIMEOUT)
                return stream
        message, decode_error = _decode(request, request_type, max_message_bytes)
        if decode_error is not None or message is None:
            status, detail = decode_error or (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
            stream.finish(status, detail)
            return stream
        watch = _CloseWatch(stream, task, close_poll_seconds)
        try:
            if timeout_seconds is None:
                status_out = await _pump(stream, call(message, request), watch)
            else:
                scope = asyncio.timeout(timeout_seconds)
                try:
                    async with scope:
                        status_out = await _pump(stream, call(message, request), watch)
                except TimeoutError:
                    if not scope.expired():
                        raise
                    status_out = GrpcStatus.DEADLINE_EXCEEDED
            if status_out is not None:
                _end(stream, status_out, _STATUS_MESSAGES.get(status_out, ""))
        except GrpcError as error:
            _end_with_error(stream, error)
        except asyncio.CancelledError:
            if not watch.peer_closed:
                _end(stream, GrpcStatus.CANCELLED, _CANCELLED)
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
_INBOUND_OVERSIZE = "request message exceeds max_message_bytes"
_OVERSIZE = "response message exceeds max_message_bytes"
_DEADLINE = "deadline exceeded"
_INVALID_TIMEOUT = "invalid grpc-timeout"
_CANCELLED = "call cancelled"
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


def _decode[RequestT](
    request: Request,
    request_type: type[RequestT],
    max_message_bytes: int,
) -> tuple[RequestT | None, tuple[GrpcStatus, str] | None]:
    """Decode exactly one Length-Prefixed protobuf message, enforcing ``max_message_bytes``."""
    raw = request.body
    if not raw:
        return None, (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
    if len(raw) >= 5 and raw[0] in (0, 1):
        offset = 0
        frame_count = 0
        has_compressed = False
        total = len(raw)
        while offset + 5 <= total:
            compressed, length = _LPM_HEADER_STRUCT.unpack_from(raw, offset)
            if compressed not in (0, 1):
                return None, (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
            if length > max_message_bytes:
                return None, (GrpcStatus.RESOURCE_EXHAUSTED, _INBOUND_OVERSIZE)
            offset += 5
            if offset + length > total:
                return None, (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
            if compressed == 1:
                has_compressed = True
            frame_count += 1
            offset += length
        if offset < total or frame_count != 1:
            return None, (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
        if has_compressed:
            encoding = (request.headers.get("grpc-encoding") or "identity").strip().lower()
            if encoding != "gzip":
                return None, (GrpcStatus.UNIMPLEMENTED, f"unsupported grpc-encoding: {encoding}")
            from_string = getattr(request_type, "FromString", None)
            if not callable(from_string):
                return None, (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
            try:
                frames = decode_lpm_frames(raw, max_message_bytes=max_message_bytes)
                decoded = cast("RequestT", from_string(frames[0]))
            except GrpcError as exc:
                if exc.status is GrpcStatus.RESOURCE_EXHAUSTED:
                    return None, (GrpcStatus.RESOURCE_EXHAUSTED, _INBOUND_OVERSIZE)
                return None, (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
            except Exception:
                _logger.debug("Failed to decode compressed gRPC request frame", exc_info=True)
                return None, (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
            return decoded, None
    elif len(raw) > max_message_bytes:
        return None, (GrpcStatus.RESOURCE_EXHAUSTED, _INBOUND_OVERSIZE)
    try:
        messages = request.decode_grpc_frames(request_type, "proto")
    except Exception:
        _logger.debug("Failed to decode gRPC request frame", exc_info=True)
        return None, (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
    if len(messages) != 1:
        return None, (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
    return messages[0], None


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
