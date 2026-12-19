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

from vertebra._vertebra import GrpcResponseStream, Request
from vertebra.framework.routing.router import Route
from vertebra.utils.grpc import (
    DEFAULT_MAX_MESSAGE_BYTES,
    SUPPORTED_GRPC_ENCODINGS,
    GrpcError,
    GrpcStatus,
    LpmDecoder,
    extract_grpc_encodings,
    parse_grpc_timeout,
)

__all__ = ("GrpcStreamCall", "GrpcUnaryCall", "grpc_stream_route", "grpc_unary_route")

type GrpcUnaryCall[RequestT] = Callable[[RequestT, Request], Awaitable[Buffer]]
type GrpcStreamCall[RequestT] = Callable[[RequestT, Request], AsyncIterator[Buffer]]


def grpc_unary_route[RequestT](
    path: str,
    request_type: type[RequestT],
    call: GrpcUnaryCall[RequestT],
    *,
    max_message_bytes: int | None = DEFAULT_MAX_MESSAGE_BYTES,
) -> Route:
    """Serve one unary gRPC method from a native route.

    Args:
        path: Route path, such as ``/pkg.Service/Method``.
        request_type: Protobuf message class with ``FromString``.
        call: Coroutine that receives the decoded message and the request and returns the
            serialized response message.
        max_message_bytes: Largest request and response message in bytes, or ``None`` to
            disable size limits; larger messages end with status ``8``.

    Returns:
        A ``POST`` route tagged ``grpc``.

    Raises:
        ValueError: ``max_message_bytes`` is not ``None`` and is nonpositive.
    """
    validated_limit = _validate_max_message_bytes(max_message_bytes)

    async def endpoint(request: Request) -> GrpcResponseStream:
        stream = GrpcResponseStream(request.request_id, _CONTENT_TYPE, validated_limit)
        timeout_seconds, timeout_error = _parse_request_timeout(request)
        if timeout_error is not None:
            stream.finish(timeout_error[0], timeout_error[1])
            return stream
        message, decode_error = _decode(request, request_type, validated_limit)
        if decode_error is not None or message is None:
            status, detail = decode_error or (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
            stream.finish(status, detail)
            return stream
        try:
            if timeout_seconds is None:
                payload = await call(message, request)
            else:
                await _ensure_task()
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
        except Exception:
            _logger.exception("gRPC handler for %s failed", path)
            _end(stream, GrpcStatus.INTERNAL, _INTERNAL_ERROR)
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
    max_message_bytes: int | None = DEFAULT_MAX_MESSAGE_BYTES,
    close_poll_seconds: float = 1.0,
) -> Route:
    """Serve one server-streaming gRPC method from a native route.

    Args:
        path: Route path, such as ``/pkg.Service/Method``.
        request_type: Protobuf message class with ``FromString``.
        call: Async iterator factory that receives the decoded message and the request and
            yields serialized response messages.
        max_message_bytes: Largest request and response message in bytes, or ``None`` to
            disable size limits; larger messages end with status ``8``.
        close_poll_seconds: Interval between client-close checks while the stream is open.

    Returns:
        A ``POST`` route tagged ``grpc``.

    Raises:
        ValueError: ``max_message_bytes`` is not ``None`` and is nonpositive.
    """
    validated_limit = _validate_max_message_bytes(max_message_bytes)

    async def endpoint(request: Request) -> GrpcResponseStream:
        task = await _ensure_task()
        stream = GrpcResponseStream(request.request_id, _CONTENT_TYPE, validated_limit)
        timeout_seconds, timeout_error = _parse_request_timeout(request)
        if timeout_error is not None:
            stream.finish(timeout_error[0], timeout_error[1])
            return stream
        message, decode_error = _decode(request, request_type, validated_limit)
        if decode_error is not None or message is None:
            status, detail = decode_error or (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
            stream.finish(status, detail)
            return stream
        watch = _CloseWatch(stream, task, close_poll_seconds)
        watch.arm()
        try:
            if timeout_seconds is None:
                status_out = await _pump(stream, call(message, request))
            else:
                scope = asyncio.timeout(timeout_seconds)
                try:
                    async with scope:
                        status_out = await _pump(stream, call(message, request))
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
        except Exception:
            _logger.exception("gRPC handler for %s failed", path)
            _end(stream, GrpcStatus.INTERNAL, _INTERNAL_ERROR)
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
_INTERNAL_ERROR = "internal server error"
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
        """Start polling ``stream.closed`` for peer disconnects."""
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


def _validate_max_message_bytes(max_message_bytes: int | None) -> int | None:
    if max_message_bytes is not None and (isinstance(max_message_bytes, bool) or max_message_bytes <= 0):
        msg = "max_message_bytes must be a positive integer or None"
        raise ValueError(msg)
    return None if max_message_bytes is None else int(max_message_bytes)


def _parse_request_timeout(request: Request) -> tuple[float | None, tuple[GrpcStatus, str] | None]:
    timeout = request.headers.get("grpc-timeout")
    if timeout is None:
        return None, None
    try:
        return parse_grpc_timeout(timeout), None
    except GrpcError as exc:
        return None, (exc.status, exc.details)


def _end(stream: GrpcResponseStream, status: int, message: str = "", details: bytes | None = None) -> None:
    """Write trailers unless the call already ended."""
    if not stream.finished:
        stream.finish(status, message, details)


def _end_with_error(stream: GrpcResponseStream, error: GrpcError) -> None:
    _end(stream, error.status, error.details, error.status_details)


def _decode[RequestT](
    request: Request,
    request_type: type[RequestT],
    max_message_bytes: int | None,
) -> tuple[RequestT | None, tuple[GrpcStatus, str] | None]:
    """Decode exactly one Length-Prefixed protobuf message, enforcing ``max_message_bytes``."""
    raw = request.body
    if not raw:
        return None, (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
    inbound_encoding, _ = extract_grpc_encodings(request.headers.items())
    if inbound_encoding not in SUPPORTED_GRPC_ENCODINGS:
        return None, (GrpcStatus.UNIMPLEMENTED, f"unsupported grpc-encoding: {inbound_encoding}")
    decoder = LpmDecoder(max_message_bytes=max_message_bytes, inbound_encoding=inbound_encoding)
    try:
        frames = decoder.feed(raw)
        decoder.finish()
    except GrpcError as exc:
        if exc.status is GrpcStatus.RESOURCE_EXHAUSTED:
            return None, (GrpcStatus.RESOURCE_EXHAUSTED, _INBOUND_OVERSIZE)
        if exc.status is GrpcStatus.UNIMPLEMENTED:
            return None, (GrpcStatus.UNIMPLEMENTED, exc.details)
        return None, (GrpcStatus.INTERNAL, exc.details)
    if len(frames) != 1:
        return None, (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
    from_string = getattr(request_type, "FromString", None)
    if not callable(from_string):
        return None, (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
    try:
        decoded = cast("RequestT", from_string(frames[0]))
    except Exception:
        _logger.debug("Failed to decode gRPC request frame", exc_info=True)
        return None, (GrpcStatus.INVALID_ARGUMENT, _UNDECODABLE)
    return decoded, None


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


async def _pump(stream: GrpcResponseStream, items: AsyncIterator[Buffer]) -> GrpcStatus | None:
    """Send every item, returning the status to finish with, or ``None`` when the peer is gone."""
    try:
        async for item in items:
            try:
                stream.send(item)
            except ValueError:
                return GrpcStatus.RESOURCE_EXHAUSTED
            except ConnectionResetError:
                return None
        return GrpcStatus.OK
    finally:
        aclose = getattr(items, "aclose", None)
        if aclose is not None:
            await aclose()
