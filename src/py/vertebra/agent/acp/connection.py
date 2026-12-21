"""Bidirectional JSON-RPC 2.0 connection and transport protocol for Agent Client Protocol (ACP)."""

import asyncio
import contextlib
import contextvars
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from typing import Any, Protocol, runtime_checkable

import msgspec

from vertebra._vertebra import classify_jsonrpc_frame
from vertebra.agent.acp.models import ACP_REQUEST_CANCELLED
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.utils.concurrency import (
    BrokenResourceError,
    CancelScope,
    ClosedResourceError,
    EndOfStream,
    MemoryReceiveStream,
    MemorySendStream,
    TaskGroup,
    WouldBlock,
    create_memory_channel,
    fail_after,
    shield_cleanup,
)
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "FRAME_KIND_BATCH_REQUEST",
    "FRAME_KIND_NOTIFICATION",
    "FRAME_KIND_RESPONSE",
    "FRAME_KIND_SINGLE_REQUEST",
    "ACPConnection",
    "ACPProtocolError",
    "ACPTransport",
    "InMemoryACPTransport",
    "create_memory_acp_pair",
)

FRAME_KIND_NOTIFICATION = 0
FRAME_KIND_SINGLE_REQUEST = 1
FRAME_KIND_BATCH_REQUEST = 2
FRAME_KIND_RESPONSE = 3

logger = logging.getLogger(__name__)

type RequestHandler = Callable[[str, dict[str, Any]], Awaitable[Any]]
type NotificationHandler = Callable[[str, dict[str, Any]], Awaitable[None]]
type DisconnectHandler = Callable[[], Awaitable[None] | None]
type _NotificationItem = tuple[str, dict[str, Any]] | asyncio.Event

_ACTIVE_NOTIFICATION_CONN: "contextvars.ContextVar[ACPConnection | None]" = contextvars.ContextVar(
    "_active_acp_notification_conn",
    default=None,
)


class ACPProtocolError(Exception):
    """JSON-RPC 2.0 error raised by ACP handlers or returned by a remote ACP peer."""

    def __init__(self, code: int, message: str, *, data: Any = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.data = data

    def to_error_object(self) -> dict[str, Any]:
        """Serialize into a JSON-RPC 2.0 ``error`` dictionary."""
        obj: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.data is not None:
            obj["data"] = self.data
        return obj


@runtime_checkable
class ACPTransport(Protocol):
    """Full-duplex message-framed byte transport underlying an ``ACPConnection``."""

    async def send(self, payload: bytes) -> None:
        """Transmit one complete JSON-RPC message frame."""
        ...

    def receive(self) -> AsyncIterator[bytes]:
        """Yield incoming JSON-RPC message frames until the peer closes."""
        ...

    async def aclose(self) -> None:
        """Close the transport and wake any blocked readers."""
        ...


class InMemoryACPTransport:
    """In-memory bidirectional ``ACPTransport`` backed by in-memory object channels."""

    def __init__(
        self,
        send_stream: MemorySendStream[bytes],
        receive_stream: MemoryReceiveStream[bytes],
    ) -> None:
        self._send_stream = send_stream
        self._receive_stream = receive_stream
        self._closed = False

    @property
    def is_disconnected(self) -> bool:
        """Return True when this transport is closed or the peer closed its receive stream."""
        return self._closed or self._send_stream.statistics().open_receive_streams == 0

    async def send(self, payload: bytes) -> None:
        """Enqueue a frame onto the peer's receive stream."""
        await self._send_stream.send(payload)

    async def receive(self) -> AsyncIterator[bytes]:
        """Yield frames from the local receive stream until EOF."""
        try:
            async with self._receive_stream:
                async for item in self._receive_stream:
                    yield item
        except (ClosedResourceError, EndOfStream):
            return

    async def close_send(self) -> None:
        """Half-close only the outbound stream so pending inbound frames can drain."""
        with contextlib.suppress(ClosedResourceError, BrokenResourceError):
            await self._send_stream.aclose()

    async def aclose(self) -> None:
        """Close both ends of this transport."""
        if self._closed:
            return
        self._closed = True
        with contextlib.suppress(ClosedResourceError, BrokenResourceError):
            await self._send_stream.aclose()
        with contextlib.suppress(ClosedResourceError, BrokenResourceError):
            await self._receive_stream.aclose()


def create_memory_acp_pair(max_buffer_size: int = 256) -> tuple[InMemoryACPTransport, InMemoryACPTransport]:
    """Create a connected pair of ``InMemoryACPTransport`` endpoints for testing or in-process wiring."""
    a_to_b_send: MemorySendStream[bytes]
    a_to_b_recv: MemoryReceiveStream[bytes]
    b_to_a_send: MemorySendStream[bytes]
    b_to_a_recv: MemoryReceiveStream[bytes]
    a_to_b_send, a_to_b_recv = create_memory_channel(max_buffer_size)
    b_to_a_send, b_to_a_recv = create_memory_channel(max_buffer_size)
    return (
        InMemoryACPTransport(a_to_b_send, b_to_a_recv),
        InMemoryACPTransport(b_to_a_send, a_to_b_recv),
    )


class ACPConnection:
    """Bidirectional ACP JSON-RPC 2.0 connection supporting concurrent RPCs in both directions.

    Inbound notifications are queued on a bounded channel of size
    ``max_queued_notifications``. When the channel is full, new notifications
    are dropped with a warning so the reader loop stays unblocked for outbound
    RPC responses awaited by notification handlers.
    """

    def __init__(
        self,
        transport: ACPTransport,
        *,
        on_request: RequestHandler | None = None,
        on_notification: NotificationHandler | None = None,
        max_message_bytes: int = 4_194_304,
        max_pending_requests: int = 64,
        max_queued_notifications: int = 4096,
        default_request_timeout_s: float = 300.0,
    ) -> None:
        self._transport = transport
        self._on_request = on_request
        self._on_notification = on_notification
        self._max_message_bytes = require_positive_int(max_message_bytes, "max_message_bytes")
        self._max_pending_requests = require_positive_int(max_pending_requests, "max_pending_requests")
        self._max_queued_notifications = require_positive_int(max_queued_notifications, "max_queued_notifications")
        self._default_request_timeout_s = require_positive_finite(
            default_request_timeout_s,
            "default_request_timeout_s",
        )
        self._write_lock = asyncio.Lock()
        self._next_id = 0
        self._pending_outbound: dict[tuple[type[str | int], str | int], _PendingOutbound] = {}
        self._active_inbound: dict[tuple[type[str | int], str | int], CancelScope] = {}
        self._notif_send: MemorySendStream[_NotificationItem] | None = None
        self._pending_barriers: set[asyncio.Event] = set()
        self._closed_inbound = False
        self._closed = False

    @property
    def is_closed(self) -> bool:
        """Return True once the connection loop has finished or ``aclose`` was called."""
        return self._closed

    async def send_notification(self, method: str, params: Mapping[str, Any] | None = None) -> None:
        """Send a JSON-RPC 2.0 notification (no response expected)."""
        envelope: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            envelope["params"] = dict(params)
        await self._send_json(envelope)

    async def send_request(
        self,
        method: str,
        params: Mapping[str, Any] | None = None,
        *,
        timeout_s: float | None = None,
        scope_key: str | None = None,
    ) -> Any:
        """Send a JSON-RPC 2.0 request and await the peer's correlated response."""
        if self._closed_inbound:
            raise ACPProtocolError(ACP_REQUEST_CANCELLED, "ACP transport closed")
        if self._closed:
            raise ACPProtocolError(-32000, "ACP connection is closed")
        if len(self._pending_outbound) >= self._max_pending_requests:
            raise ACPProtocolError(-32000, "Too many pending outbound ACP requests")

        self._next_id += 1
        req_id = self._next_id
        key: tuple[type[str | int], str | int] = (int, req_id)
        waiter = _PendingOutbound(scope_key=scope_key)
        self._pending_outbound[key] = waiter
        effective_timeout = self._default_request_timeout_s if timeout_s is None else timeout_s

        envelope: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
        if params is not None:
            envelope["params"] = dict(params)

        try:
            await self._send_json(envelope)
            async with fail_after(effective_timeout):
                await waiter.event.wait()
                if waiter.flush_event is not None and _ACTIVE_NOTIFICATION_CONN.get() is not self:
                    await waiter.flush_event.wait()
        except TimeoutError as exc:
            self._pending_outbound.pop(key, None)
            raise ACPProtocolError(ACP_REQUEST_CANCELLED, f"ACP request {method!r} timed out") from exc
        except BaseException:
            self._pending_outbound.pop(key, None)
            raise
        else:
            self._pending_outbound.pop(key, None)

        if waiter.error is not None:
            raise waiter.error
        return waiter.result

    def cancel_inbound_request(self, request_id: str | int) -> bool:
        """Cancel an in-flight inbound request scope if still active."""
        key = _normalize_request_key(request_id)
        if key is None:
            return False
        scope = self._active_inbound.get(key)
        if scope is None:
            return False
        scope.cancel()
        return True

    def cancel_all_inbound(self) -> int:
        """Cancel every active inbound request cancel scope on this connection."""
        cancelled = 0
        for scope in list(self._active_inbound.values()):
            scope.cancel()
            cancelled += 1
        return cancelled

    def cancel_outbound_for_scope(self, scope_key: str, *, reason: str = "ACP request cancelled") -> int:
        """Fail pending outbound RPC waiters bound to ``scope_key`` with ``ACP_REQUEST_CANCELLED``."""
        err = ACPProtocolError(ACP_REQUEST_CANCELLED, reason)
        cancelled = 0
        for waiter in list(self._pending_outbound.values()):
            if waiter.scope_key == scope_key and waiter.error is None and not waiter.event.is_set():
                waiter.error = err
                waiter.event.set()
                cancelled += 1
        return cancelled

    def cancel_all_outbound(self, *, reason: str = "ACP request cancelled") -> None:
        """Fail all pending outbound RPC waiters with ``ACP_REQUEST_CANCELLED``."""
        err = ACPProtocolError(ACP_REQUEST_CANCELLED, reason)
        for waiter in list(self._pending_outbound.values()):
            if waiter.error is None and not waiter.event.is_set():
                waiter.error = err
                waiter.event.set()

    async def run(self, *, on_disconnect: DisconnectHandler | None = None) -> None:
        """Read incoming frames until transport EOF and dispatch requests, notifications, and responses."""
        notif_send: MemorySendStream[_NotificationItem]
        notif_recv: MemoryReceiveStream[_NotificationItem]
        notif_send, notif_recv = create_memory_channel(self._max_queued_notifications)
        self._notif_send = notif_send
        try:
            async with TaskGroup() as tg:
                tg.start_soon(self._notification_worker, notif_recv)
                try:
                    async for raw_frame in self._transport.receive():
                        frame = bytes(raw_frame).strip()
                        if not frame:
                            continue
                        await self._handle_frame(frame, tg)
                finally:
                    self._closed_inbound = True
                    self.cancel_all_outbound(reason="ACP transport closed")

                    async def _on_disconnect_cleanup() -> None:
                        if on_disconnect is not None:
                            try:
                                await maybe_await(on_disconnect())
                            except Exception:
                                logger.debug("ACP on_disconnect callback raised during shutdown", exc_info=True)
                        with contextlib.suppress(ClosedResourceError, BrokenResourceError):
                            await notif_send.aclose()

                    await shield_cleanup(_on_disconnect_cleanup())
        finally:
            self._notif_send = None
            self._closed = True
            self._closed_inbound = True
            self.cancel_all_outbound(reason="ACP transport closed")
            self._release_pending_barriers()
            await shield_cleanup(self._transport.aclose())

    async def aclose(self) -> None:
        """Close the connection, cancel active inbound scopes, and fail pending outbound calls."""
        if self._closed:
            return
        self._closed = True
        self._closed_inbound = True
        self.cancel_all_inbound()
        self.cancel_all_outbound(reason="ACP connection closed")
        self._release_pending_barriers()
        notif_send = self._notif_send
        if notif_send is not None:
            with contextlib.suppress(ClosedResourceError, BrokenResourceError):
                await notif_send.aclose()
        await self._transport.aclose()

    async def _handle_frame(self, frame: bytes, tg: TaskGroup) -> None:
        if len(frame) > self._max_message_bytes:
            await self._send_error(None, -32600, f"Message exceeded max size of {self._max_message_bytes} bytes")
            return

        try:
            frame_kind, _method, _id_text = classify_jsonrpc_frame(frame)
        except ValueError:
            await self._send_error(None, -32700, "Parse error")
            return

        if frame_kind == FRAME_KIND_BATCH_REQUEST:
            await self._send_error(None, -32600, "JSON-RPC batch requests are not supported by ACP")
            return

        try:
            decoded = decode_json(frame)
        except msgspec.DecodeError:
            await self._send_error(None, -32700, "Parse error")
            return

        if not isinstance(decoded, Mapping):
            await self._send_error(None, -32600, "Invalid Request")
            return

        if frame_kind == FRAME_KIND_RESPONSE or (
            "method" not in decoded and ("result" in decoded or "error" in decoded)
        ):
            self._resolve_outbound_response(decoded, tg)
            return

        method = decoded.get("method")
        if not isinstance(method, str) or not method:
            await self._send_error(decoded.get("id"), -32600, "Invalid Request: missing method")
            return

        raw_params = decoded.get("params")
        if raw_params is None:
            params: dict[str, Any] = {}
        elif isinstance(raw_params, Mapping):
            params = dict(raw_params)
        else:
            req_id = decoded.get("id") if "id" in decoded else None
            await self._send_error(req_id, -32602, "Invalid params: expected JSON object")
            return

        if "id" not in decoded:
            if self._on_notification is not None:
                if self._notif_send is not None:
                    try:
                        self._notif_send.send_nowait((method, params))
                    except WouldBlock:
                        logger.warning(
                            "Dropped ACP notification %s because queue is full (max=%d)",
                            method,
                            self._max_queued_notifications,
                        )
                    except (ClosedResourceError, BrokenResourceError):
                        logger.debug("Dropped ACP notification %s on closed queue", method)
                else:
                    await self._dispatch_notification(method, params)
            return

        req_id = decoded["id"]
        req_key = _normalize_request_key(req_id)
        if req_key is None:
            await self._send_error(None, -32600, "Invalid Request: request id must be a string or integer")
            return

        if len(self._active_inbound) >= self._max_pending_requests:
            await self._send_error(req_id, -32000, "Too many concurrent ACP requests")
            return

        if method == "initialize":
            await self._dispatch_request(req_id, req_key, method, params)
            return

        tg.start_soon(self._dispatch_request, req_id, req_key, method, params)

    async def _notification_worker(
        self,
        recv: MemoryReceiveStream[_NotificationItem],
    ) -> None:
        token = _ACTIVE_NOTIFICATION_CONN.set(self)
        try:
            async with recv:
                async for item in recv:
                    if isinstance(item, asyncio.Event):
                        self._pending_barriers.discard(item)
                        item.set()
                    else:
                        method, params = item
                        await self._dispatch_notification(method, params)
        finally:
            _ACTIVE_NOTIFICATION_CONN.reset(token)
            self._release_pending_barriers()

    def _release_pending_barriers(self) -> None:
        for barrier in list(self._pending_barriers):
            barrier.set()
        self._pending_barriers.clear()

    async def _dispatch_notification(self, method: str, params: dict[str, Any]) -> None:
        if self._on_notification is None:
            return
        try:
            await self._on_notification(method, params)
        except Exception:
            logger.exception("Unhandled error in ACP notification handler for %s", method)

    async def _dispatch_request(
        self,
        req_id: str | int,
        req_key: tuple[type[str] | type[int], str | int],
        method: str,
        params: dict[str, Any],
    ) -> None:
        if self._on_request is None:
            await self._send_reply_error(req_id, -32601, f"Method not found: {method}")
            return

        result: Any = None
        async with CancelScope() as scope:
            self._active_inbound[req_key] = scope
            try:
                result = await self._on_request(method, params)
            except ACPProtocolError as exc:
                await self._send_reply_error(req_id, exc.code, exc.message, data=exc.data)
                return
            except Exception as exc:
                logger.exception("Unhandled error in ACP request handler for %s", method)
                await self._send_reply_error(req_id, -32603, f"Internal error: {type(exc).__name__}")
                return
            finally:
                if self._active_inbound.get(req_key) is scope:
                    self._active_inbound.pop(req_key, None)

        if scope.cancelled_caught:
            await self._send_reply_error(req_id, ACP_REQUEST_CANCELLED, "Request cancelled")
            return

        await self._send_reply_json({"jsonrpc": "2.0", "id": req_id, "result": result})

    def _resolve_outbound_response(self, decoded: Mapping[str, Any], tg: TaskGroup | None = None) -> None:
        req_key = _normalize_request_key(decoded.get("id"))
        if req_key is None:
            return
        waiter = self._pending_outbound.get(req_key)
        if waiter is None or waiter.event.is_set():
            return
        if "error" in decoded and decoded["error"] is not None:
            err = decoded["error"]
            if isinstance(err, Mapping):
                code = err.get("code", -32603)
                message = str(err.get("message") or "ACP error")
                waiter.error = ACPProtocolError(
                    code if isinstance(code, int) and not isinstance(code, bool) else -32603,
                    message,
                    data=err.get("data"),
                )
            else:
                waiter.error = ACPProtocolError(-32603, str(err))
        else:
            waiter.result = decoded.get("result")
        if self._on_notification is not None and self._notif_send is not None:
            barrier = asyncio.Event()
            self._pending_barriers.add(barrier)
            try:
                self._notif_send.send_nowait(barrier)
            except WouldBlock:
                if tg is not None:
                    tg.start_soon(self._enqueue_barrier, self._notif_send, barrier)
                else:
                    self._pending_barriers.discard(barrier)
                    barrier.set()
            except (ClosedResourceError, BrokenResourceError):
                self._pending_barriers.discard(barrier)
                barrier.set()
            waiter.flush_event = barrier
        waiter.event.set()

    async def _enqueue_barrier(
        self,
        notif_send: MemorySendStream[_NotificationItem],
        barrier: asyncio.Event,
    ) -> None:
        try:
            await notif_send.send(barrier)
        except asyncio.CancelledError:
            self._pending_barriers.discard(barrier)
            barrier.set()
            raise
        except (ClosedResourceError, BrokenResourceError):
            self._pending_barriers.discard(barrier)
            barrier.set()

    async def _send_reply_json(self, payload: Any) -> None:
        if self._closed or getattr(self._transport, "is_disconnected", False):
            return
        try:
            await self._send_json(payload)
        except (BrokenResourceError, ClosedResourceError, OSError):
            if not self._closed_inbound:
                raise
            logger.debug("Skipping ACP reply on closed transport", exc_info=True)

    async def _send_reply_error(self, req_id: Any, code: int, message: str, *, data: Any = None) -> None:
        if self._closed or getattr(self._transport, "is_disconnected", False):
            return
        try:
            await self._send_error(req_id, code, message, data=data)
        except (BrokenResourceError, ClosedResourceError, OSError):
            if not self._closed_inbound:
                raise
            logger.debug("Skipping ACP error reply on closed transport", exc_info=True)

    async def _send_json(self, payload: Any) -> None:
        encoded = encode_json_bytes(payload)
        async with self._write_lock:
            await self._transport.send(encoded)

    async def _send_error(self, req_id: Any, code: int, message: str, *, data: Any = None) -> None:
        error_obj: dict[str, Any] = {"code": code, "message": message}
        if data is not None:
            error_obj["data"] = data
        await self._send_json({"jsonrpc": "2.0", "id": req_id, "error": error_obj})


class _PendingOutbound:
    """Coroutine synchronization slot for one in-flight outbound JSON-RPC call."""

    __slots__ = ("error", "event", "flush_event", "result", "scope_key")

    def __init__(self, *, scope_key: str | None = None) -> None:
        self.event = asyncio.Event()
        self.flush_event: asyncio.Event | None = None
        self.result: Any = None
        self.error: ACPProtocolError | None = None
        self.scope_key = scope_key


def _normalize_request_key(raw_id: Any) -> tuple[type[str] | type[int], str | int] | None:
    if isinstance(raw_id, (str, int)) and not isinstance(raw_id, bool):
        return (type(raw_id), raw_id)
    return None
