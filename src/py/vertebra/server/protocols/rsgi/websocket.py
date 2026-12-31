"""RSGI 2.0 WebSocket protocol served through the ASGI WebSocket session interface."""

import asyncio
import enum
import inspect
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

import msgspec

from vertebra._vertebra import RSGIProtocolClosed, RSGIProtocolError, RsgiScope

__all__ = (
    "RSGIProtocolClosed",
    "RSGIProtocolError",
    "RsgiWebSocketApp",
    "RsgiWebSocketMessage",
    "RsgiWebSocketMessageType",
    "RsgiWebSocketProtocol",
    "RsgiWebSocketReader",
    "RsgiWebSocketWriter",
    "build_rsgi_websocket_scope",
)

type AsgiReceive = Callable[[], Awaitable[dict[str, Any]]]
type AsgiSend = Callable[[dict[str, Any]], Awaitable[None]]

_HTTP_RESPONSE_EXTENSION = "websocket.http.response"
_DEFAULT_REJECT_STATUS = 403
_WS_SCHEME_MAP: dict[str, str] = {"ws": "http", "wss": "https"}


class RsgiWebSocketMessageType(enum.IntEnum):
    """RSGI 2.0 WebSocket message kinds delivered by ``RsgiWebSocketReader.read``."""

    close = 0
    bytes = 1
    string = 2


class RsgiWebSocketMessage(msgspec.Struct, frozen=True, gc=False):
    """One inbound RSGI 2.0 WebSocket message."""

    kind: RsgiWebSocketMessageType
    """Message kind: ``close``, ``bytes``, or ``string``."""
    data: bytes | str | None = None
    """Payload: ``bytes`` for binary frames, ``str`` for text frames, ``None`` once closed."""


_CLOSE_MESSAGE = RsgiWebSocketMessage(RsgiWebSocketMessageType.close)


class RsgiWebSocketReader:
    """RSGI 2.0 inbound WebSocket message reader returned by ``RsgiWebSocketProtocol.accept``."""

    __slots__ = ("_protocol",)

    def __init__(self, protocol: "RsgiWebSocketProtocol") -> None:
        self._protocol = protocol

    async def read(self) -> RsgiWebSocketMessage:
        """Wait for the next inbound message.

        Returns:
            The next text or binary message, or a ``close`` message once the connection ends.
        """
        return await self._protocol._read_message()


class RsgiWebSocketWriter:
    """RSGI 2.0 outbound WebSocket message writer returned by ``RsgiWebSocketProtocol.accept``."""

    __slots__ = ("_protocol",)

    def __init__(self, protocol: "RsgiWebSocketProtocol") -> None:
        self._protocol = protocol

    async def write_bytes(self, data: bytes) -> None:
        """Send a binary message.

        Args:
            data: Message payload.

        Raises:
            RSGIProtocolClosed: The writer or connection has closed.
        """
        await self._protocol._write_bytes(data)

    async def write_str(self, data: str) -> None:
        """Send a text message.

        Args:
            data: Message payload.

        Raises:
            RSGIProtocolClosed: The writer or connection has closed.
        """
        await self._protocol._write_str(data)

    def close(self, code: int = 1000) -> None:
        """Close the WebSocket connection with ``code``.

        Args:
            code: WebSocket close code sent to the client.
        """
        self._protocol.close(code)


class RsgiWebSocketProtocol:
    """RSGI 2.0 WebSocket protocol bound to one ASGI WebSocket session.

    ``accept()`` returns a ``(RsgiWebSocketReader, RsgiWebSocketWriter)`` pair and raises
    ``RSGIProtocolError`` if called more than once.
    """

    __slots__ = ("_accepted", "_close_task", "_closed", "_http_response", "_receive", "_send")

    def __init__(self, receive: AsgiReceive, send: AsgiSend, *, http_response: bool) -> None:
        """Bind the protocol to ASGI ``receive``/``send`` callables.

        Args:
            receive: ASGI receive callable positioned after ``websocket.connect``.
            send: ASGI send callable.
            http_response: Whether the session supports the ``websocket.http.response`` extension.
        """
        self._receive = receive
        self._send = send
        self._http_response = http_response
        self._accepted = False
        self._closed = False
        self._close_task: asyncio.Task[None] | None = None

    async def accept(self) -> tuple[RsgiWebSocketReader, RsgiWebSocketWriter]:
        """Accept the WebSocket upgrade and return ``(reader, writer)``.

        Returns:
            Pair of ``(RsgiWebSocketReader, RsgiWebSocketWriter)`` bound to this session.

        Raises:
            RSGIProtocolError: ``accept()`` was already called on this protocol.
            RSGIProtocolClosed: The protocol was closed before accepting.
        """
        if self._accepted:
            msg = "WebSocket already accepted"
            raise RSGIProtocolError(msg)
        if self._closed:
            msg = "WebSocket closed before accept"
            raise RSGIProtocolClosed(msg)
        self._accepted = True
        try:
            await self._send({"type": "websocket.accept"})
        except BaseException:
            self._accepted = False
            raise
        return RsgiWebSocketReader(self), RsgiWebSocketWriter(self)

    def close(self, status: int | None = None) -> None:
        """Close the connection, or reject the upgrade when called before ``accept()``.

        Before ``accept()``, ``status`` is the HTTP rejection status (403 unless it is a
        4xx/5xx code). After ``accept()``, it is the WebSocket close code (default 1000).

        Args:
            status: HTTP rejection status or WebSocket close code.
        """
        if self._closed:
            return
        self._closed = True
        self._close_task = asyncio.get_running_loop().create_task(self._send_close(status))

    async def finish(self) -> None:
        """Close the connection if the application did not, and wait for the close to be sent."""
        if not self._closed:
            self.close()
        if self._close_task is not None:
            await self._close_task

    def abort(self) -> None:
        """Cancel a pending close after the application raised."""
        if self._close_task is not None:
            self._close_task.cancel()

    async def _read_message(self) -> RsgiWebSocketMessage:
        if self._closed:
            return _CLOSE_MESSAGE
        message = await self._receive()
        if message["type"] == "websocket.receive":
            text = message.get("text")
            if text is not None:
                return RsgiWebSocketMessage(RsgiWebSocketMessageType.string, text)
            return RsgiWebSocketMessage(RsgiWebSocketMessageType.bytes, bytes(message.get("bytes") or b""))
        self._closed = True
        return _CLOSE_MESSAGE

    async def _write_bytes(self, data: bytes) -> None:
        self._ensure_open()
        await self._send({"type": "websocket.send", "bytes": bytes(data)})

    async def _write_str(self, data: str) -> None:
        self._ensure_open()
        await self._send({"type": "websocket.send", "text": data})

    def _ensure_open(self) -> None:
        if self._closed:
            msg = "WebSocket connection is closed"
            raise RSGIProtocolClosed(msg)

    async def _send_close(self, status: int | None) -> None:
        if self._accepted:
            await self._send({"type": "websocket.close", "code": status if status is not None else 1000})
            return
        if not self._http_response:
            await self._send({"type": "websocket.close", "code": 1000})
            return
        reject_status = status if status is not None and 400 <= status < 600 else _DEFAULT_REJECT_STATUS
        await self._send({"type": "websocket.http.response.start", "status": reject_status, "headers": []})
        await self._send({"type": "websocket.http.response.body", "body": b"", "more_body": False})


class RsgiWebSocketApp:
    """ASGI WebSocket callable that drives an RSGI 2.0 application's WebSocket protocol.

    Lets the server's WebSocket bridge and the test client serve RSGI mounts with
    the same ASGI session machinery, security checks, and close handling as ASGI mounts.
    """

    __slots__ = ("_target",)

    def __init__(self, app: Any) -> None:
        """Wrap an RSGI application.

        Args:
            app: RSGI application object or ``(scope, protocol)`` callable.
        """
        self._target: Callable[[RsgiScope, RsgiWebSocketProtocol], Any] = getattr(app, "__rsgi__", app)

    async def __call__(self, scope: dict[str, Any], receive: AsgiReceive, send: AsgiSend) -> None:
        """Run the RSGI application for one ASGI WebSocket scope.

        Args:
            scope: ASGI WebSocket scope.
            receive: ASGI receive callable.
            send: ASGI send callable.
        """
        await receive()
        protocol = RsgiWebSocketProtocol(
            receive,
            send,
            http_response=_HTTP_RESPONSE_EXTENSION in (scope.get("extensions") or {}),
        )
        try:
            result = self._target(build_rsgi_websocket_scope(scope), protocol)
            if inspect.isawaitable(result):
                await result
        except BaseException:
            protocol.abort()
            raise
        await protocol.finish()


def build_rsgi_websocket_scope(scope: Mapping[str, Any]) -> RsgiScope:
    """Translate an ASGI WebSocket scope into an RSGI 2.0 ``ws`` scope.

    Args:
        scope: ASGI WebSocket scope with the mount-relative ``path``.

    Returns:
        RSGI 2.0 scope whose ``path`` is mount-relative.
    """
    raw_scheme = str(scope["scheme"])
    return RsgiScope(
        proto="ws",
        http_version=str(scope.get("http_version") or "1.1"),
        server=_format_address(scope.get("server"), "127.0.0.1:8000"),
        client=_format_address(scope.get("client"), "127.0.0.1:0"),
        scheme=_WS_SCHEME_MAP.get(raw_scheme, raw_scheme),
        method="GET",
        path=str(scope["path"]),
        query_string=bytes(scope["query_string"]).decode("latin-1"),
        headers=[(bytes(name).decode("latin-1"), bytes(value).decode("latin-1")) for name, value in scope["headers"]],
    )


def _format_address(address: tuple[str, int] | None, default: str) -> str:
    if address is None:
        return default
    host, port = address
    return f"{host}:{port}"
