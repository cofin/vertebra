"""Connection object handed to native WebSocket route handlers."""

from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal
from urllib.parse import parse_qsl

import msgspec

from vertebra.framework._exceptions import WebSocketDisconnect, WebSocketException
from vertebra.utils.serializers import decode_json, encode_json_bytes_with_encoders

if TYPE_CHECKING:
    from vertebra._vertebra import Headers, Request
    from vertebra.framework.security.websocket import WebSocketConnectAuthorization

__all__ = (
    "WEBSOCKET_AUTHORIZATION_STATE_KEY",
    "WEBSOCKET_STATE_KEY",
    "WebSocket",
)

WEBSOCKET_STATE_KEY: Final = "_vertebra_websocket"
WEBSOCKET_AUTHORIZATION_STATE_KEY: Final = "_vertebra_websocket_authorization"

type _Receive = Callable[[], Awaitable[dict[str, Any]]]
type _Send = Callable[[dict[str, Any]], Awaitable[None]]
type ConnectionState = Literal["connecting", "connected", "closed"]

_CONNECT_TOKEN_PREFIX: Final = "wsct."
_CLIENT_GONE_CODE: Final = 1006
_UNSUPPORTED_DATA_CODE: Final = 1003
_INVALID_PAYLOAD_CODE: Final = 1007
_MAX_REASON_BYTES: Final = 123


class WebSocket:
    """One accepted or pending WebSocket connection served by a native route.

    Handlers receive it by annotating a parameter as `WebSocket`. Call `accept()`
    before receiving or sending, and `close()` to end the connection; a handler
    that returns after accepting closes the connection with code 1000.
    """

    __slots__ = (
        "_accepted_subprotocol",
        "_authorization",
        "_close_code",
        "_connect_token_parameter",
        "_connection_state",
        "_cookies",
        "_path_params",
        "_query_params",
        "_receive",
        "_request",
        "_scope",
        "_send",
        "_state",
        "_subprotocol_preference",
        "_subprotocols",
        "_type_encoders",
    )

    def __init__(
        self,
        scope: Mapping[str, Any],
        receive: _Receive,
        send: _Send,
        *,
        request: "Request",
        path_params: Mapping[str, Any],
        subprotocol_preference: Sequence[str] = (),
        connect_token_parameter: str = "connect_token",
        authorization: "WebSocketConnectAuthorization | None" = None,
        type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None,
    ) -> None:
        """Bind the connection to an ASGI session positioned after `websocket.connect`.

        Args:
            scope: ASGI WebSocket scope.
            receive: ASGI receive callable.
            send: ASGI send callable.
            request: Handshake request carrying headers, query, and client address.
            path_params: Path parameters matched from the route template.
            subprotocol_preference: Server-ordered subprotocols that `accept()` selects from.
            connect_token_parameter: Connect-token query parameter name, also used as a
                subprotocol prefix that `subprotocols` hides.
            authorization: Consumed connect-token authorization, when the route requires one.
            type_encoders: Route type encoders used by `send_json`.
        """
        self._scope = scope
        self._receive = receive
        self._send = send
        self._request = request
        self._path_params = path_params
        self._subprotocol_preference = tuple(subprotocol_preference)
        self._connect_token_parameter = connect_token_parameter
        self._authorization = authorization
        self._type_encoders = type_encoders
        self._accepted_subprotocol: str | None = None
        self._connection_state: ConnectionState = "connecting"
        self._close_code: int | None = None
        self._state: dict[str, Any] = {}
        self._subprotocols: tuple[str, ...] | None = None
        self._query_params: dict[str, str] | None = None
        self._cookies: dict[str, str] | None = None

    @property
    def scope(self) -> Mapping[str, Any]:
        """ASGI WebSocket scope of the connection."""
        return self._scope

    @property
    def request(self) -> "Request":
        """Handshake request."""
        return self._request

    @property
    def path(self) -> str:
        """Request path without the query string."""
        return self._request.path

    @property
    def path_params(self) -> Mapping[str, Any]:
        """Path parameters matched from the route template."""
        return self._path_params

    @property
    def query_params(self) -> Mapping[str, str]:
        """Query parameters of the handshake request, last value winning."""
        if self._query_params is None:
            query = self._request.query
            self._query_params = dict(parse_qsl(query, keep_blank_values=True)) if query else {}
        return self._query_params

    @property
    def headers(self) -> "Headers":
        """Handshake request headers."""
        return self._request.headers

    @property
    def cookies(self) -> Mapping[str, str]:
        """Cookies sent with the handshake request."""
        if self._cookies is None:
            cookies: dict[str, str] = {}
            for line in self._request.headers.get_all("cookie"):
                for part in line.split(";"):
                    name, sep, value = part.partition("=")
                    if sep:
                        cookies[name.strip()] = value.strip()
            self._cookies = cookies
        return self._cookies

    @property
    def client(self) -> tuple[str, int] | None:
        """Peer address of the connection."""
        return self._request.client

    @property
    def subprotocols(self) -> tuple[str, ...]:
        """Subprotocols the client offered, in offer order, without connect-token items."""
        if self._subprotocols is None:
            prefixed = f"{self._connect_token_parameter}.{_CONNECT_TOKEN_PREFIX}"
            self._subprotocols = tuple(
                str(item)
                for item in self._scope.get("subprotocols") or ()
                if not str(item).startswith((_CONNECT_TOKEN_PREFIX, prefixed))
            )
        return self._subprotocols

    @property
    def accepted_subprotocol(self) -> str | None:
        """Subprotocol selected by `accept()`, or `None`."""
        return self._accepted_subprotocol

    @property
    def authorization(self) -> "WebSocketConnectAuthorization | None":
        """Consumed connect-token authorization, or `None` when the route requires none."""
        return self._authorization

    @property
    def state(self) -> dict[str, Any]:
        """Per-connection storage for handler and dependency data."""
        return self._state

    @property
    def connection_state(self) -> ConnectionState:
        """`connecting` before `accept()`, `connected` after it, `closed` once either side closed."""
        return self._connection_state

    async def accept(self, subprotocol: str | None = None, *, headers: Sequence[tuple[str, str]] = ()) -> None:
        """Accept the WebSocket upgrade.

        Args:
            subprotocol: Subprotocol to select. When omitted, the first route-preferred
                subprotocol the client offered is selected, if any.
            headers: Extra response headers sent with the upgrade.

        Raises:
            RuntimeError: The connection was already accepted or closed.
            ValueError: The client did not offer `subprotocol`.
        """
        if self._connection_state != "connecting":
            msg = "WebSocket connection was already accepted or closed"
            raise RuntimeError(msg)
        offered = self.subprotocols
        if subprotocol is None:
            selected = next((item for item in self._subprotocol_preference if item in offered), None)
        elif subprotocol in offered:
            selected = subprotocol
        else:
            msg = f"Client did not offer WebSocket subprotocol {subprotocol!r}"
            raise ValueError(msg)
        message: dict[str, Any] = {
            "type": "websocket.accept",
            "headers": [(name.encode("latin-1"), value.encode("latin-1")) for name, value in headers],
        }
        if selected is not None:
            message["subprotocol"] = selected
        await self._send(message)
        self._accepted_subprotocol = selected
        self._connection_state = "connected"

    async def receive_text(self) -> str:
        """Wait for the next text message.

        Returns:
            Message text.

        Raises:
            WebSocketDisconnect: The client closed the connection.
            WebSocketException: The message was binary (code 1003).
        """
        message = await self._receive_message()
        text = message.get("text")
        if text is None:
            raise WebSocketException(_UNSUPPORTED_DATA_CODE, "Unsupported data")
        return str(text)

    async def receive_bytes(self) -> bytes:
        """Wait for the next binary message.

        Returns:
            Message payload.

        Raises:
            WebSocketDisconnect: The client closed the connection.
            WebSocketException: The message was text (code 1003).
        """
        message = await self._receive_message()
        data = message.get("bytes")
        if data is None:
            raise WebSocketException(_UNSUPPORTED_DATA_CODE, "Unsupported data")
        return bytes(data)

    async def receive_json(self) -> Any:
        """Wait for the next text or binary message and decode it as JSON.

        Returns:
            Decoded JSON value.

        Raises:
            WebSocketDisconnect: The client closed the connection.
            WebSocketException: The message was not valid JSON (code 1007).
        """
        message = await self._receive_message()
        text = message.get("text")
        payload: str | bytes = str(text) if text is not None else bytes(message.get("bytes") or b"")
        try:
            return decode_json(payload)
        except (msgspec.DecodeError, ValueError) as exc:
            raise WebSocketException(_INVALID_PAYLOAD_CODE, "Invalid JSON") from exc

    async def iter_text(self) -> AsyncIterator[str]:
        """Yield text messages until the client closes the connection.

        Yields:
            Message text.
        """
        try:
            while True:
                yield await self.receive_text()
        except WebSocketDisconnect:
            return

    async def iter_bytes(self) -> AsyncIterator[bytes]:
        """Yield binary messages until the client closes the connection.

        Yields:
            Message payload.
        """
        try:
            while True:
                yield await self.receive_bytes()
        except WebSocketDisconnect:
            return

    async def iter_json(self) -> AsyncIterator[Any]:
        """Yield decoded JSON messages until the client closes the connection.

        Yields:
            Decoded JSON value.
        """
        try:
            while True:
                yield await self.receive_json()
        except WebSocketDisconnect:
            return

    async def send_text(self, data: str) -> None:
        """Send a text message.

        Args:
            data: Message text.

        Raises:
            WebSocketDisconnect: The connection has closed.
        """
        self._ensure_sendable()
        await self._send({"type": "websocket.send", "text": data})

    async def send_bytes(self, data: bytes) -> None:
        """Send a binary message.

        Args:
            data: Message payload.

        Raises:
            WebSocketDisconnect: The connection has closed.
        """
        self._ensure_sendable()
        await self._send({"type": "websocket.send", "bytes": bytes(data)})

    async def send_json(self, data: Any) -> None:
        """Encode `data` as JSON with the route's type encoders and send it as text.

        Args:
            data: Value to encode.

        Raises:
            WebSocketDisconnect: The connection has closed.
        """
        self._ensure_sendable()
        encoded = encode_json_bytes_with_encoders(data, self._type_encoders)
        await self._send({"type": "websocket.send", "text": encoded.decode("utf-8")})

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Close the connection, or reject the upgrade when called before `accept()`.

        A second call does nothing.

        Args:
            code: WebSocket close code.
            reason: Close reason, truncated to 123 UTF-8 bytes.
        """
        if self._connection_state == "closed":
            return
        self._connection_state = "closed"
        self._close_code = code
        truncated = reason.encode("utf-8")[:_MAX_REASON_BYTES].decode("utf-8", errors="ignore")
        await self._send({"type": "websocket.close", "code": code, "reason": truncated})

    async def _receive_message(self) -> dict[str, Any]:
        if self._connection_state == "connecting":
            msg = "WebSocket connection must be accepted before receiving"
            raise RuntimeError(msg)
        if self._connection_state == "closed":
            code = self._close_code if self._close_code is not None else _CLIENT_GONE_CODE
            raise WebSocketDisconnect(code)
        message = await self._receive()
        if message["type"] == "websocket.disconnect":
            self._connection_state = "closed"
            self._close_code = _CLIENT_GONE_CODE
            raise WebSocketDisconnect(int(message.get("code", 1005)), str(message.get("reason") or ""))
        return message

    def _ensure_sendable(self) -> None:
        if self._connection_state == "connecting":
            msg = "WebSocket connection must be accepted before sending"
            raise RuntimeError(msg)
        if self._connection_state == "closed":
            code = self._close_code if self._close_code is not None else _CLIENT_GONE_CODE
            raise WebSocketDisconnect(code)
