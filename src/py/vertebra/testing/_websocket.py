"""In-process ASGI WebSocket test sessions, denial errors, and mount resolution for test clients."""

import asyncio
import contextlib
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any, ClassVar, Literal, NoReturn

import msgspec

from vertebra._vertebra import Router
from vertebra.framework.exceptions import WebSocketDisconnect
from vertebra.framework.routing.router import ParamSpec, _coerce_param
from vertebra.server.dispatch.websocket import WebSocketRouteMatch, WebSocketRouter
from vertebra.testing._mounts import (
    CompiledTestMount,
    _build_mount_router,
    _normalize_request_path,
    _split_matched_prefix,
    parse_server_tuple,
)
from vertebra.testing._response import ResponseHeaders, TestResponse, apply_set_cookies
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "AsyncWebSocketTestSession",
    "SyncWebSocketTestSession",
    "WebSocketDenialError",
    "WebSocketMountMatch",
    "WebSocketResolvedRoute",
    "WebSocketTestRouter",
    "build_websocket_scope",
    "resolve_websocket_mount",
)

type _HandshakeKind = Literal["accept", "http_denial", "close", "server_error"]

_TASK_DONE_EVENT: dict[str, Any] = {"type": "_task_done"}
_TASK_SHUTDOWN_TIMEOUT: float = 1.0


class _HandshakeOutcome(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Immutable result of the pre-upgrade ASGI WebSocket handshake."""

    kind: _HandshakeKind
    subprotocol: str | None = None
    headers: tuple[tuple[str, str], ...] = ()
    status_code: int = 403
    body: bytes = b""
    close_code: int = 1000
    close_reason: str = ""


class WebSocketDenialError(WebSocketDisconnect):
    """Raised when a WebSocket upgrade is rejected with an HTTP response or unmatched route."""

    status_code: int
    response: TestResponse
    headers: Mapping[str, str]
    body: bytes

    def __init__(
        self,
        status_code: int,
        *,
        headers: Sequence[tuple[str, str]] = (),
        body: bytes = b"",
        code: int = 1008,
        reason: str = "",
    ) -> None:
        """Initialize a WebSocket denial carrying the HTTP status, headers, body, and close metadata."""
        resolved_status = int(status_code)
        self.status_code = resolved_status
        self.response = TestResponse(resolved_status, content=bytes(body), headers=headers)
        self.headers = self.response.headers
        self.body = self.response.content
        super().__init__(code=code, reason=reason)

    def __repr__(self) -> str:
        """Return a developer-readable representation of the denial error."""
        return f"{type(self).__name__}(status_code={self.status_code}, code={self.code}, reason={self.reason!r})"


def _decode_asgi_headers(raw_headers: Iterable[tuple[Any, Any]]) -> tuple[tuple[str, str], ...]:
    """Decode raw ASGI header pairs into latin-1 ``(name, value)`` string tuples."""
    decoded: list[tuple[str, str]] = []
    for raw_name, raw_value in raw_headers:
        name = (
            bytes(raw_name).decode("latin-1") if isinstance(raw_name, (bytes, bytearray, memoryview)) else str(raw_name)
        )
        value = (
            bytes(raw_value).decode("latin-1")
            if isinstance(raw_value, (bytes, bytearray, memoryview))
            else str(raw_value)
        )
        decoded.append((name, value))
    return tuple(decoded)


class WebSocketMountMatch(msgspec.Struct, frozen=True, kw_only=True):
    """Resolved leaf ASGI or RSGI WebSocket mount carrying concrete ``root_path`` and parameters."""

    mount: CompiledTestMount
    root_path: str
    stripped_path: str
    path_params: dict[str, str]


class WebSocketResolvedRoute(msgspec.Struct, frozen=True, kw_only=True):
    """Resolved native WebSocket route carrying concrete ``root_path`` and mount parameters."""

    match: WebSocketRouteMatch
    root_path: str
    mount_params: dict[str, str]


def _coerce_websocket_params(
    segments: Sequence[str | ParamSpec],
    raw_params: Mapping[str, str],
) -> dict[str, Any] | None:
    """Convert raw captured route parameters according to ``segments``, returning ``None`` on mismatch."""
    typed: dict[str, Any] = {}
    for segment in segments:
        if isinstance(segment, str):
            continue
        value = raw_params.get(segment.name)
        if value is None:
            return None
        if segment.param_type == "path":
            if not value:
                return None
            typed[segment.name] = value
            continue
        try:
            typed[segment.name] = _coerce_param(segment.param_type, value)
        except ValueError:
            return None
    return typed


def _resolve_entry_root_prefix(
    root_path_template: str,
    normalized_path: str,
    *,
    router: Router | None = None,
) -> tuple[str, str, dict[str, str]] | None:
    """Resolve concrete ``(root_path, stripped_path, mount_params)`` for a WebSocket route entry."""
    if not root_path_template:
        return "", normalized_path, {}
    if "{" not in root_path_template:
        stripped = normalized_path[len(root_path_template) :] or "/"
        return root_path_template, stripped, {}
    mount_router = router
    if mount_router is None:
        mount_router = Router()
        mount_router.add_mount(root_path_template, 0)
    prefix_match = mount_router.resolve("GET", normalized_path)
    if prefix_match.kind != "found" or not prefix_match.is_mount:
        return None
    concrete_root, stripped = _split_matched_prefix(normalized_path, prefix_match.matched_prefix_len or 0)
    return concrete_root, stripped, dict(prefix_match.params)


def _resolve_websocket_mount_recursive(
    mounts: Sequence[CompiledTestMount],
    path: str,
    parent_root_path: str,
    parent_params: Mapping[str, str],
    *,
    router: Router | None = None,
) -> WebSocketMountMatch | None:
    """Walk precompiled mounts via PyO3 ``Router`` to locate a leaf ASGI or RSGI WebSocket target."""
    if not mounts:
        return None
    active_router = router if router is not None else _build_mount_router(mounts)
    match = active_router.resolve("GET", path)
    if match.kind != "found" or not match.is_mount or match.mount_index is None:
        return None
    mount = mounts[match.mount_index]
    normalized = _normalize_request_path(path)
    concrete_prefix, stripped = _split_matched_prefix(normalized, match.matched_prefix_len or 0)
    full_root_path = f"{parent_root_path}{concrete_prefix}"
    merged_params = {**parent_params, **dict(match.params)} if match.params else dict(parent_params)
    if mount.protocol in {"asgi", "rsgi"}:
        return WebSocketMountMatch(
            mount=mount,
            root_path=full_root_path,
            stripped_path=stripped,
            path_params=merged_params,
        )
    if mount.protocol == "vertebra" and mount.children:
        return _resolve_websocket_mount_recursive(
            mount.children,
            stripped,
            full_root_path,
            merged_params,
            router=mount.child_router,
        )
    return None


class WebSocketTestRouter:
    """PyO3 ``Router``-backed WebSocket route and mount resolver for test clients."""

    __slots__ = ("_entries", "_mount_router", "_mounts", "_root_prefix_routers", "_router")

    def __init__(
        self,
        ws_router: WebSocketRouter,
        mounts: Sequence[CompiledTestMount],
    ) -> None:
        """Compile native WebSocket routes and top-level mounts into cached PyO3 ``Router`` instances."""
        self._entries = ws_router._entries
        self._mounts = tuple(mounts)
        router = Router()
        root_prefix_routers: dict[str, Router] = {}
        for entry_idx, entry in enumerate(self._entries):
            router.add_route("GET", entry.full_path, entry_idx)
            root_template = entry.root_path
            if root_template and "{" in root_template and root_template not in root_prefix_routers:
                prefix_router = Router()
                prefix_router.add_mount(root_template, 0)
                root_prefix_routers[root_template] = prefix_router
        for mount_idx, mount in enumerate(self._mounts):
            router.add_mount(mount.prefix or "/", mount_idx)
        self._router: Router = router
        self._mount_router: Router | None = _build_mount_router(self._mounts) if self._mounts else None
        self._root_prefix_routers: dict[str, Router] = root_prefix_routers

    def resolve(self, raw_path: str) -> WebSocketResolvedRoute | WebSocketMountMatch | None:
        """Resolve ``raw_path`` against native WebSocket routes and mounted ASGI or RSGI targets."""
        normalized = _normalize_request_path(raw_path)
        match = self._router.resolve("GET", raw_path)
        if match.kind != "found":
            return None
        if not match.is_mount and match.handler_id is not None:
            entry = self._entries[match.handler_id]
            raw_params = dict(match.params)
            root_info = _resolve_entry_root_prefix(
                entry.root_path,
                normalized,
                router=self._root_prefix_routers.get(entry.root_path),
            )
            if root_info is not None:
                concrete_root, stripped, mount_params = root_info
                typed_params = _coerce_websocket_params(entry.route.segments, raw_params)
                if typed_params is not None:
                    return WebSocketResolvedRoute(
                        match=WebSocketRouteMatch(entry, stripped, raw_params, typed_params),
                        root_path=concrete_root,
                        mount_params=mount_params,
                    )
            return _resolve_websocket_mount_recursive(self._mounts, raw_path, "", {}, router=self._mount_router)
        if match.is_mount and match.mount_index is not None:
            mount = self._mounts[match.mount_index]
            concrete_prefix, stripped = _split_matched_prefix(normalized, match.matched_prefix_len or 0)
            mount_params = dict(match.params)
            if mount.protocol in {"asgi", "rsgi"}:
                return WebSocketMountMatch(
                    mount=mount,
                    root_path=concrete_prefix,
                    stripped_path=stripped,
                    path_params=mount_params,
                )
            if mount.protocol == "vertebra" and mount.children:
                return _resolve_websocket_mount_recursive(
                    mount.children,
                    stripped,
                    concrete_prefix,
                    mount_params,
                    router=mount.child_router,
                )
        return None


def resolve_websocket_mount(
    mounts: Sequence[CompiledTestMount],
    path: str,
) -> tuple[CompiledTestMount, str, str] | None:
    """Resolve ``path`` against precompiled mounts to find a leaf ASGI or RSGI WebSocket target.

    Walks ``mount.children`` on nested ``"vertebra"`` mounts without recompiling ``target.mounts``
    or re-invoking lazy factories, preserving each mount's started ``lifespan_state``.

    Args:
        mounts: Top-level compiled mounts in registration order.
        path: Request path beginning with ``"/"``.

    Returns:
        Tuple of ``(leaf_mount, full_root_path, stripped_path)``, or ``None`` if no ASGI or RSGI mount matches.
    """
    matched = _resolve_websocket_mount_recursive(mounts, path, "", {})
    if matched is None:
        return None
    return matched.mount, matched.root_path, matched.stripped_path


def build_websocket_scope(
    *,
    scheme: str,
    netloc: str,
    stripped_path: str,
    raw_query: str,
    full_root_path: str,
    headers: Sequence[tuple[str, str]],
    client: tuple[str, int] | None,
    subprotocols: Sequence[str],
    lifespan_state: Mapping[str, Any],
    extensions: Mapping[str, Mapping[str, Any]] | None,
    raw_path: bytes | None = None,
    path_params: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Assemble an ASGI 3.0 WebSocket scope dictionary for an in-process test session."""
    normalized_scheme = (scheme or "http").lower()
    ws_scheme = "wss" if normalized_scheme in {"https", "wss"} else "ws"
    subprotocol_list = [str(item) for item in subprotocols]

    header_pairs = [(str(name), str(value)) for name, value in headers]
    if subprotocol_list and not any(name.lower() == "sec-websocket-protocol" for name, _ in header_pairs):
        header_pairs.append(("sec-websocket-protocol", ", ".join(subprotocol_list)))

    raw_headers = [(name.lower().encode("latin-1"), value.encode("latin-1")) for name, value in header_pairs]
    resolved_extensions: dict[str, dict[str, Any]] = (
        {str(key): dict(value) for key, value in extensions.items()}
        if extensions is not None
        else {"websocket.http.response": {}}
    )
    scope: dict[str, Any] = {
        "type": "websocket",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "scheme": ws_scheme,
        "path": stripped_path,
        "raw_path": raw_path if raw_path is not None else stripped_path.encode("latin-1"),
        "query_string": raw_query.encode("latin-1"),
        "root_path": full_root_path,
        "headers": raw_headers,
        "server": parse_server_tuple(netloc, ws_scheme),
        "client": client,
        "subprotocols": subprotocol_list,
        "state": dict(lifespan_state),
        "extensions": resolved_extensions,
    }
    if path_params:
        scope["path_params"] = dict(path_params)
    return scope


class AsyncWebSocketTestSession:
    """Asynchronous in-process ASGI WebSocket session with full-duplex messaging and denial handling."""

    __test__: ClassVar[bool] = False
    __slots__ = (
        "_accepted",
        "_accepted_headers",
        "_accepted_subprotocol",
        "_app",
        "_client_disconnected",
        "_close_code",
        "_close_reason",
        "_closed",
        "_closing",
        "_connect_delivered",
        "_cookie_jar",
        "_default_timeout",
        "_handshake_future",
        "_incoming",
        "_max_unread_frames",
        "_outgoing",
        "_raise_server_exceptions",
        "_reject_chunks",
        "_reject_headers",
        "_reject_started",
        "_reject_status",
        "_scope",
        "_server_closed",
        "_server_exception",
        "_server_exception_raised",
        "_space",
        "_task",
    )

    def __init__(
        self,
        app: Callable[[dict[str, Any], Any, Any], Any],
        scope: dict[str, Any],
        *,
        cookie_jar: dict[str, str],
        raise_server_exceptions: bool = False,
        handshake_timeout: float | None = 5.0,
        max_unread_frames: int | None = None,
    ) -> None:
        """Initialize an unconnected asynchronous WebSocket session bound to ``app`` and ``scope``.

        Args:
            app: ASGI WebSocket application to drive.
            scope: ASGI WebSocket scope for the connection.
            cookie_jar: Client cookie jar updated from handshake ``set-cookie`` headers.
            raise_server_exceptions: Propagate application exceptions instead of closing ``1011``.
            handshake_timeout: Seconds to wait for the handshake and the default receive timeout.
            max_unread_frames: Most server frames held unread before a server ``websocket.send`` waits for the
                test to receive one; ``None`` never waits. Close events never wait.
        """
        self._app = app
        self._scope = scope
        self._cookie_jar = cookie_jar
        self._raise_server_exceptions = raise_server_exceptions
        self._default_timeout: float | None = handshake_timeout
        self._incoming: asyncio.Queue[dict[str, Any]] | None = None
        self._outgoing: asyncio.Queue[dict[str, Any]] | None = None
        self._max_unread_frames = max_unread_frames
        self._space = asyncio.Event()
        self._handshake_future: asyncio.Future[_HandshakeOutcome] | None = None
        self._task: asyncio.Task[None] | None = None
        self._connect_delivered = False
        self._accepted = False
        self._server_closed = False
        self._client_disconnected = False
        self._closed = False
        self._closing = False
        self._accepted_subprotocol: str | None = None
        self._accepted_headers: ResponseHeaders = ResponseHeaders()
        self._close_code: int | None = None
        self._close_reason: str | None = None
        self._reject_started = False
        self._reject_status = 403
        self._reject_headers: tuple[tuple[str, str], ...] = ()
        self._reject_chunks: list[bytes] = []
        self._server_exception: Exception | None = None
        self._server_exception_raised = False

    @property
    def accepted_subprotocol(self) -> str | None:
        """Subprotocol selected by the server in ``websocket.accept``, if any."""
        return self._accepted_subprotocol

    @property
    def accepted_headers(self) -> Mapping[str, str]:
        """Case-insensitive view of headers returned by ``websocket.accept``."""
        return self._accepted_headers

    @property
    def close_code(self) -> int | None:
        """WebSocket close code recorded from server or client closure, if closed."""
        return self._close_code

    @property
    def close_reason(self) -> str | None:
        """WebSocket close reason recorded from server or client closure, if closed."""
        return self._close_reason

    @property
    def closed(self) -> bool:
        """Return ``True`` once the WebSocket session has closed."""
        return self._closed

    async def connect(self) -> None:
        """Launch the ASGI application task and await completion of the WebSocket handshake."""
        loop = asyncio.get_running_loop()
        self._incoming = asyncio.Queue()
        self._outgoing = asyncio.Queue()
        self._handshake_future = loop.create_future()
        self._task = loop.create_task(self._run_app())
        try:
            outcome = (
                await self._handshake_future
                if self._default_timeout is None
                else await asyncio.wait_for(self._handshake_future, timeout=self._default_timeout)
            )
        except BaseException:
            await self._finish_task(force_cancel=True)
            raise

        if outcome.kind == "accept":
            self._accepted = True
            self._accepted_subprotocol = outcome.subprotocol
            self._accepted_headers = ResponseHeaders(outcome.headers)
            apply_set_cookies(self._cookie_jar, self._accepted_headers.get_all("set-cookie"))
            return

        await self._finish_task()
        if outcome.kind == "http_denial":
            self._closed = True
            denial = WebSocketDenialError(
                outcome.status_code,
                headers=outcome.headers,
                body=outcome.body,
            )
            apply_set_cookies(self._cookie_jar, denial.response.get_headers("set-cookie"))
            raise denial
        if outcome.kind == "close":
            self._close_code = outcome.close_code
            self._close_reason = outcome.close_reason
            self._closed = True
            raise WebSocketDisconnect(code=outcome.close_code, reason=outcome.close_reason)

        self._closed = True
        self._raise_server_error(allow_http_denial="websocket.http.response" in (self._scope.get("extensions") or {}))

    async def send_text(self, data: str) -> None:
        """Send a UTF-8 text frame to the mounted ASGI WebSocket application."""
        await self._send_frame({"type": "websocket.receive", "text": data})

    async def send_bytes(self, data: bytes) -> None:
        """Send a binary frame to the mounted ASGI WebSocket application."""
        await self._send_frame({"type": "websocket.receive", "bytes": bytes(data)})

    async def send_json(self, data: Any) -> None:
        """Encode ``data`` via centralized ``encode_json`` and send it as a text frame."""
        await self.send_text(encode_json(data))

    async def receive_text(self, *, timeout: float | None = 5.0) -> str:
        """Receive the next server frame and return its text payload.

        Raises:
            TypeError: If the server sends a binary frame instead of text.
            WebSocketDisconnect: If the connection closes before a frame arrives.
        """
        event = await self._receive_frame(timeout=timeout)
        text = event.get("text")
        if text is not None:
            return str(text)
        msg = "Expected text WebSocket frame, received bytes frame"
        raise TypeError(msg)

    async def receive_bytes(self, *, timeout: float | None = 5.0) -> bytes:
        """Receive the next server frame and return its binary payload.

        Raises:
            TypeError: If the server sends a text frame instead of bytes.
            WebSocketDisconnect: If the connection closes before a frame arrives.
        """
        event = await self._receive_frame(timeout=timeout)
        data = event.get("bytes")
        if data is not None:
            return bytes(data)
        msg = "Expected bytes WebSocket frame, received text frame"
        raise TypeError(msg)

    async def receive_json(self, *, timeout: float | None = 5.0) -> Any:
        """Receive a text or binary frame and decode it via centralized ``decode_json``."""
        event = await self._receive_frame(timeout=timeout)
        text = event.get("text")
        if text is not None:
            return decode_json(str(text))
        data = event.get("bytes")
        if data is not None:
            return decode_json(bytes(data))
        msg = "Received WebSocket frame without text or bytes payload"
        raise TypeError(msg)

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Send ``websocket.disconnect`` if still open and wait for the server task to exit."""
        resolved_code = int(code)
        resolved_reason = str(reason)
        if not self._client_disconnected:
            self._client_disconnected = True
            self._space.set()
            self._closed = True
            if self._close_code is None:
                self._close_code = resolved_code
                self._close_reason = resolved_reason
            if self._incoming is not None:
                disconnect_event: dict[str, Any] = {"type": "websocket.disconnect", "code": resolved_code}
                if resolved_reason:
                    disconnect_event["reason"] = resolved_reason
                await self._incoming.put(disconnect_event)
        await self._finish_task()

    async def aclose(self, *, suppress_server_error: bool = False) -> None:
        """Close the session cleanly and surface any unraised server exception when appropriate."""
        await self.close(code=1000)
        if not suppress_server_error and self._server_exception is not None and not self._server_exception_raised:
            self._raise_server_error()

    async def _send_frame(self, payload: dict[str, Any]) -> None:
        """Validate open state and enqueue one outbound client WebSocket frame."""
        self._ensure_open_for_send()
        incoming = self._incoming
        if incoming is None:
            msg = "WebSocket session is not connected"
            raise RuntimeError(msg)
        await incoming.put(payload)

    def _raise_server_error(self, *, allow_http_denial: bool = False) -> NoReturn:
        """Propagate the recorded server exception or raise a 1011 disconnect/denial error."""
        self._server_exception_raised = True
        if self._raise_server_exceptions and self._server_exception is not None:
            raise self._server_exception
        self._close_code = 1011
        self._close_reason = "Internal Server Error"
        if allow_http_denial:
            raise WebSocketDenialError(500, body=b"Internal Server Error", code=1011, reason="Internal Server Error")
        raise WebSocketDisconnect(code=1011, reason="Internal Server Error")

    def _http_denial_outcome(self) -> _HandshakeOutcome:
        """Build an ``http_denial`` handshake outcome from buffered rejection parts."""
        return _HandshakeOutcome(
            kind="http_denial",
            status_code=self._reject_status,
            headers=self._reject_headers,
            body=b"".join(self._reject_chunks),
        )

    def _ensure_open_for_send(self) -> None:
        """Verify the session can accept outbound frames or raise the appropriate disconnect/server error."""
        if self._server_exception is not None and not self._server_exception_raised:
            self._closed = True
            self._raise_server_error()
        if self._closed:
            raise WebSocketDisconnect(
                code=self._close_code if self._close_code is not None else 1000,
                reason=self._close_reason or "",
            )

    async def _receive_frame(self, *, timeout: float | None) -> dict[str, Any]:
        """Pull the next server event from ``_outgoing``, handling close frames and server errors."""
        outgoing = self._outgoing
        if outgoing is None:
            msg = "WebSocket session is not connected"
            raise RuntimeError(msg)
        if self._closed and outgoing.empty():
            self._ensure_open_for_send()
        event = await outgoing.get() if timeout is None else await asyncio.wait_for(outgoing.get(), timeout=timeout)
        self._space.set()
        event_type = event["type"]
        if event_type == "websocket.close":
            code = int(event.get("code", 1000))
            reason = str(event.get("reason") or "")
            self._close_code = code
            self._close_reason = reason
            self._closed = True
            raise WebSocketDisconnect(code=code, reason=reason)
        if event_type == "_task_done":
            self._closed = True
            if self._server_exception is not None:
                self._raise_server_error()
            if self._close_code is None:
                self._close_code = 1000
                self._close_reason = ""
            raise WebSocketDisconnect(code=self._close_code, reason=self._close_reason or "")
        return event

    async def _finish_task(self, *, force_cancel: bool = False) -> None:
        """Await or cancel the background ASGI application task so no pending task leaks."""
        task = self._task
        if task is None or task.done():
            return
        if force_cancel:
            self._closing = True
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            return
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=_TASK_SHUTDOWN_TIMEOUT)
        except TimeoutError:
            self._closing = True
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def _asgi_receive(self) -> dict[str, Any]:
        """Deliver ``websocket.connect`` followed by inbound frames or disconnect events."""
        if not self._connect_delivered:
            self._connect_delivered = True
            return {"type": "websocket.connect"}
        if self._server_closed or self._reject_started:
            return {"type": "websocket.disconnect", "code": 1000}
        incoming = self._incoming
        if incoming is None:
            return {"type": "websocket.disconnect", "code": 1000}
        message = await incoming.get()
        if message.get("type") == "websocket.disconnect":
            self._server_closed = True
        return message

    async def _asgi_send(self, message: dict[str, Any]) -> None:
        """Process ASGI WebSocket handshake, frame, HTTP denial, and close messages."""
        msg_type = str(message["type"])
        handshake = self._handshake_future
        outgoing = self._outgoing

        if msg_type == "websocket.accept":
            if self._accepted or self._reject_started or self._server_closed:
                msg = "WebSocket handshake already completed"
                raise RuntimeError(msg)
            self._accepted = True
            subprotocol_raw = message.get("subprotocol")
            subprotocol = str(subprotocol_raw) if subprotocol_raw is not None else None
            headers = _decode_asgi_headers(message.get("headers", ()))
            if handshake is not None and not handshake.done():
                handshake.set_result(_HandshakeOutcome(kind="accept", subprotocol=subprotocol, headers=headers))
            return

        if msg_type == "websocket.http.response.start":
            if self._accepted or self._reject_started or self._server_closed:
                msg = "Cannot start websocket.http.response after handshake decision"
                raise RuntimeError(msg)
            self._reject_started = True
            self._reject_status = int(message.get("status", 403))
            self._reject_headers = _decode_asgi_headers(message.get("headers", ()))
            return

        if msg_type == "websocket.http.response.body":
            if not self._reject_started:
                msg = "websocket.http.response.start must precede websocket.http.response.body"
                raise RuntimeError(msg)
            chunk = message.get("body", b"")
            if chunk:
                self._reject_chunks.append(bytes(chunk))
            if not bool(message.get("more_body", False)):
                self._server_closed = True
                if handshake is not None and not handshake.done():
                    handshake.set_result(self._http_denial_outcome())
            return

        if msg_type == "websocket.send":
            if not self._accepted:
                msg = "websocket.accept must be sent before websocket.send"
                raise RuntimeError(msg)
            text = message.get("text")
            data = message.get("bytes")
            if outgoing is None:
                return
            await self._wait_for_space(outgoing)
            if text is not None:
                await outgoing.put({"type": "websocket.send", "text": str(text)})
            elif data is not None:
                await outgoing.put({"type": "websocket.send", "bytes": bytes(data)})
            else:
                msg = "websocket.send requires either 'text' or 'bytes'"
                raise ValueError(msg)
            return

        if msg_type == "websocket.close":
            code = int(message.get("code", 1000))
            reason = str(message.get("reason") or "")
            self._server_closed = True
            if not self._accepted and handshake is not None and not handshake.done():
                handshake.set_result(_HandshakeOutcome(kind="close", close_code=code, close_reason=reason))
            else:
                if self._accepted:
                    self._close_code = code
                    self._close_reason = reason
                    self._closed = True
                if outgoing is not None:
                    await outgoing.put({"type": "websocket.close", "code": code, "reason": reason})
            return

        msg = f"Unsupported ASGI WebSocket message type: {msg_type!r}"
        raise RuntimeError(msg)

    async def _wait_for_space(self, outgoing: asyncio.Queue[dict[str, Any]]) -> None:
        """Hold a server frame while the test has ``max_unread_frames`` frames unread and is still connected."""
        limit = self._max_unread_frames
        while limit is not None and outgoing.qsize() >= limit and not self._client_disconnected:
            self._space.clear()
            await self._space.wait()

    async def _run_app(self) -> None:
        """Run the mounted ASGI application and settle handshake or outgoing queues on exit."""
        handshake = self._handshake_future
        outgoing = self._outgoing
        try:
            await self._app(self._scope, self._asgi_receive, self._asgi_send)
        except BaseException as exc:
            if isinstance(exc, Exception):
                self._server_exception = exc
                if handshake is not None and not handshake.done():
                    handshake.set_result(_HandshakeOutcome(kind="server_error"))
                return
            if not self._closing and handshake is not None and not handshake.done():
                handshake.set_result(_HandshakeOutcome(kind="close", close_code=1006, close_reason=""))
            raise
        finally:
            self._server_closed = True
            if handshake is not None and not handshake.done():
                handshake.set_result(
                    self._http_denial_outcome()
                    if self._reject_started
                    else _HandshakeOutcome(kind="close", close_code=1006, close_reason="")
                )
            if outgoing is not None:
                await outgoing.put(_TASK_DONE_EVENT)


class SyncWebSocketTestSession:
    """Synchronous facade over ``AsyncWebSocketTestSession`` backed by an owning ``asyncio.Runner``."""

    __test__: ClassVar[bool] = False
    __slots__ = ("_runner", "_session")

    def __init__(self, session: AsyncWebSocketTestSession, runner: asyncio.Runner) -> None:
        """Bind a synchronous test session facade to ``session`` and ``runner``."""
        self._session = session
        self._runner = runner

    @property
    def accepted_subprotocol(self) -> str | None:
        """Subprotocol selected by the server in ``websocket.accept``, if any."""
        return self._session.accepted_subprotocol

    @property
    def accepted_headers(self) -> Mapping[str, str]:
        """Case-insensitive view of headers returned by ``websocket.accept``."""
        return self._session.accepted_headers

    @property
    def close_code(self) -> int | None:
        """WebSocket close code recorded from server or client closure, if closed."""
        return self._session.close_code

    @property
    def close_reason(self) -> str | None:
        """WebSocket close reason recorded from server or client closure, if closed."""
        return self._session.close_reason

    @property
    def closed(self) -> bool:
        """Return ``True`` once the WebSocket session has closed."""
        return self._session.closed

    def send_text(self, data: str) -> None:
        """Send a UTF-8 text frame synchronously."""
        self._runner.run(self._session.send_text(data))

    def send_bytes(self, data: bytes) -> None:
        """Send a binary frame synchronously."""
        self._runner.run(self._session.send_bytes(data))

    def send_json(self, data: Any) -> None:
        """Encode ``data`` via ``encode_json`` and send it as a text frame synchronously."""
        self._runner.run(self._session.send_json(data))

    def receive_text(self, *, timeout: float | None = 5.0) -> str:
        """Receive the next text frame synchronously."""
        return self._runner.run(self._session.receive_text(timeout=timeout))

    def receive_bytes(self, *, timeout: float | None = 5.0) -> bytes:
        """Receive the next binary frame synchronously."""
        return self._runner.run(self._session.receive_bytes(timeout=timeout))

    def receive_json(self, *, timeout: float | None = 5.0) -> Any:
        """Receive and decode the next JSON frame synchronously."""
        return self._runner.run(self._session.receive_json(timeout=timeout))

    def close(self, code: int = 1000, reason: str = "") -> None:
        """Send ``websocket.disconnect`` if still open and wait for the server task to finish."""
        self._runner.run(self._session.close(code=code, reason=reason))
