"""Worker-side bridge for general ASGI 3.0 WebSocket ingress over reserved handler IDs."""

import asyncio
import inspect
import logging
import struct
import threading
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from datetime import timedelta
from typing import Any, Protocol
from urllib.parse import unquote

import msgspec

from vertebra.server.dispatch.websocket import WebSocketRouteApp, WebSocketRouter
from vertebra.server.protocols.asgi._websocket import WebSocketHandshakeResult, run_asgi_websocket

__all__ = (
    "CHUNK_FLAG_FINAL",
    "FLAG_FINAL",
    "FLAG_HEADERS_SENT",
    "FLAG_STREAMING",
    "OP_BINARY",
    "OP_CLOSE",
    "OP_OPEN",
    "OP_TEXT",
    "OUT_BINARY",
    "OUT_CLOSE",
    "OUT_TEXT",
    "AsgiWebSocketRegistry",
    "AsgiWebSocketRequest",
    "AsgiWebSocketTarget",
    "WebSocketCloseCodePolicy",
    "WebSocketHandshakeOutcome",
    "WebSocketSecurityPolicy",
    "WebSocketSessionRecheckPolicy",
)

logger = logging.getLogger(__name__)

OP_OPEN: int = 1
OP_TEXT: int = 2
OP_BINARY: int = 3
OP_CLOSE: int = 4

CHUNK_FLAG_FINAL: int = 1 << 0

OUT_TEXT: int = 1
OUT_BINARY: int = 2
OUT_CLOSE: int = 3

FLAG_STREAMING: int = 1 << 0
FLAG_FINAL: int = 1 << 1
FLAG_HEADERS_SENT: int = 1 << 4

_OUT_CHUNK_BYTES: int = 32 * 1024
_INCOMING_QUEUE_MAX: int = 64
_OUTGOING_QUEUE_MAX: int = 64
_MAX_PENDING_CLIENT_BYTES: int = 64 * 1024 * 1024
_OP_HEADER_STRUCT = struct.Struct("<BQ")
_OPEN_META_STRUCT = struct.Struct("<BHH")
_U32_LE_STRUCT = struct.Struct("<I")
_OUT_DATA_HEADER_STRUCT = struct.Struct("<BBI")
_OUT_CLOSE_HEADER_STRUCT = struct.Struct("<BHH")
_U16_LE_STRUCT = struct.Struct("<H")
_SENTINEL: dict[str, Any] = {"type": "__vertebra.ws.eof__"}
_SESSION_OWNERS: dict[int, tuple["AsgiWebSocketRegistry", asyncio.AbstractEventLoop]] = {}
_SESSION_OWNERS_LOCK = threading.Lock()


class WebSocketCloseCodePolicy(Protocol):
    """Structural contract for WebSocket security close codes."""

    @property
    def unauthenticated(self) -> int:
        """Close code used when a WebSocket handshake lacks valid authentication."""
        ...


class WebSocketHandshakeOutcome(Protocol):
    """Structural contract for the outcome of a WebSocket handshake verification."""

    @property
    def authorized(self) -> bool:
        """Whether the WebSocket handshake was authorized."""
        ...

    @property
    def authorization(self) -> Any:
        """Resolved authorization metadata when the handshake succeeded."""
        ...

    @property
    def close_code(self) -> int | None:
        """Optional WebSocket close code when the handshake was rejected."""
        ...

    @property
    def reason(self) -> str | None:
        """Optional human-readable rejection reason."""
        ...


class WebSocketSecurityPolicy(Protocol):
    """Structural contract for WebSocket handshake security verification.

    Policies may optionally expose ``refresh_interval`` and
    ``verify_active_session(authorization)`` (checked via ``getattr``) to
    enable periodic active-session rechecks in ``AsgiWebSocketRegistry``.
    """

    @property
    def close_codes(self) -> WebSocketCloseCodePolicy:
        """Configured WebSocket close codes for security rejections."""
        ...

    async def verify_handshake(
        self,
        headers: Any,
        raw_query: bytes,
        *,
        route_name: str,
    ) -> WebSocketHandshakeOutcome:
        """Validate WebSocket origin, query parameters, and connect token."""
        ...


class WebSocketSessionRecheckPolicy(WebSocketSecurityPolicy, Protocol):
    """Optional structural contract for periodic active-session recheck policies."""

    @property
    def refresh_interval(self) -> timedelta | None:
        """Optional interval between periodic active-session validity checks."""
        ...

    async def verify_active_session(self, authorization: Any) -> WebSocketHandshakeOutcome:
        """Re-verify an active WebSocket session's authorization state."""
        ...


class AsgiWebSocketTarget(msgspec.Struct, frozen=True):
    """Resolved ASGI 3.0 application entry capable of serving WebSocket connections."""

    app: Any
    root_path: str = ""
    lifespan_state: Mapping[str, Any] | None = None
    ws_security_config: WebSocketSecurityPolicy | None = None
    ws_route_name: str | None = None


class AsgiWebSocketRequest(msgspec.Struct, frozen=True):
    """Snapshot of one ingress-to-worker WebSocket bridge operation."""

    request_id: int
    path: str
    raw_path: bytes
    raw_query: bytes
    headers: Sequence[tuple[bytes, bytes]]
    http_version: str
    tls: bool
    client: tuple[str, int] | None
    body: bytes


type SubmitRawFn = Callable[[int, int, bytes], None]
type SubmitRejectionFn = Callable[[int, int, list[tuple[bytes, bytes]], bytes], None]
type SubmitStreamFn = Callable[[int, int, int, Sequence[tuple[bytes | str, bytes | str]] | None, bytes], None]


class AsgiWebSocketRegistry:
    """Routes ingress WebSocket operations to root or mounted ASGI 3.0 applications.

    RSGI mounts register as `RsgiWebSocketApp` targets, which serve the RSGI WebSocket
    protocol through the same ASGI session. Paths whose longest covering mount cannot
    serve WebSockets (WSGI) are rejected with 404 instead of reaching a shorter mount.

    A session belongs to the registry and event loop that handled its `OP_OPEN`. A free-threaded
    embedded server runs one registry per Python worker thread, and those threads share one
    request queue, so a later operation can reach a registry that does not own its connection.
    That registry forwards the operation to the owner's event loop.
    """

    __slots__ = (
        "_max_message_bytes",
        "_mounted_targets",
        "_root_target",
        "_sessions",
        "_submit_raw",
        "_submit_rejection",
        "_submit_stream",
        "_tasks",
        "_websocket_router",
        "_ws_route_name",
        "_ws_security_config",
    )

    def __init__(
        self,
        *,
        root_target: AsgiWebSocketTarget | None = None,
        mounted_targets: Sequence[tuple[str, AsgiWebSocketTarget]] = (),
        blocked_prefixes: Sequence[str] = (),
        submit_raw: SubmitRawFn,
        submit_rejection: SubmitRejectionFn,
        submit_stream: SubmitStreamFn,
        max_message_bytes: int = _MAX_PENDING_CLIENT_BYTES,
        ws_security_config: WebSocketSecurityPolicy | None = None,
        ws_route_name: str | None = None,
        websocket_router: WebSocketRouter | None = None,
    ) -> None:
        """Initialize the registry with WebSocket targets and transport response callbacks.

        Args:
            root_target: Application serving paths no mount covers.
            mounted_targets: `(prefix, target)` pairs for mounts that serve WebSockets.
            blocked_prefixes: Prefixes of mounts that never serve WebSockets; paths they
                cover are rejected with 404.
            submit_raw: Callback submitting a raw status and body.
            submit_rejection: Callback submitting a pre-upgrade HTTP rejection.
            submit_stream: Callback submitting an open-request stream frame.
            max_message_bytes: Largest reassembled client message.
            ws_security_config: Handshake security applied when a target sets none.
            ws_route_name: Route name passed to handshake security when a target sets none.
            websocket_router: Native WebSocket routes, matched before any mount or the root
                target; their handlers apply their own handshake security.
        """
        self._websocket_router = websocket_router
        self._root_target = root_target
        normalized: list[tuple[str, AsgiWebSocketTarget | None]] = []
        for prefix, target in mounted_targets:
            clean = prefix.rstrip("/")
            if clean:
                normalized.append((clean, target))
        for prefix in blocked_prefixes:
            clean = prefix.rstrip("/")
            if clean:
                normalized.append((clean, None))
        normalized.sort(key=lambda item: len(item[0]), reverse=True)
        self._mounted_targets = tuple(normalized)
        self._submit_raw = submit_raw
        self._submit_rejection = submit_rejection
        self._submit_stream = submit_stream
        self._max_message_bytes = max_message_bytes
        self._ws_security_config = ws_security_config
        self._ws_route_name = ws_route_name
        self._sessions: dict[int, _ActiveSession] = {}
        self._tasks: set[asyncio.Task[None]] = set()

    @property
    def active_count(self) -> int:
        """Return the number of currently active WebSocket sessions."""
        return len(self._sessions)

    async def handle(self, req: AsgiWebSocketRequest) -> None:
        """Dispatch one decoded ingress WebSocket operation."""
        body = req.body
        if len(body) < _OP_HEADER_STRUCT.size:
            self._submit_raw(req.request_id, 400, b"malformed websocket op")
            return
        op, conn_id = _OP_HEADER_STRUCT.unpack_from(body, 0)
        payload = body[_OP_HEADER_STRUCT.size :]
        if op == OP_OPEN:
            await self._handle_open(req, conn_id, payload)
            return
        if conn_id not in self._sessions:
            with _SESSION_OWNERS_LOCK:
                owner = _SESSION_OWNERS.get(conn_id)
            if owner is not None:
                await self._forward(owner, req)
                return
        if op in (OP_TEXT, OP_BINARY):
            await self._handle_frame(req.request_id, conn_id, op, payload)
        elif op == OP_CLOSE:
            await self._handle_close(req.request_id, conn_id, payload)
        else:
            self._submit_raw(req.request_id, 400, b"unknown websocket op")

    async def close_all(self, code: int = 1001, reason: str = "Server shutting down") -> None:
        """Signal disconnect to every active session and wait briefly for tasks to settle."""
        sessions = list(self._sessions.values())
        self._sessions.clear()
        for session in sessions:
            _release_session_owner(session.conn_id, self, session.loop)
            session.closed = True
            watcher = session.watcher_task
            if watcher is not None and not watcher.done():
                watcher.cancel()
            self._enqueue_disconnect_nowait(session, code, reason)
        tasks = [task for task in self._tasks if not task.done()]
        if not tasks:
            return
        _, pending = await asyncio.wait(tasks, timeout=2.0)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    async def _forward(
        self, owner: tuple["AsgiWebSocketRegistry", asyncio.AbstractEventLoop], req: AsgiWebSocketRequest
    ) -> None:
        """Run one operation on the registry and event loop that own its connection."""
        registry, loop = owner
        operation = registry.handle(req)
        try:
            future = asyncio.run_coroutine_threadsafe(operation, loop)
        except RuntimeError:
            operation.close()
            self._submit_raw(req.request_id, 410, b"")
            return
        try:
            await asyncio.wrap_future(future)
        except RuntimeError:
            self._submit_raw(req.request_id, 410, b"")
            return
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if current is not None and current.cancelling() > 0:
                raise
            self._submit_raw(req.request_id, 410, b"")
            return

    def _drop_session(self, conn_id: int) -> "_ActiveSession | None":
        """Remove a session from this registry and from the process-wide owner map."""
        session = self._sessions.pop(conn_id, None)
        if session is not None:
            _release_session_owner(session.conn_id, self, session.loop)
            watcher = session.watcher_task
            if watcher is not None and not watcher.done() and watcher is not asyncio.current_task():
                watcher.cancel()
        return session

    def _resolve_target(self, raw_path: bytes) -> tuple[AsgiWebSocketTarget, str, bytes, str] | None:
        """Match a native route first, then the longest mount prefix on a segment boundary, then root."""
        raw_str = raw_path.decode("latin-1")
        if self._websocket_router is not None:
            matched = self._websocket_router.match(unquote(raw_str or "/"))
            if matched is not None:
                prefix = matched.entry.root_path
                stripped_raw = (raw_str[len(prefix) :] if prefix and raw_str.startswith(prefix) else raw_str) or "/"
                route_target = AsgiWebSocketTarget(app=WebSocketRouteApp(matched), root_path=prefix)
                return route_target, matched.path, stripped_raw.encode("latin-1"), prefix
        for prefix, target in self._mounted_targets:
            if raw_str == prefix or raw_str.startswith(prefix + "/"):
                if target is None:
                    return None
                stripped_raw = raw_str[len(prefix) :] or "/"
                stripped_bytes = stripped_raw.encode("latin-1")
                return target, unquote(stripped_raw), stripped_bytes, prefix
        if self._root_target is None:
            return None
        root_prefix = self._root_target.root_path.rstrip("/")
        if root_prefix and (raw_str == root_prefix or raw_str.startswith(root_prefix + "/")):
            stripped_raw = raw_str[len(root_prefix) :] or "/"
            return self._root_target, unquote(stripped_raw), stripped_raw.encode("latin-1"), root_prefix
        return self._root_target, unquote(raw_str or "/"), raw_path or b"/", root_prefix

    async def _handle_open(self, req: AsgiWebSocketRequest, conn_id: int, payload: bytes) -> None:
        """Start an ASGI WebSocket application task, answer handshake, and pump outbound frames."""
        parsed = _decode_open_meta(payload)
        if parsed is None:
            self._submit_raw(req.request_id, 400, b"malformed websocket open")
            return
        open_tls, server_host, server_port, open_raw_path = parsed
        effective_raw_path = open_raw_path or req.raw_path or req.path.encode("latin-1")
        resolved = self._resolve_target(effective_raw_path)
        if resolved is None:
            self._submit_rejection(req.request_id, 404, [], b"Not Found")
            return
        target, decoded_path, scoped_raw_path, root_path = resolved
        if isinstance(target.app, WebSocketRouteApp):
            security_config = None
        else:
            security_config = (
                target.ws_security_config if target.ws_security_config is not None else self._ws_security_config
            )
        authorization = None
        if security_config is not None:
            route_name = target.ws_route_name or self._ws_route_name or decoded_path
            handshake = await security_config.verify_handshake(
                req.headers,
                req.raw_query,
                route_name=route_name,
            )
            if not handshake.authorized:
                close_code = (
                    handshake.close_code
                    if handshake.close_code is not None
                    else security_config.close_codes.unauthenticated
                )
                self._emit_security_close(req.request_id, close_code, handshake.reason or "")
                return
            authorization = handshake.authorization
        http_version = "2" if req.http_version.startswith("2") else "1.1"
        subprotocols = _extract_subprotocols(req.headers)
        state = dict(target.lifespan_state) if target.lifespan_state else {}
        if authorization is not None:
            state["websocket_authorization"] = authorization
        scope: dict[str, Any] = {
            "type": "websocket",
            "asgi": {"version": "3.0", "spec_version": "2.4"},
            "http_version": http_version,
            "scheme": "wss" if (req.tls or open_tls) else "ws",
            "path": decoded_path,
            "raw_path": scoped_raw_path,
            "query_string": req.raw_query,
            "root_path": root_path,
            "headers": req.headers,
            "client": req.client if req.client is not None else ("127.0.0.1", 0),
            "server": (server_host, server_port),
            "subprotocols": subprotocols,
            "state": state,
            "extensions": {"websocket.http.response": {}},
        }
        loop = asyncio.get_running_loop()
        incoming: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=_INCOMING_QUEUE_MAX)
        outgoing: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=_OUTGOING_QUEUE_MAX)
        handshake_future: asyncio.Future[WebSocketHandshakeResult] = loop.create_future()
        session = _ActiveSession(conn_id, req.request_id, incoming, outgoing, loop)
        self._sessions[conn_id] = session
        with _SESSION_OWNERS_LOCK:
            _SESSION_OWNERS[conn_id] = (self, loop)

        app_task = loop.create_task(
            self._drive_app(target.app, scope, incoming, outgoing, handshake_future),
            name=f"vertebra.asgi_ws.app.{conn_id}",
        )
        session.app_task = app_task
        self._track_task(app_task)

        try:
            decision = await handshake_future
        except asyncio.CancelledError:
            self._drop_session(conn_id)
            app_task.cancel()
            with suppress(Exception, asyncio.CancelledError):
                await app_task
            self._submit_rejection(req.request_id, 503, [], b"Service Unavailable")
            return

        if not decision.accepted:
            self._drop_session(conn_id)
            self._submit_rejection(req.request_id, decision.status, decision.headers, decision.body)
            return

        accept_headers: list[tuple[bytes, bytes]] = list(decision.headers)
        if decision.subprotocol:
            accept_headers.append((b"sec-websocket-protocol", decision.subprotocol.encode("latin-1")))
        try:
            self._submit_stream(
                req.request_id,
                101,
                FLAG_HEADERS_SENT | FLAG_STREAMING,
                accept_headers,
                b"",
            )
        except ConnectionResetError:
            self._drop_session(conn_id)
            session.closed = True
            self._enqueue_disconnect_nowait(session, 1006, "")
            return
        except Exception:
            logger.exception("Failed to submit WebSocket accept stream header for conn_id=%d", conn_id)
            self._drop_session(conn_id)
            session.closed = True
            self._enqueue_disconnect_nowait(session, 1011, "Internal error")
            return

        pump_task = loop.create_task(
            self._pump_outgoing(session),
            name=f"vertebra.asgi_ws.out.{conn_id}",
        )
        self._track_task(pump_task)
        if security_config is not None:
            refresh_interval = getattr(security_config, "refresh_interval", None)
            verify_active_session = getattr(security_config, "verify_active_session", None)
            if (
                isinstance(refresh_interval, timedelta)
                and refresh_interval > timedelta(0)
                and callable(verify_active_session)
            ):
                interval_seconds = refresh_interval.total_seconds()
                watcher_task = loop.create_task(
                    self._watch_session_validity(
                        session,
                        security_config,
                        authorization,
                        interval_seconds,
                        scope_state=state,
                    ),
                    name=f"vertebra.asgi_ws.recheck.{conn_id}",
                )
                session.watcher_task = watcher_task
                self._track_task(watcher_task)

    def _session_is_active(self, session: "_ActiveSession") -> bool:
        return not session.closed and self._sessions.get(session.conn_id) is session

    async def _watch_session_validity(
        self,
        session: "_ActiveSession",
        security_config: WebSocketSecurityPolicy,
        authorization: Any,
        interval_seconds: float,
        *,
        scope_state: dict[str, Any] | None = None,
    ) -> None:
        """Periodically re-verify an active WebSocket session and close cleanly on revocation or failure."""
        verify_active_session: (
            Callable[[Any], Awaitable[WebSocketHandshakeOutcome] | WebSocketHandshakeOutcome] | None
        ) = getattr(security_config, "verify_active_session", None)
        if not callable(verify_active_session):
            return
        try:
            while self._session_is_active(session):
                await asyncio.sleep(interval_seconds)
                if not self._session_is_active(session):
                    return
                try:
                    result = verify_active_session(authorization)
                    outcome: WebSocketHandshakeOutcome = await result if inspect.isawaitable(result) else result
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception(
                        "WebSocket active session recheck failed for conn_id=%d",
                        session.conn_id,
                    )
                    if self._session_is_active(session):
                        self._close_session_from_recheck(
                            session,
                            1011,
                            "WebSocket session verification failed",
                        )
                    return
                if not self._session_is_active(session):
                    return
                if not outcome.authorized:
                    close_code = (
                        outcome.close_code
                        if outcome.close_code is not None
                        else security_config.close_codes.unauthenticated
                    )
                    self._close_session_from_recheck(
                        session,
                        close_code,
                        outcome.reason or "",
                    )
                    return
                if outcome.authorization is not None:
                    authorization = outcome.authorization
                    if isinstance(scope_state, dict):
                        scope_state["websocket_authorization"] = outcome.authorization
        except asyncio.CancelledError:
            return

    def _close_session_from_recheck(self, session: "_ActiveSession", close_code: int, reason: str) -> None:
        """Emit an outbound WebSocket close frame and enqueue a disconnect event for the app."""
        if session.closed:
            return
        session.closed = True
        self._drop_session(session.conn_id)
        close_event: dict[str, Any] = {"type": "websocket.close", "code": close_code, "reason": reason}
        try:
            session.outgoing.put_nowait(close_event)
        except asyncio.QueueFull:
            with suppress(asyncio.QueueEmpty):
                session.outgoing.get_nowait()
            with suppress(asyncio.QueueFull):
                session.outgoing.put_nowait(close_event)
        self._enqueue_disconnect_nowait(session, close_code, reason)

    async def _drive_app(
        self,
        app: Any,
        scope: dict[str, Any],
        incoming: asyncio.Queue[dict[str, Any]],
        outgoing: asyncio.Queue[dict[str, Any]],
        handshake_future: asyncio.Future[WebSocketHandshakeResult],
    ) -> None:
        """Run the ASGI application callable and signal EOF on exit."""
        try:
            await run_asgi_websocket(
                app,
                scope,
                incoming=incoming,
                outgoing=outgoing,
                handshake_future=handshake_future,
            )
        except asyncio.CancelledError:
            if not handshake_future.done():
                handshake_future.set_result(WebSocketHandshakeResult(accepted=False, status=503, body=b""))
            raise
        except Exception:
            logger.exception("Unhandled exception in ASGI WebSocket application for path %r", scope.get("path"))
            if not handshake_future.done():
                handshake_future.set_result(
                    WebSocketHandshakeResult(accepted=False, status=500, body=b"Internal Server Error")
                )
            else:
                with suppress(asyncio.QueueFull):
                    outgoing.put_nowait({"type": "websocket.close", "code": 1011, "reason": ""})
        finally:
            await outgoing.put(_SENTINEL)

    async def _pump_outgoing(self, session: "_ActiveSession") -> None:
        """Forward outbound ASGI WebSocket messages onto the open response stream."""
        sent_final = False
        try:
            while True:
                msg = await session.outgoing.get()
                if msg is _SENTINEL:
                    break
                msg_type = msg.get("type")
                if msg_type == "websocket.send":
                    text = msg.get("text")
                    if text is not None:
                        sent_ok = self._emit_data_chunks(session.open_request_id, OUT_TEXT, text.encode("utf-8"))
                    else:
                        raw = msg.get("bytes")
                        sent_ok = self._emit_data_chunks(
                            session.open_request_id,
                            OUT_BINARY,
                            bytes(raw) if raw is not None else b"",
                        )
                    if not sent_ok:
                        session.closed = True
                        self._enqueue_disconnect_nowait(session, 1006, "")
                        sent_final = True
                        break
                elif msg_type == "websocket.close":
                    code = int(msg.get("code", 1000))
                    reason_bytes = str(msg.get("reason") or "").encode("utf-8")[:123]
                    record = _OUT_CLOSE_HEADER_STRUCT.pack(OUT_CLOSE, code, len(reason_bytes)) + reason_bytes
                    with suppress(ConnectionResetError):
                        self._submit_stream(
                            session.open_request_id,
                            0,
                            FLAG_STREAMING | FLAG_FINAL,
                            None,
                            record,
                        )
                    sent_final = True
                    session.closed = True
                    self._enqueue_disconnect_nowait(session, code, reason_bytes.decode("utf-8", errors="replace"))
                    break
        except asyncio.CancelledError:
            sent_final = True
            raise
        finally:
            self._drop_session(session.conn_id)
            if not sent_final:
                try:
                    with suppress(ConnectionResetError, RuntimeError):
                        self._submit_stream(session.open_request_id, 0, FLAG_STREAMING | FLAG_FINAL, None, b"")
                except Exception:
                    logger.exception("Failed to submit WebSocket end-of-stream frame for conn_id=%d", session.conn_id)

    def _emit_security_close(self, request_id: int, code: int, reason: str) -> None:
        """Close a rejected WebSocket handshake stream immediately with the configured close code."""
        reason_bytes = reason.encode("utf-8")[:123]
        record = _OUT_CLOSE_HEADER_STRUCT.pack(OUT_CLOSE, code, len(reason_bytes)) + reason_bytes
        with suppress(ConnectionResetError):
            self._submit_stream(
                request_id,
                101,
                FLAG_HEADERS_SENT | FLAG_STREAMING,
                [],
                b"",
            )
            self._submit_stream(
                request_id,
                0,
                FLAG_STREAMING | FLAG_FINAL,
                None,
                record,
            )

    def _emit_data_chunks(self, open_request_id: int, kind: int, data: bytes) -> bool:
        """Encode and submit one outbound text or binary WebSocket message in bounded chunks."""
        if not data:
            record = _OUT_DATA_HEADER_STRUCT.pack(kind, CHUNK_FLAG_FINAL, 0)
            try:
                self._submit_stream(open_request_id, 0, FLAG_STREAMING, None, record)
            except ConnectionResetError:
                return False
            return True
        total = len(data)
        offset = 0
        while offset < total:
            end = min(offset + _OUT_CHUNK_BYTES, total)
            flags = CHUNK_FLAG_FINAL if end == total else 0
            chunk = data[offset:end]
            record = _OUT_DATA_HEADER_STRUCT.pack(kind, flags, len(chunk)) + chunk
            try:
                self._submit_stream(open_request_id, 0, FLAG_STREAMING, None, record)
            except ConnectionResetError:
                return False
            offset = end
        return True

    async def _handle_frame(self, request_id: int, conn_id: int, op: int, payload: bytes) -> None:
        """Reassemble client frame chunks and deliver onto the session incoming queue."""
        session = self._sessions.get(conn_id)
        if session is None or session.closed:
            self._submit_raw(request_id, 410, b"")
            return
        if not payload:
            self._submit_raw(request_id, 400, b"missing chunk flags")
            return
        chunk_flags = payload[0]
        chunk_data = payload[1:]
        is_final = bool(chunk_flags & CHUNK_FLAG_FINAL)
        if session.pending_op == 0 and is_final:
            raw_msg = chunk_data
        else:
            if session.pending_op not in (0, op):
                session.pending_op = 0
                session.pending_chunks.clear()
                session.pending_bytes = 0
                self._submit_raw(request_id, 400, b"mismatched chunk kind")
                return
            if session.pending_bytes + len(chunk_data) > self._max_message_bytes:
                session.pending_op = 0
                session.pending_chunks.clear()
                session.pending_bytes = 0
                self._submit_raw(request_id, 413, b"message too big")
                return
            session.pending_op = op
            session.pending_chunks.append(chunk_data)
            session.pending_bytes += len(chunk_data)
            if not is_final:
                self._submit_raw(request_id, 204, b"")
                return
            raw_msg = b"".join(session.pending_chunks)
            session.pending_op = 0
            session.pending_chunks.clear()
            session.pending_bytes = 0

        if op == OP_TEXT:
            try:
                event: dict[str, Any] = {"type": "websocket.receive", "text": raw_msg.decode("utf-8")}
            except UnicodeDecodeError:
                self._submit_raw(request_id, 400, b"invalid utf-8")
                return
        else:
            event = {"type": "websocket.receive", "bytes": raw_msg}

        await session.incoming.put(event)
        self._submit_raw(request_id, 204, b"")

    async def _handle_close(self, request_id: int, conn_id: int, payload: bytes) -> None:
        """Deliver a client disconnect event to the session and reply 204."""
        code = 1000
        reason = ""
        if len(payload) >= _U16_LE_STRUCT.size:
            (code,) = _U16_LE_STRUCT.unpack_from(payload, 0)
            if len(payload) > _U16_LE_STRUCT.size:
                reason = payload[_U16_LE_STRUCT.size :].decode("utf-8", errors="replace")
        session = self._drop_session(conn_id)
        if session is not None and not session.closed:
            session.closed = True
            self._enqueue_disconnect_nowait(session, code, reason)
        self._submit_raw(request_id, 204, b"")

    def _enqueue_disconnect_nowait(self, session: "_ActiveSession", code: int, reason: str) -> None:
        """Enqueue a disconnect event without blocking, evicting one stale item if full."""
        event: dict[str, Any] = {"type": "websocket.disconnect", "code": code, "reason": reason}
        try:
            session.incoming.put_nowait(event)
        except asyncio.QueueFull:
            with suppress(asyncio.QueueEmpty):
                session.incoming.get_nowait()
            with suppress(asyncio.QueueFull):
                session.incoming.put_nowait(event)

    def _track_task(self, task: asyncio.Task[None]) -> None:
        """Keep a strong reference to a session task until completion."""
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)


class _ActiveSession:
    """Mutable per-connection state owned exclusively by one asyncio event loop."""

    __slots__ = (
        "app_task",
        "closed",
        "conn_id",
        "incoming",
        "loop",
        "open_request_id",
        "outgoing",
        "pending_bytes",
        "pending_chunks",
        "pending_op",
        "watcher_task",
    )

    def __init__(
        self,
        conn_id: int,
        open_request_id: int,
        incoming: asyncio.Queue[dict[str, Any]],
        outgoing: asyncio.Queue[dict[str, Any]],
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        self.conn_id = conn_id
        self.open_request_id = open_request_id
        self.incoming = incoming
        self.outgoing = outgoing
        self.loop = loop
        self.pending_op: int = 0
        self.pending_chunks: list[bytes] = []
        self.pending_bytes: int = 0
        self.closed = False
        self.app_task: asyncio.Task[None] | None = None
        self.watcher_task: asyncio.Task[None] | None = None


def _release_session_owner(conn_id: int, registry: AsgiWebSocketRegistry, loop: asyncio.AbstractEventLoop) -> None:
    """Remove a session owner entry only when it still matches `(registry, loop)`."""
    with _SESSION_OWNERS_LOCK:
        current = _SESSION_OWNERS.get(conn_id)
        if current is not None and current[0] is registry and current[1] is loop:
            _SESSION_OWNERS.pop(conn_id, None)


def _decode_open_meta(payload: bytes) -> tuple[bool, str, int, bytes] | None:
    """Decode `(secure, server_host, server_port, raw_path)` from an `OP_OPEN` body payload."""
    if len(payload) < _OPEN_META_STRUCT.size:
        return None
    open_flags, server_port, host_len = _OPEN_META_STRUCT.unpack_from(payload, 0)
    host_end = _OPEN_META_STRUCT.size + host_len
    if len(payload) < host_end + _U32_LE_STRUCT.size:
        return None
    server_host = payload[_OPEN_META_STRUCT.size : host_end].decode("utf-8", errors="replace") or "127.0.0.1"
    (raw_path_len,) = _U32_LE_STRUCT.unpack_from(payload, host_end)
    path_start = host_end + _U32_LE_STRUCT.size
    path_end = path_start + raw_path_len
    if len(payload) < path_end:
        return None
    return bool(open_flags & 1), server_host, server_port, payload[path_start:path_end]


def _extract_subprotocols(headers: Sequence[tuple[bytes, bytes]]) -> list[str]:
    """Parse client-offered `sec-websocket-protocol` header tokens in offer order."""
    subprotocols: list[str] = []
    for name, value in headers:
        if name.lower() != b"sec-websocket-protocol":
            continue
        decoded = value.decode("latin-1")
        for token in decoded.split(","):
            stripped = token.strip()
            if stripped:
                subprotocols.append(stripped)
    return subprotocols
