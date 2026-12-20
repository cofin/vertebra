"""ASGI 3.0 WebSocket and optional Streamable HTTP mount serving Agent Client Protocol (ACP)."""

import contextlib
import hashlib
import logging
import secrets
import threading
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from typing import Any, cast

import msgspec

from vertebra.agent.acp.connection import ACPConnection, ACPProtocolError
from vertebra.agent.acp.models import (
    ACP_RESOURCE_NOT_FOUND,
    ACPClientCapabilities,
    ACPImplementationInfo,
)
from vertebra.agent.acp.service import ACPConnectionStateSnapshot, ACPService
from vertebra.agent.core.awaitables import aclose_quietly
from vertebra.agent.core.context import AgentContext, CallerIdentity, LoweredHeaders
from vertebra.agent.core.sse import SseEventIdSequence, SseFrame, SseStreamBroker, StreamLimitExceededError
from vertebra.agent.core.sse_cache import CacheSseStreamBroker
from vertebra.agent.core.validation import match_allowed_host, origin_allowed
from vertebra.cache import AsyncCacheStore
from vertebra.framework.security.websocket import (
    WebSocketSecurityConfig,
    extract_websocket_handshake,
)
from vertebra.utils.concurrency import TaskGroup, run_sync
from vertebra.utils.serializers import decode_json, encode_json_bytes, to_json_builtins
from vertebra.utils.validation import FrozenDict

__all__ = (
    "ACPMount",
    "AsgiWebSocketACPTransport",
)

logger = logging.getLogger(__name__)

type _ASGIReceive = Callable[[], Awaitable[Mapping[str, Any]]]
type _ASGISend = Callable[[Mapping[str, Any]], Awaitable[None]]

_ACP_SESSION_HEADER = "acp-session-id"
_ACP_SESSION_HEADER_BYTES = b"acp-session-id"
_MAX_HTTP_SESSIONS = 10_000


class AsgiWebSocketACPTransport:
    """Full-duplex ``ACPTransport`` over an accepted ASGI WebSocket connection."""

    def __init__(self, receive: _ASGIReceive, send: _ASGISend) -> None:
        self._receive = receive
        self._send = send
        self._closed = False

    @property
    def is_disconnected(self) -> bool:
        """Return True once the WebSocket peer has disconnected or been closed."""
        return self._closed

    async def send(self, payload: bytes) -> None:
        """Send one UTF-8 JSON-RPC text frame on the WebSocket."""
        if self._closed:
            return
        await self._send({"type": "websocket.send", "text": payload.decode("utf-8")})

    async def receive(self) -> AsyncIterator[bytes]:
        """Yield incoming WebSocket text/bytes frames until disconnect."""
        while not self._closed:
            event = await self._receive()
            event_type = event.get("type")
            if event_type == "websocket.disconnect":
                self._closed = True
                break
            if event_type != "websocket.receive":
                continue
            text = event.get("text")
            if isinstance(text, str):
                yield text.encode("utf-8")
            else:
                raw = event.get("bytes")
                if isinstance(raw, (bytes, bytearray)):
                    yield bytes(raw)

    async def aclose(self) -> None:
        """Close the WebSocket cleanly with code 1000 if still open."""
        if self._closed:
            return
        self._closed = True
        try:
            await self._send({"type": "websocket.close", "code": 1000})
        except Exception:
            logger.debug("ACP WebSocket close frame skipped on already-closed connection", exc_info=True)


class ACPMount:
    """ASGI 3.0 callable mounting an ``ACPService`` over WebSocket and optional Streamable HTTP."""

    def __init__(
        self,
        service: ACPService,
        *,
        route_name: str = "acp",
        ws_security: WebSocketSecurityConfig | None = None,
    ) -> None:
        self.service = service
        self.route_name = route_name
        self.ws_security = ws_security if ws_security is not None else service.config.ws_security
        self._http_sessions: dict[str, _HttpACPSession] = {}
        self._http_sessions_lock = threading.Lock()
        self._http_session_store: AsyncCacheStore | None = None
        self._owned_cache_sse_broker: CacheSseStreamBroker | None = None
        self._shared_closed = False
        if service.config.cache_url is not None:
            ttl_seconds = service.config.http_session_ttl_seconds
            self._http_session_store = AsyncCacheStore(
                service.config.cache_url,
                key_prefix="vtb:acp:http:",
                default_ttl=ttl_seconds,
            )
            cache_sse_broker = CacheSseStreamBroker(
                cache_url=service.config.cache_url,
                key_prefix="vtb:acp:sse:",
                ttl_seconds=ttl_seconds,
            )
            self._owned_cache_sse_broker = cache_sse_broker
            self._sse_broker: SseStreamBroker = cache_sse_broker
        else:
            self._sse_broker = SseStreamBroker()
        self._sse_event_ids = SseEventIdSequence("acp-evt")

    async def __call__(self, scope: Mapping[str, Any], receive: _ASGIReceive, send: _ASGISend) -> None:
        """Dispatch ASGI ``websocket`` and ``http`` scopes for ACP."""
        scope_type = scope.get("type")
        if scope_type == "websocket":
            await self._handle_websocket(scope, receive, send)
            return
        if scope_type == "http":
            await self._handle_http(scope, receive, send)
            return
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)

    async def aclose(self) -> None:
        """Close local HTTP sessions and any owned shared cache resources."""
        with self._http_sessions_lock:
            sessions = list(self._http_sessions.values())
            self._http_sessions.clear()
        delete_shared = self._http_session_store is None
        for session in sessions:
            await self._close_http_session(session, delete_shared=delete_shared)
        if not self._shared_closed:
            self._shared_closed = True
            if self._owned_cache_sse_broker is not None:
                await run_sync(self._owned_cache_sse_broker.close)
            if self._http_session_store is not None:
                await self._http_session_store.aclose()
        await self.service.aclose()

    async def _handle_websocket(self, scope: Mapping[str, Any], receive: _ASGIReceive, send: _ASGISend) -> None:
        first_event = await receive()
        if first_event.get("type") != "websocket.connect":
            return

        raw_headers = scope.get("headers") or ()
        headers = self._extract_headers(scope)

        if "host" in headers.duplicates or not match_allowed_host(
            headers.get("host"), self.service.config.allowed_hosts
        ):
            await send({"type": "websocket.close", "code": 4403, "reason": "Host not allowed"})
            return

        context = AgentContext.from_scope(dict(scope), identity_source=self.service.config.identity_source)
        if self.ws_security is not None:
            query_string = scope.get("query_string") or b""
            handshake = await extract_websocket_handshake(
                raw_headers,
                query_string,
                self.ws_security,
                route_name=self.route_name,
            )
            if not handshake.authorized or handshake.authorization is None:
                await send(
                    {
                        "type": "websocket.close",
                        "code": handshake.close_code or self.ws_security.close_codes.unauthenticated,
                        "reason": handshake.reason or "Unauthorized",
                    }
                )
                return
            auth = handshake.authorization
            context = AgentContext(
                identity=CallerIdentity(
                    user_id=auth.subject_id,
                    auth_scheme="jwt",
                    additional_claims=FrozenDict(auth.claims),
                ),
                metadata={"headers": dict(headers)},
            )
        else:
            if "origin" in headers.duplicates or not origin_allowed(
                headers.get("origin"),
                headers.get("host"),
                self.service.config.allowed_origins,
            ):
                await send({"type": "websocket.close", "code": 4403, "reason": "Origin not allowed"})
                return
            if self.service.config.require_authentication and not context.identity.is_authenticated:
                await send({"type": "websocket.close", "code": 4401, "reason": "Authentication required"})
                return

        await send({"type": "websocket.accept"})
        transport = AsgiWebSocketACPTransport(receive, send)
        await self.service.serve_connection(transport, context=context)

    async def _handle_http(self, scope: Mapping[str, Any], receive: _ASGIReceive, send: _ASGISend) -> None:
        if not self.service.config.enable_http_transport:
            await self._send_json(
                send,
                426,
                {
                    "error": "Upgrade Required",
                    "detail": "Connect to this ACP endpoint over WebSocket.",
                },
                extra_headers=[(b"upgrade", b"websocket"), (b"connection", b"Upgrade")],
            )
            return

        headers = self._extract_headers(scope)
        if "host" in headers.duplicates or not match_allowed_host(
            headers.get("host"), self.service.config.allowed_hosts
        ):
            await self._send_json(send, 403, {"error": "Forbidden", "detail": "Host not allowed"})
            return

        if "origin" in headers.duplicates or not origin_allowed(
            headers.get("origin"),
            headers.get("host"),
            self.service.config.allowed_origins,
        ):
            await self._send_json(send, 403, {"error": "Forbidden", "detail": "Origin not allowed"})
            return

        context = AgentContext.from_scope(dict(scope), identity_source=self.service.config.identity_source)
        if self.service.config.require_authentication and not context.identity.is_authenticated:
            await self._send_json(send, 401, {"error": "Unauthorized", "detail": "Authentication required"})
            return

        method = str(scope.get("method") or "GET").upper()
        if method == "POST":
            await self._handle_http_post(headers, context, receive, send)
            return
        if method == "GET":
            await self._handle_http_get(headers, context, receive, send)
            return
        if method == "DELETE":
            await self._handle_http_delete(headers, context, send)
            return
        await self._send_json(
            send,
            405,
            {"error": "Method Not Allowed", "detail": f"HTTP method {method} is not supported for ACP."},
            extra_headers=[(b"allow", b"POST, GET, DELETE")],
        )

    async def _handle_http_post(
        self,
        headers: LoweredHeaders,
        context: AgentContext,
        receive: _ASGIReceive,
        send: _ASGISend,
    ) -> None:
        max_bytes = self.service.config.max_message_bytes
        raw_content_length = headers.get("content-length")
        if raw_content_length is not None:
            try:
                declared_length = int(raw_content_length.strip())
            except ValueError:
                declared_length = -1
            if declared_length > max_bytes:
                await self._send_json(
                    send,
                    413,
                    {"error": "Payload Too Large", "detail": f"Message exceeded max size of {max_bytes} bytes"},
                )
                return

        if _ACP_SESSION_HEADER in headers.duplicates:
            await self._send_jsonrpc_error(send, 400, None, -32600, "Duplicate ACP-Session-Id header")
            return

        raw_body = await self._read_http_body(receive, max_bytes=max_bytes)
        if raw_body is None:
            await self._send_json(
                send,
                413,
                {"error": "Payload Too Large", "detail": f"Message exceeded max size of {max_bytes} bytes"},
            )
            return

        frame = raw_body.strip()
        if not frame:
            await self._send_jsonrpc_error(send, 400, None, -32700, "Parse error")
            return

        try:
            decoded = decode_json(frame)
        except msgspec.DecodeError:
            await self._send_jsonrpc_error(send, 400, None, -32700, "Parse error")
            return

        if isinstance(decoded, list):
            await self._send_jsonrpc_error(send, 400, None, -32600, "JSON-RPC batch requests are not supported by ACP")
            return

        if not isinstance(decoded, Mapping):
            await self._send_jsonrpc_error(send, 400, None, -32600, "Invalid Request")
            return

        if decoded.get("jsonrpc") != "2.0":
            await self._send_jsonrpc_error(send, 400, None, -32600, "Invalid Request: jsonrpc must be '2.0'")
            return

        rpc_method = decoded.get("method")
        if not isinstance(rpc_method, str) or not rpc_method:
            await self._send_jsonrpc_error(send, 400, None, -32600, "Invalid Request: missing method")
            return

        is_notification = "id" not in decoded
        req_id: str | int | None = None
        if not is_notification:
            raw_id = decoded["id"]
            if isinstance(raw_id, bool) or not isinstance(raw_id, (str, int)):
                await self._send_jsonrpc_error(
                    send,
                    400,
                    None,
                    -32600,
                    "Invalid Request: request id must be a string or integer",
                )
                return
            req_id = raw_id

        raw_params = decoded.get("params")
        if raw_params is None:
            params: dict[str, Any] = {}
        elif isinstance(raw_params, Mapping):
            params = dict(raw_params)
        else:
            await self._send_jsonrpc_error(send, 400, req_id, -32602, "Invalid params: expected JSON object")
            return

        caller_owner = context.identity.owner_key()
        header_session_id = (headers.get(_ACP_SESSION_HEADER) or "").strip()
        session: _HttpACPSession | None = None
        created_new = False

        if header_session_id:
            session = await self._get_http_session(header_session_id, context)
            if session is None:
                await self._send_jsonrpc_error(
                    send,
                    404,
                    req_id,
                    ACP_RESOURCE_NOT_FOUND,
                    f"ACP HTTP session not found: {header_session_id}",
                )
                return
        elif is_notification:
            await self._send_empty(send, 202)
            return
        elif rpc_method == "initialize":
            with self._http_sessions_lock:
                at_capacity = len(self._http_sessions) >= _MAX_HTTP_SESSIONS
            if at_capacity:
                await self._evict_expired_local_http_sessions()
                with self._http_sessions_lock:
                    at_capacity = len(self._http_sessions) >= _MAX_HTTP_SESSIONS
            if at_capacity:
                await self._send_json(
                    send,
                    503,
                    {"error": "Service Unavailable", "detail": "ACP HTTP session capacity exceeded"},
                )
                return
            session = self._create_http_session(context, caller_owner)
            created_new = True
        else:
            await self._send_jsonrpc_error(
                send,
                200,
                req_id,
                -32600,
                "ACP connection must be initialized before invoking session methods",
            )
            return

        session_headers = [(_ACP_SESSION_HEADER_BYTES, session.session_token.encode("ascii"))]

        if is_notification:
            on_notification = session.connection._on_notification
            if on_notification is not None:
                await on_notification(rpc_method, params)
            await self._flush_shared_sse_broker()
            await self._send_empty(send, 202, extra_headers=session_headers)
            return

        if session.in_flight >= self.service.config.max_pending_requests:
            await self._send_jsonrpc_error(
                send,
                200,
                req_id,
                -32000,
                "Too many concurrent ACP requests",
                extra_headers=session_headers if not created_new else (),
            )
            return

        on_request = session.connection._on_request
        if on_request is None:
            if created_new:
                await self._close_http_session(session)
            await self._send_jsonrpc_error(
                send,
                200,
                req_id,
                -32601,
                f"Method not found: {rpc_method}",
                extra_headers=() if created_new else session_headers,
            )
            return

        session.in_flight += 1
        try:
            result = await on_request(rpc_method, params)
        except ACPProtocolError as exc:
            if created_new:
                await self._close_http_session(session)
            await self._send_jsonrpc_error(
                send,
                200,
                req_id,
                exc.code,
                exc.message,
                data=exc.data,
                extra_headers=() if created_new else session_headers,
            )
            return
        except Exception as exc:
            logger.exception("Unhandled error in ACP HTTP request handler for %s", rpc_method)
            if created_new:
                await self._close_http_session(session)
            await self._send_jsonrpc_error(
                send,
                200,
                req_id,
                -32603,
                f"Internal error: {type(exc).__name__}",
                extra_headers=() if created_new else session_headers,
            )
            return
        finally:
            session.in_flight -= 1

        if created_new:
            self._sse_broker.open_topic(session.session_token, owner_id=session.owner_key)
            with self._http_sessions_lock:
                self._http_sessions[session.session_token] = session

        await self._flush_shared_sse_broker()

        await self._send_json(
            send,
            200,
            {"jsonrpc": "2.0", "id": req_id, "result": result},
            extra_headers=session_headers,
        )

    async def _handle_http_get(
        self,
        headers: LoweredHeaders,
        context: AgentContext,
        receive: _ASGIReceive,
        send: _ASGISend,
    ) -> None:
        accept_types = _parse_accept_header(headers.get("accept"))
        if "text/event-stream" not in accept_types:
            await self._send_json(
                send,
                406,
                {"error": "Not Acceptable", "detail": "Accept header must include text/event-stream."},
            )
            return

        if _ACP_SESSION_HEADER in headers.duplicates:
            await self._send_json(send, 400, {"error": "Bad Request", "detail": "Duplicate ACP-Session-Id header."})
            return

        session_token = (headers.get(_ACP_SESSION_HEADER) or "").strip()
        if not session_token:
            await self._send_json(send, 400, {"error": "Bad Request", "detail": "Missing ACP-Session-Id header."})
            return

        session = await self._get_http_session(session_token, context)
        if session is None:
            await self._send_json(
                send,
                404,
                {"error": "Not Found", "detail": f"ACP HTTP session not found: {session_token}"},
            )
            return

        last_event_id = (headers.get("last-event-id") or "").strip()
        try:
            stream = self._sse_broker.open_stream(
                session.session_token,
                owner_id=session.owner_key,
                last_event_id=last_event_id,
            )
        except StreamLimitExceededError as exc:
            await self._send_json(send, 503, {"error": "Service Unavailable", "detail": str(exc)})
            return

        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    (b"content-type", b"text/event-stream"),
                    (b"cache-control", b"no-cache"),
                    (b"connection", b"keep-alive"),
                    (_ACP_SESSION_HEADER_BYTES, session.session_token.encode("ascii")),
                ],
            }
        )
        try:
            async with TaskGroup() as tg:

                async def _watch_disconnect() -> None:
                    while True:
                        try:
                            event = await receive()
                        except BaseException:
                            logger.debug("ACP SSE disconnect watcher exited after receive exception", exc_info=True)
                            return
                        event_type = event.get("type")
                        if event_type == "http.disconnect":
                            tg.cancel()
                            return
                        if event_type == "http.request":
                            continue
                        return

                async def _pump_stream() -> None:
                    try:
                        async for chunk in stream:
                            await send({"type": "http.response.body", "body": chunk, "more_body": True})
                        await send({"type": "http.response.body", "body": b"", "more_body": False})
                    finally:
                        tg.cancel()

                tg.start_soon(_watch_disconnect)
                tg.start_soon(_pump_stream)
        finally:
            await aclose_quietly(stream)

    async def _handle_http_delete(
        self,
        headers: LoweredHeaders,
        context: AgentContext,
        send: _ASGISend,
    ) -> None:
        if _ACP_SESSION_HEADER in headers.duplicates:
            await self._send_json(send, 400, {"error": "Bad Request", "detail": "Duplicate ACP-Session-Id header."})
            return

        session_token = (headers.get(_ACP_SESSION_HEADER) or "").strip()
        if not session_token:
            await self._send_json(send, 400, {"error": "Bad Request", "detail": "Missing ACP-Session-Id header."})
            return

        caller_owner = context.identity.owner_key()
        if self._http_session_store is None:
            session: _HttpACPSession | None = None
            with self._http_sessions_lock:
                existing = self._http_sessions.get(session_token)
                if existing is not None and existing.owner_key == caller_owner:
                    session = self._http_sessions.pop(session_token)

            if session is None:
                await self._send_json(
                    send,
                    404,
                    {"error": "Not Found", "detail": f"ACP HTTP session not found: {session_token}"},
                )
                return

            await self._close_http_session(session)
            await self._send_empty(send, 204)
            return

        cache_key = _http_session_cache_key(session_token)
        raw = await self._http_session_store.get(cache_key)
        if raw is None:
            await self._evict_local_http_session(session_token)
            await self._send_json(
                send,
                404,
                {"error": "Not Found", "detail": f"ACP HTTP session not found: {session_token}"},
            )
            return

        try:
            record = decode_json(raw, type=_SharedHttpSessionRecord)
        except msgspec.DecodeError:
            await self._http_session_store.delete(cache_key)
            await self._evict_local_http_session(session_token)
            await self._send_json(
                send,
                404,
                {"error": "Not Found", "detail": f"ACP HTTP session not found: {session_token}"},
            )
            return

        if record.owner_key != caller_owner:
            await self._send_json(
                send,
                404,
                {"error": "Not Found", "detail": f"ACP HTTP session not found: {session_token}"},
            )
            return

        await self._http_session_store.delete(cache_key)
        with self._http_sessions_lock:
            local_session = self._http_sessions.pop(session_token, None)
        if local_session is not None:
            await self._close_http_session(local_session, delete_shared=True)
        else:
            self._sse_broker.close_session(session_token)
        await self._flush_shared_sse_broker()
        await self._send_empty(send, 204)

    async def _handle_lifespan(self, receive: _ASGIReceive, send: _ASGISend) -> None:
        while True:
            event = await receive()
            event_type = event.get("type")
            if event_type == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            elif event_type == "lifespan.shutdown":
                await self.aclose()
                await send({"type": "lifespan.shutdown.complete"})
                return

    def _create_http_session(self, context: AgentContext, owner_key: str | None) -> "_HttpACPSession":
        session_token = f"acp-http-{secrets.token_urlsafe(24)}"
        transport = _HttpACPTransport(session_token, self._sse_broker, self._sse_event_ids)
        on_state_change = self._build_state_change_callback(session_token, owner_key, context)
        connection = self.service.build_connection(
            transport,
            context=context,
            on_state_change=on_state_change,
        )
        connection._closed_inbound = True
        return _HttpACPSession(
            session_token=session_token,
            owner_key=owner_key,
            connection=connection,
            transport=transport,
        )

    async def _get_http_session(self, session_token: str, context: AgentContext) -> "_HttpACPSession | None":
        owner_key = context.identity.owner_key()
        now = time.monotonic()
        ttl = self.service.config.http_session_ttl_seconds
        expired_local: _HttpACPSession | None = None
        with self._http_sessions_lock:
            session = self._http_sessions.get(session_token)
            if (
                session is not None
                and self._http_session_store is None
                and session.in_flight == 0
                and now - session.last_accessed >= ttl
            ):
                expired_local = self._http_sessions.pop(session_token, None)
                session = None
            elif session is not None and session.owner_key == owner_key:
                session.last_accessed = now

        if expired_local is not None:
            await self._close_http_session(expired_local, delete_shared=True)

        if self._http_session_store is None:
            if session is None or session.owner_key != owner_key:
                return None
            return session

        if session is not None and session.owner_key != owner_key:
            return None

        cache_key = _http_session_cache_key(session_token)
        raw = await self._http_session_store.get(cache_key)
        if raw is None:
            if session is not None:
                await self._evict_local_http_session(session_token)
            return None

        try:
            record = decode_json(raw, type=_SharedHttpSessionRecord)
        except msgspec.DecodeError:
            await self._http_session_store.delete(cache_key)
            if session is not None:
                await self._evict_local_http_session(session_token)
            else:
                self._sse_broker.close_session(session_token)
            return None

        if record.owner_key != owner_key:
            return None

        touched = await self._http_session_store.touch(cache_key)
        if not touched:
            if session is not None:
                await self._evict_local_http_session(session_token)
            else:
                self._sse_broker.close_session(session_token)
            return None

        if session is not None:
            snapshot = ACPConnectionStateSnapshot(
                initialized=record.initialized,
                authenticated=record.authenticated,
                client_capabilities=record.client_capabilities,
                client_info=record.client_info,
                connection_id=record.connection_id,
            )
            self.service.restore_connection_state(session.connection, snapshot)
            return session

        return self._materialize_shared_http_session(session_token, record, context)

    def _build_state_change_callback(
        self,
        session_token: str,
        owner_key: str | None,
        context: AgentContext,
    ) -> Callable[[ACPConnectionStateSnapshot], Awaitable[None]] | None:
        if self._http_session_store is None:
            return None
        serialized_metadata = _serialize_context_metadata(context.metadata)

        async def _persist_state(snapshot: ACPConnectionStateSnapshot) -> None:
            record = _SharedHttpSessionRecord(
                owner_key=owner_key,
                initialized=snapshot.initialized,
                authenticated=snapshot.authenticated,
                client_capabilities=snapshot.client_capabilities,
                client_info=snapshot.client_info,
                connection_id=snapshot.connection_id,
                context_metadata=serialized_metadata,
            )
            await self._save_shared_http_session(session_token, record)

        return _persist_state

    async def _save_shared_http_session(self, session_token: str, record: "_SharedHttpSessionRecord") -> None:
        if self._http_session_store is None:
            return
        await self._http_session_store.set(
            _http_session_cache_key(session_token),
            encode_json_bytes(record),
        )

    def _materialize_shared_http_session(
        self,
        session_token: str,
        record: "_SharedHttpSessionRecord",
        context: AgentContext,
    ) -> "_HttpACPSession":
        restored_context = context.fork()
        if record.context_metadata:
            merged_metadata = dict(record.context_metadata)
            merged_metadata.update(restored_context.metadata)
            restored_context.metadata = merged_metadata
        initial_state = ACPConnectionStateSnapshot(
            initialized=record.initialized,
            authenticated=record.authenticated,
            client_capabilities=record.client_capabilities,
            client_info=record.client_info,
            connection_id=record.connection_id,
        )
        transport = _HttpACPTransport(session_token, self._sse_broker, self._sse_event_ids)
        on_state_change = self._build_state_change_callback(session_token, record.owner_key, restored_context)
        connection = self.service.build_connection(
            transport,
            context=restored_context,
            initial_state=initial_state,
            on_state_change=on_state_change,
        )
        connection._closed_inbound = True
        self._sse_broker.open_topic(session_token, owner_id=record.owner_key)
        candidate = _HttpACPSession(
            session_token=session_token,
            owner_key=record.owner_key,
            connection=connection,
            transport=transport,
        )
        with self._http_sessions_lock:
            existing = self._http_sessions.get(session_token)
            if existing is not None:
                return existing
            self._http_sessions[session_token] = candidate
            return candidate

    async def _evict_expired_local_http_sessions(self) -> int:
        now = time.monotonic()
        ttl = self.service.config.http_session_ttl_seconds
        expired: list[_HttpACPSession] = []
        with self._http_sessions_lock:
            for token, session in list(self._http_sessions.items()):
                if session.in_flight == 0 and now - session.last_accessed >= ttl:
                    self._http_sessions.pop(token, None)
                    expired.append(session)
        delete_shared = self._http_session_store is None
        for session in expired:
            await self._close_http_session(session, delete_shared=delete_shared)
        return len(expired)

    async def _evict_local_http_session(self, session_token: str) -> None:
        with self._http_sessions_lock:
            local_session = self._http_sessions.pop(session_token, None)
        if local_session is not None:
            await self._close_http_session(local_session, delete_shared=True)
        else:
            self._sse_broker.close_session(session_token)

    async def _flush_shared_sse_broker(self) -> None:
        broker = self._owned_cache_sse_broker
        if broker is None or broker._store.scheme in ("memory", "shm"):
            return
        await run_sync(broker.flush)

    async def _close_http_session(self, session: "_HttpACPSession", *, delete_shared: bool = True) -> None:
        session.transport._close_shared = delete_shared
        with contextlib.suppress(Exception):
            await self.service._cancel_connection_turns(session.connection)
        with contextlib.suppress(Exception):
            await self.service._cleanup_connection_sessions(session.connection)
        with contextlib.suppress(Exception):
            await session.connection.aclose()
        if delete_shared:
            self._sse_broker.close_session(session.session_token)
        else:
            self._sse_broker.disconnect(session.session_token)

    @staticmethod
    def _extract_headers(scope: Mapping[str, Any]) -> LoweredHeaders:
        raw_headers = scope.get("headers") or ()
        decoded_pairs = [
            (
                key.decode("latin-1") if isinstance(key, (bytes, bytearray)) else str(key),
                val.decode("latin-1") if isinstance(val, (bytes, bytearray)) else str(val),
            )
            for key, val in raw_headers
        ]
        return LoweredHeaders.from_pairs(decoded_pairs)

    @staticmethod
    async def _read_http_body(receive: _ASGIReceive, *, max_bytes: int) -> bytes | None:
        chunks: list[bytes] = []
        total = 0
        while True:
            event = await receive()
            if event.get("type") == "http.disconnect":
                break
            chunk = event.get("body") or b""
            if chunk:
                chunk_bytes = bytes(chunk)
                total += len(chunk_bytes)
                if total > max_bytes:
                    return None
                chunks.append(chunk_bytes)
            if not event.get("more_body", False):
                break
        return b"".join(chunks)

    @staticmethod
    async def _send_json(
        send: _ASGISend,
        status: int,
        payload: Any,
        *,
        extra_headers: tuple[tuple[bytes, bytes], ...] | list[tuple[bytes, bytes]] = (),
    ) -> None:
        body = encode_json_bytes(payload)
        headers: list[tuple[bytes, bytes]] = [
            (b"content-type", b"application/json"),
            *extra_headers,
            (b"content-length", str(len(body)).encode("ascii")),
        ]
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": body, "more_body": False})

    @staticmethod
    async def _send_jsonrpc_error(
        send: _ASGISend,
        status: int,
        req_id: Any,
        code: int,
        message: str,
        *,
        data: Any = None,
        extra_headers: tuple[tuple[bytes, bytes], ...] | list[tuple[bytes, bytes]] = (),
    ) -> None:
        error_obj: dict[str, Any] = {"code": code, "message": message}
        if data is not None:
            error_obj["data"] = data
        await ACPMount._send_json(
            send,
            status,
            {"jsonrpc": "2.0", "id": req_id, "error": error_obj},
            extra_headers=extra_headers,
        )

    @staticmethod
    async def _send_empty(
        send: _ASGISend,
        status: int,
        *,
        extra_headers: tuple[tuple[bytes, bytes], ...] | list[tuple[bytes, bytes]] = (),
    ) -> None:
        headers: list[tuple[bytes, bytes]] = [*extra_headers, (b"content-length", b"0")]
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": b"", "more_body": False})


class _HttpACPTransport:
    """Server-to-client ``ACPTransport`` adapter publishing outbound ACP notifications as SSE frames."""

    __slots__ = ("_broker", "_close_shared", "_closed", "_event_ids", "_session_token")

    def __init__(
        self,
        session_token: str,
        broker: SseStreamBroker,
        event_ids: SseEventIdSequence,
    ) -> None:
        self._session_token = session_token
        self._broker = broker
        self._event_ids = event_ids
        self._closed = False
        self._close_shared = True

    @property
    def is_disconnected(self) -> bool:
        """Return True once the HTTP session transport has been closed."""
        return self._closed

    async def send(self, payload: bytes) -> None:
        """Publish one serialized JSON-RPC notification frame to the session SSE stream."""
        if self._closed:
            return
        frame = SseFrame(id=self._event_ids.next(), event="message", data=payload)
        self._broker.publish(self._session_token, frame)

    def receive(self) -> AsyncIterator[bytes]:
        """Return an empty iterator because HTTP POST requests dispatch directly."""
        return _EmptyFrameIterator()

    async def aclose(self) -> None:
        """Mark the HTTP transport closed and terminate attached SSE streams."""
        if self._closed:
            return
        self._closed = True
        if self._close_shared:
            self._broker.close_session(self._session_token)
        else:
            self._broker.disconnect(self._session_token)


class _EmptyFrameIterator:
    """Empty async iterator used by unidirectional HTTP transports."""

    __slots__ = ()

    def __aiter__(self) -> "_EmptyFrameIterator":
        return self

    async def __anext__(self) -> bytes:
        raise StopAsyncIteration


class _SharedHttpSessionRecord(msgspec.Struct, frozen=True, kw_only=True):
    """JSON-serializable Streamable HTTP session record persisted in shared cache storage."""

    owner_key: str | None = None
    initialized: bool = False
    authenticated: bool = False
    client_capabilities: ACPClientCapabilities = msgspec.field(default_factory=ACPClientCapabilities)
    client_info: ACPImplementationInfo | None = None
    connection_id: str | None = None
    context_metadata: dict[str, Any] = msgspec.field(default_factory=dict)


def _http_session_cache_key(session_token: str) -> str:
    return hashlib.sha256(session_token.encode("utf-8")).hexdigest()


def _serialize_context_metadata(metadata: Mapping[str, Any]) -> dict[str, Any]:
    if not metadata:
        return {}
    return cast("dict[str, Any]", to_json_builtins(dict(metadata)))


class _HttpACPSession:
    """Mutable state tracking one active ACP Streamable HTTP transport session."""

    __slots__ = ("connection", "in_flight", "last_accessed", "owner_key", "session_token", "transport")

    def __init__(
        self,
        *,
        session_token: str,
        owner_key: str | None,
        connection: ACPConnection,
        transport: _HttpACPTransport,
    ) -> None:
        self.session_token = session_token
        self.owner_key = owner_key
        self.connection = connection
        self.transport = transport
        self.in_flight = 0
        self.last_accessed = time.monotonic()


def _parse_accept_header(raw_accept: str | None) -> tuple[str, ...]:
    if not raw_accept:
        return ()
    media_types: list[str] = []
    for part in raw_accept.split(","):
        media = part.split(";", 1)[0].strip().lower()
        if media:
            media_types.append(media)
    return tuple(media_types)
