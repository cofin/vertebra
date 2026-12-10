"""ASGI 3.0 WebSocket mount serving Agent Client Protocol (ACP) over ``/acp``."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from typing import Any

from vertebra.agent.acp.service import ACPService
from vertebra.agent.core._validation import match_allowed_host, origin_allowed
from vertebra.agent.core.context import AgentContext, CallerIdentity, LoweredHeaders
from vertebra.framework.security.websocket import (
    WebSocketSecurityConfig,
    extract_websocket_handshake,
)
from vertebra.utils.serializers import encode_json_bytes
from vertebra.utils.validation import FrozenDict

__all__ = (
    "ACPMount",
    "AsgiWebSocketACPTransport",
)

logger = logging.getLogger(__name__)

type _ASGIReceive = Callable[[], Awaitable[Mapping[str, Any]]]
type _ASGISend = Callable[[Mapping[str, Any]], Awaitable[None]]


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
    """ASGI 3.0 callable mounting an ``ACPService`` over WebSocket (and 426 on plain HTTP)."""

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

    async def __call__(self, scope: Mapping[str, Any], receive: _ASGIReceive, send: _ASGISend) -> None:
        """Dispatch ASGI ``websocket`` and ``http`` scopes for ACP."""
        scope_type = scope.get("type")
        if scope_type == "websocket":
            await self._handle_websocket(scope, receive, send)
            return
        if scope_type == "http":
            await self._handle_http(send)
            return
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)

    async def _handle_websocket(self, scope: Mapping[str, Any], receive: _ASGIReceive, send: _ASGISend) -> None:
        first_event = await receive()
        if first_event.get("type") != "websocket.connect":
            return

        raw_headers = scope.get("headers") or ()
        decoded_pairs = [
            (
                key.decode("latin-1") if isinstance(key, (bytes, bytearray)) else str(key),
                val.decode("latin-1") if isinstance(val, (bytes, bytearray)) else str(val),
            )
            for key, val in raw_headers
        ]
        headers = LoweredHeaders.from_pairs(decoded_pairs)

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

    async def _handle_http(self, send: _ASGISend) -> None:
        body = encode_json_bytes(
            {
                "error": "Upgrade Required",
                "detail": "Connect to this ACP endpoint over WebSocket.",
            }
        )
        await send(
            {
                "type": "http.response.start",
                "status": 426,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"upgrade", b"websocket"),
                    (b"connection", b"Upgrade"),
                    (b"content-length", str(len(body)).encode("ascii")),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body, "more_body": False})

    async def _handle_lifespan(self, receive: _ASGIReceive, send: _ASGISend) -> None:
        while True:
            event = await receive()
            event_type = event.get("type")
            if event_type == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            elif event_type == "lifespan.shutdown":
                await self.service.aclose()
                await send({"type": "lifespan.shutdown.complete"})
                return
