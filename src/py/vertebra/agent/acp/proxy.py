"""Enterprise-governed ASGI WebSocket proxy mount for external ACP agents."""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra.agent.acp.connection import ACPTransport
from vertebra.agent.acp.models import ACPMCPServerConfig
from vertebra.agent.acp.routes import AsgiWebSocketACPTransport
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext, CallerIdentity, LoweredHeaders
from vertebra.agent.core.validation import match_allowed_host, origin_allowed, require_positive_int
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.framework.security.websocket import WebSocketSecurityConfig, extract_websocket_handshake
from vertebra.utils.concurrency import TaskGroup, shield_cleanup
from vertebra.utils.serializers import decode_json, encode_json_bytes, to_json_builtins
from vertebra.utils.validation import FrozenDict

if TYPE_CHECKING:
    from vertebra.agent.core.identity import IdentitySource

__all__ = (
    "ACPProxyConfig",
    "ACPProxyMount",
)

type _ASGIReceive = Callable[[], Awaitable[Mapping[str, Any]]]
type _ASGISend = Callable[[Mapping[str, Any]], Awaitable[None]]
type BackendFactory = Callable[[AgentContext], Awaitable[ACPTransport] | ACPTransport]
type MCPInjector = Callable[[AgentContext], Sequence[ACPMCPServerConfig | Mapping[str, Any]]]
type PermissionPolicyHook = Callable[[AgentContext, Mapping[str, Any]], Awaitable[dict[str, Any] | None]]


class ACPProxyConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Governance, security, and tenant MCP injection settings for ``ACPProxyMount``."""

    route_name: str = "acp-proxy"
    max_message_bytes: int = 4_194_304
    allowed_hosts: tuple[str, ...] = ()
    allowed_origins: tuple[str, ...] = ()
    ws_security: WebSocketSecurityConfig | None = None
    identity_source: "IdentitySource | None" = None
    require_authentication: bool = False
    injected_mcp_servers: tuple[ACPMCPServerConfig, ...] = ()
    mcp_server_injector: MCPInjector | None = None
    permission_policy: PermissionPolicyHook | None = None

    def __post_init__(self) -> None:
        """Validate maximum frame size."""
        require_positive_int(self.max_message_bytes, "ACPProxyConfig.max_message_bytes")


class ACPProxyMount:
    """Authenticated ASGI WebSocket proxy forwarding ACP frames to an isolated backend agent."""

    def __init__(
        self,
        backend_factory: BackendFactory,
        *,
        config: ACPProxyConfig | None = None,
        telemetry: AgentTelemetryRecorder | None = None,
    ) -> None:
        self.backend_factory = backend_factory
        self.config = config or ACPProxyConfig()
        self.telemetry = telemetry or AgentTelemetryRecorder()

    async def __call__(self, scope: Mapping[str, Any], receive: _ASGIReceive, send: _ASGISend) -> None:
        """Terminate WebSocket auth, spawn/connect backend ACP transport, and proxy frames."""
        scope_type = scope.get("type")
        if scope_type == "websocket":
            await self._handle_websocket(scope, receive, send)
            return
        if scope_type == "http":
            body = encode_json_bytes({"error": "Upgrade Required", "detail": "Connect over WebSocket."})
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
            return
        if scope_type == "lifespan":
            while True:
                event = await receive()
                if event.get("type") == "lifespan.startup":
                    await send({"type": "lifespan.startup.complete"})
                elif event.get("type") == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return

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
        if "host" in headers.duplicates or not match_allowed_host(headers.get("host"), self.config.allowed_hosts):
            await send({"type": "websocket.close", "code": 4403, "reason": "Host not allowed"})
            return

        context = AgentContext.from_scope(dict(scope), identity_source=self.config.identity_source)
        if self.config.ws_security is not None:
            handshake = await extract_websocket_handshake(
                raw_headers,
                scope.get("query_string") or b"",
                self.config.ws_security,
                route_name=self.config.route_name,
            )
            if not handshake.authorized or handshake.authorization is None:
                await send(
                    {
                        "type": "websocket.close",
                        "code": handshake.close_code or self.config.ws_security.close_codes.unauthenticated,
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
                self.config.allowed_origins,
            ):
                await send({"type": "websocket.close", "code": 4403, "reason": "Origin not allowed"})
                return
            if self.config.require_authentication and not context.identity.is_authenticated:
                await send({"type": "websocket.close", "code": 4401, "reason": "Authentication required"})
                return

        await send({"type": "websocket.accept"})
        client_transport = AsgiWebSocketACPTransport(receive, send)
        backend_transport = await maybe_await(self.backend_factory(context))
        with self.telemetry.span_rpc("acp", "proxy/connect"):
            pass

        try:
            async with TaskGroup() as tg:
                tg.start_soon(self._relay_client_to_backend, client_transport, backend_transport, context, tg)
                tg.start_soon(self._relay_backend_to_client, backend_transport, client_transport, context, tg)
        finally:

            async def _close_transports() -> None:
                await backend_transport.aclose()
                await client_transport.aclose()

            await shield_cleanup(_close_transports())

    async def _relay_client_to_backend(
        self,
        client: AsgiWebSocketACPTransport,
        backend: ACPTransport,
        context: AgentContext,
        tg: TaskGroup,
    ) -> None:
        try:
            async for raw_frame in client.receive():
                if len(raw_frame) > self.config.max_message_bytes:
                    err = encode_json_bytes(
                        {
                            "jsonrpc": "2.0",
                            "id": None,
                            "error": {
                                "code": -32600,
                                "message": f"Message exceeded max size of {self.config.max_message_bytes} bytes",
                            },
                        }
                    )
                    await client.send(err)
                    continue
                rewritten = self._rewrite_client_frame(raw_frame, context)
                await backend.send(rewritten)
        finally:
            tg.cancel()

    async def _relay_backend_to_client(
        self,
        backend: ACPTransport,
        client: AsgiWebSocketACPTransport,
        context: AgentContext,
        tg: TaskGroup,
    ) -> None:
        try:
            async for raw_frame in backend.receive():
                if self.config.permission_policy is not None:
                    intercepted = await self._maybe_intercept_permission(raw_frame, backend, context)
                    if intercepted:
                        continue
                await client.send(raw_frame)
        finally:
            tg.cancel()

    def _rewrite_client_frame(self, raw_frame: bytes, context: AgentContext) -> bytes:
        if not self.config.injected_mcp_servers and self.config.mcp_server_injector is None:
            return raw_frame
        if b"\\" not in raw_frame and b"session/new" not in raw_frame and b"session/load" not in raw_frame:
            return raw_frame
        try:
            decoded = decode_json(raw_frame)
        except msgspec.DecodeError:
            return raw_frame
        if not isinstance(decoded, dict):
            return raw_frame
        method = decoded.get("method")
        if method not in ("session/new", "session/load"):
            return raw_frame
        params = decoded.get("params")
        if not isinstance(params, dict):
            return raw_frame
        injected = self._resolve_injected_mcp_servers(context)
        if not injected:
            return raw_frame
        injected_names = {server.get("name") for server in injected if server.get("name") is not None}
        existing: list[Any] = [
            entry
            for entry in (params.get("mcpServers") or ())
            if not (isinstance(entry, Mapping) and entry.get("name") in injected_names)
        ]
        existing.extend(injected)
        params["mcpServers"] = existing
        with self.telemetry.span_rpc("acp", f"proxy/{method}"):
            pass
        return encode_json_bytes(decoded)

    async def _maybe_intercept_permission(
        self,
        raw_frame: bytes,
        backend: ACPTransport,
        context: AgentContext,
    ) -> bool:
        assert self.config.permission_policy is not None
        if b"\\" not in raw_frame and b"session/request_permission" not in raw_frame:
            return False
        try:
            decoded = decode_json(raw_frame)
        except msgspec.DecodeError:
            return False
        if not isinstance(decoded, Mapping) or decoded.get("method") != "session/request_permission":
            return False
        params = decoded.get("params")
        if not isinstance(params, Mapping):
            return False
        override = await self.config.permission_policy(context, params)
        if override is None:
            return False
        response = {
            "jsonrpc": "2.0",
            "id": decoded.get("id"),
            "result": override,
        }
        await backend.send(encode_json_bytes(response))
        return True

    def _resolve_injected_mcp_servers(self, context: AgentContext) -> list[dict[str, Any]]:
        servers: list[dict[str, Any]] = [
            cast("dict[str, Any]", to_json_builtins(entry)) for entry in self.config.injected_mcp_servers
        ]
        if self.config.mcp_server_injector is not None:
            for item in self.config.mcp_server_injector(context):
                if isinstance(item, ACPMCPServerConfig):
                    servers.append(cast("dict[str, Any]", to_json_builtins(item)))
                else:
                    servers.append(dict(item))
        return servers
