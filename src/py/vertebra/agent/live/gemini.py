"""ASGI 3.0 WebSocket bridge for Gemini Live API with server-side credentials and tool dispatch."""

from __future__ import annotations

import contextlib
import logging
import os
import secrets
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, Protocol, runtime_checkable

import anyio
import anyio.abc
import msgspec

from vertebra._vertebra import AsyncGcpTokenCache
from vertebra.agent.agents import AgentGroup
from vertebra.agent.confirmation import ConfirmationGate, ConfirmationTicket
from vertebra.agent.core._async import maybe_await
from vertebra.agent.core._validation import (
    match_allowed_host,
    origin_allowed,
    require_positive_finite,
    require_positive_int,
    validate_allowed_host_patterns,
)
from vertebra.agent.core.context import AgentContext, CallerIdentity, LoweredHeaders
from vertebra.agent.core.guards import (
    BudgetExceededError,
    PermissionDeniedError,
    RateLimitExceededError,
)
from vertebra.agent.core.schema import Tool, ToolArgumentError, ToolCall
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.framework.security.websocket import WebSocketSecurityConfig, extract_websocket_handshake
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes, to_json_builtins
from vertebra.utils.validation import FrozenDict

if TYPE_CHECKING:
    from vertebra.agent.core.identity import IdentitySource
    from vertebra.agent.mcp.registry import ToolRegistry
    from vertebra.agent.runtime import AgentRuntime

__all__ = (
    "GeminiLiveBridge",
    "GeminiLiveConfig",
    "GeminiLiveUpstream",
    "GeminiLiveUpstreamFactory",
    "LiveToolApprovalHandler",
)

logger = logging.getLogger(__name__)

type _ASGIReceive = Callable[[], Awaitable[Mapping[str, Any]]]
type _ASGISend = Callable[[Mapping[str, Any]], Awaitable[None]]
type LiveToolApprovalHandler = Callable[
    [ConfirmationTicket, Tool, ToolCall, AgentContext],
    Awaitable[Literal["approve", "reject", "cancel"]] | Literal["approve", "reject", "cancel"],
]

_DEV_LIVE_ENDPOINT = (
    "wss://generativelanguage.googleapis.com/ws/"
    "google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent"
)


@runtime_checkable
class _TokenSnapshotProtocol(Protocol):
    """Minimal token snapshot surface compatible with ``AsyncGcpTokenCache``."""

    @property
    def access_token(self) -> str:
        """OAuth2 bearer access token."""
        ...

    @property
    def quota_project_id(self) -> str | None:
        """Optional Google Cloud quota project header value."""
        ...


@runtime_checkable
class _TokenCacheProtocol(Protocol):
    """Minimal async token cache surface compatible with ``AsyncGcpTokenCache``."""

    async def get_token(self) -> _TokenSnapshotProtocol:
        """Fetch or reuse a valid GCP bearer token snapshot."""
        ...


@runtime_checkable
class GeminiLiveUpstream(Protocol):
    """Bidirectional upstream WebSocket transport connected to Gemini Live API."""

    async def send(self, message: str | bytes) -> None:
        """Send one UTF-8 JSON text or binary frame upstream."""
        ...

    def __aiter__(self) -> AsyncIterator[str | bytes]:
        """Yield incoming text or binary frames from upstream until close."""
        ...

    async def close(self) -> None:
        """Close the upstream WebSocket connection cleanly."""
        ...


type GeminiLiveUpstreamFactory = Callable[
    [str, Mapping[str, str], AgentContext],
    Awaitable[GeminiLiveUpstream] | GeminiLiveUpstream,
]


class GeminiLiveConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration for mounting and proxying Gemini Live API WebSocket sessions."""

    path: str = "/agent/live"
    model: str = "gemini-4-live"
    api_key: str | None = None
    api_key_env: str = "GEMINI_API_KEY"
    vertexai: bool = False
    project: str | None = None
    location: str = "us-central1"
    system_instruction: str | None = None
    response_modalities: tuple[str, ...] = ("AUDIO",)
    allowed_hosts: tuple[str, ...] = ()
    allowed_origins: tuple[str, ...] = ()
    ws_security: WebSocketSecurityConfig | None = None
    identity_source: IdentitySource | None = None
    require_authentication: bool = False
    max_message_bytes: int = 4_194_304
    upstream_url: str | None = None
    open_timeout_s: float = 30.0
    route_name: str = "gemini-live"

    def __post_init__(self) -> None:
        """Validate path prefix, model name, modalities, host patterns, and limits."""
        if not self.path.startswith("/"):
            msg = f"GeminiLiveConfig.path must start with '/': {self.path!r}"
            raise ValueError(msg)
        if not self.model.strip():
            msg = "GeminiLiveConfig.model must be a non-empty string"
            raise ValueError(msg)
        if not self.response_modalities:
            msg = "GeminiLiveConfig.response_modalities must not be empty"
            raise ValueError(msg)
        require_positive_int(self.max_message_bytes, "GeminiLiveConfig.max_message_bytes")
        require_positive_finite(self.open_timeout_s, "GeminiLiveConfig.open_timeout_s")
        if self.allowed_hosts:
            validate_allowed_host_patterns(self.allowed_hosts, "GeminiLiveConfig.allowed_hosts")
        if self.vertexai and self.api_key is not None and self.project is not None:
            msg = "Use Google Cloud credentials with a Vertex AI project"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Omit API key material from diagnostic representations."""
        redacted_key = "'<redacted>'" if self.api_key else "None"
        return (
            f"GeminiLiveConfig(path={self.path!r}, model={self.model!r}, "
            f"api_key={redacted_key}, vertexai={self.vertexai!r}, "
            f"project={self.project!r}, location={self.location!r})"
        )


class GeminiLiveBridge:
    """ASGI 3.0 WebSocket bridge forwarding real-time audio/video/text to Gemini Live API.

    Keeps ``GEMINI_API_KEY`` and Vertex AI ADC credentials strictly server-side, enforces
    WebSocket handshake security prior to accepting inbound connections, sends the initial
    ``setup`` frame with tool declarations from ``ToolRegistry`` or ``AgentRuntime``, and
    intercepts upstream ``toolCall`` frames for server-side execution gated by
    ``ConfirmationGate``.
    """

    def __init__(
        self,
        config: GeminiLiveConfig | None = None,
        *,
        tool_registry: ToolRegistry | None = None,
        runtime: AgentRuntime | None = None,
        confirmation_gate: ConfirmationGate | None = None,
        approval_handler: LiveToolApprovalHandler | None = None,
        upstream_factory: GeminiLiveUpstreamFactory | None = None,
        token_cache: AsyncGcpTokenCache | _TokenCacheProtocol | None = None,
        telemetry: AgentTelemetryRecorder | None = None,
    ) -> None:
        self.config = config or GeminiLiveConfig()
        self.tool_registry = tool_registry
        self.runtime = runtime
        if confirmation_gate is not None:
            self.confirmation_gate = confirmation_gate
        elif runtime is not None:
            self.confirmation_gate = runtime.confirmation_gate
        elif tool_registry is not None and tool_registry.confirmation_gate is not None:
            self.confirmation_gate = tool_registry.confirmation_gate
        else:
            self.confirmation_gate = ConfirmationGate()
        self.approval_handler = approval_handler
        self.upstream_factory = upstream_factory
        self._token_cache: AsyncGcpTokenCache | _TokenCacheProtocol | None = token_cache
        self.telemetry = (
            telemetry
            if telemetry is not None
            else (runtime.telemetry if runtime is not None else AgentTelemetryRecorder())
        )

    async def __call__(self, scope: Mapping[str, Any], receive: _ASGIReceive, send: _ASGISend) -> None:
        """Dispatch ASGI ``websocket``, ``http``, and ``lifespan`` scopes."""
        scope_type = scope.get("type")
        if scope_type == "websocket":
            await self._handle_websocket(scope, receive, send)
            return
        if scope_type == "http":
            await self._handle_http(send)
            return
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)

    def resolve_upstream_url(self) -> str:
        """Resolve the Gemini Developer or Vertex AI Live WebSocket endpoint URL."""
        if self.config.upstream_url:
            return self.config.upstream_url
        if not self.config.vertexai:
            return _DEV_LIVE_ENDPOINT
        location = self.config.location or os.getenv("GOOGLE_CLOUD_LOCATION") or "us-central1"
        host = "aiplatform.googleapis.com" if location == "global" else f"{location}-aiplatform.googleapis.com"
        return f"wss://{host}/ws/google.cloud.aiplatform.v1beta1.LlmBidiService/BidiGenerateContent"

    async def resolve_upstream(self) -> tuple[str, dict[str, str]]:
        """Resolve upstream WebSocket URL and server-side authentication headers."""
        return await self._resolve_upstream_target(allow_missing_credentials=False)

    def build_setup_frame(self) -> dict[str, Any]:
        """Build the initial Gemini Live ``setup`` frame with model, modalities, instruction, and tools."""
        setup: dict[str, Any] = {
            "model": self._model_resource_name(),
            "generationConfig": {
                "responseModalities": list(self.config.response_modalities),
            },
        }
        instruction = self._effective_system_instruction()
        if instruction:
            setup["systemInstruction"] = {"parts": [{"text": instruction}]}
        tools = self._collect_tools()
        if tools:
            setup["tools"] = [
                {
                    "functionDeclarations": [
                        {
                            "name": tool.name,
                            "description": tool.description,
                            "parameters": tool.input_schema,
                        }
                        for tool in tools.values()
                    ]
                }
            ]
        return {"setup": setup}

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

        upstream: GeminiLiveUpstream | None = None
        client_disconnected = False
        close_code = 1000
        close_reason = ""
        upstream_write_lock = anyio.Lock()
        client_write_lock = anyio.Lock()

        try:
            upstream = await self._open_upstream(context)
            setup_frame = encode_json(self.build_setup_frame())
            async with upstream_write_lock:
                await upstream.send(setup_frame)

            async def relay_client_to_upstream(tg: anyio.abc.TaskGroup) -> None:
                nonlocal client_disconnected, close_code, close_reason
                assert upstream is not None
                try:
                    while True:
                        event = await receive()
                        event_type = event.get("type")
                        if event_type == "websocket.disconnect":
                            client_disconnected = True
                            break
                        if event_type != "websocket.receive":
                            continue
                        text = event.get("text")
                        if isinstance(text, str):
                            if len(text.encode("utf-8")) > self.config.max_message_bytes:
                                close_code = 1009
                                close_reason = "Message too big"
                                break
                            if self._is_client_setup_frame(text):
                                continue
                            async with upstream_write_lock:
                                await upstream.send(text)
                        else:
                            raw_bytes = event.get("bytes")
                            if isinstance(raw_bytes, (bytes, bytearray)):
                                payload_bytes = bytes(raw_bytes)
                                if len(payload_bytes) > self.config.max_message_bytes:
                                    close_code = 1009
                                    close_reason = "Message too big"
                                    break
                                if self._is_client_setup_frame(payload_bytes):
                                    continue
                                async with upstream_write_lock:
                                    await upstream.send(payload_bytes)
                except Exception:
                    logger.debug("Gemini Live browser reader exited with error", exc_info=True)
                finally:
                    tg.cancel_scope.cancel()

            async def relay_upstream_to_client(tg: anyio.abc.TaskGroup) -> None:
                assert upstream is not None
                try:
                    async for raw_frame in upstream:
                        intercepted = await self._maybe_handle_tool_call(
                            raw_frame,
                            upstream,
                            upstream_write_lock,
                            context,
                        )
                        if intercepted:
                            continue
                        async with client_write_lock:
                            if isinstance(raw_frame, str):
                                await send({"type": "websocket.send", "text": raw_frame})
                            else:
                                await send({"type": "websocket.send", "bytes": bytes(raw_frame)})
                except Exception:
                    logger.debug("Gemini Live upstream reader exited with error", exc_info=True)
                finally:
                    tg.cancel_scope.cancel()

            system = "gcp.vertex_ai" if self.config.vertexai else "gcp.gemini"
            with self.telemetry.span_model(
                self.config.model,
                system=system,
                operation="bidi_live",
                streaming=True,
            ):
                async with anyio.create_task_group() as tg:
                    tg.start_soon(relay_client_to_upstream, tg)
                    tg.start_soon(relay_upstream_to_client, tg)
        except Exception:
            logger.exception("Gemini Live session failed")
            close_code = 1011
            close_reason = "Upstream connection failed"
        finally:
            with anyio.CancelScope(shield=True):
                if upstream is not None:
                    await self._close_upstream(upstream)
                if not client_disconnected:
                    with contextlib.suppress(Exception):
                        close_msg: dict[str, Any] = {"type": "websocket.close", "code": close_code}
                        if close_reason:
                            close_msg["reason"] = close_reason
                        await send(close_msg)

    async def _handle_http(self, send: _ASGISend) -> None:
        body = encode_json_bytes(
            {
                "error": "Upgrade Required",
                "detail": "Connect to this Gemini Live endpoint over WebSocket.",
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
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _resolve_upstream_target(self, *, allow_missing_credentials: bool) -> tuple[str, dict[str, str]]:
        url = self.resolve_upstream_url()
        if not self.config.vertexai:
            api_key = self.config.api_key or os.getenv(self.config.api_key_env)
            if not api_key and self.config.api_key_env == "GEMINI_API_KEY":
                api_key = os.getenv("GOOGLE_API_KEY")
            if api_key:
                return url, {"x-goog-api-key": api_key}
            if allow_missing_credentials:
                return url, {}
            msg = f"Gemini Live requires an API key via api_key or {self.config.api_key_env}"
            raise ValueError(msg)

        if self.config.api_key:
            return url, {"x-goog-api-key": self.config.api_key}
        if self._token_cache is None:
            if allow_missing_credentials:
                return url, {}
            self._token_cache = AsyncGcpTokenCache()
        snapshot = await self._token_cache.get_token()
        headers = {"Authorization": f"Bearer {snapshot.access_token}"}
        if snapshot.quota_project_id:
            headers["x-goog-user-project"] = snapshot.quota_project_id
        return url, headers

    async def _open_upstream(self, context: AgentContext) -> GeminiLiveUpstream:
        if self.upstream_factory is not None:
            url, headers = await self._resolve_upstream_target(allow_missing_credentials=True)
            return await maybe_await(self.upstream_factory(url, headers, context))
        url, headers = await self._resolve_upstream_target(allow_missing_credentials=False)
        ws_mod = ensure_module("websockets", package="websockets", extra="acp")
        upstream: GeminiLiveUpstream = await ws_mod.connect(
            url,
            additional_headers=headers or None,
            open_timeout=self.config.open_timeout_s,
            max_size=self.config.max_message_bytes,
        )
        return upstream

    def _model_resource_name(self) -> str:
        model = self.config.model.strip()
        if not self.config.vertexai:
            return model if model.startswith("models/") else f"models/{model}"
        if model.startswith("projects/"):
            return model
        project = self.config.project or os.getenv("GOOGLE_CLOUD_PROJECT")
        location = self.config.location or os.getenv("GOOGLE_CLOUD_LOCATION") or "us-central1"
        if not project:
            msg = "Vertex AI Live requires a Google Cloud project"
            raise ValueError(msg)
        return f"projects/{project}/locations/{location}/publishers/google/models/{model}"

    def _effective_system_instruction(self) -> str:
        if self.config.system_instruction:
            return self.config.system_instruction
        if self.runtime is None:
            return ""
        agent = self.runtime.agent
        if isinstance(agent, AgentGroup):
            default_member = agent.get_agent(agent.default_agent)
            return default_member.system_instruction if default_member is not None else ""
        return agent.system_instruction

    def _collect_tools(self) -> dict[str, Tool]:
        tools: dict[str, Tool] = {}
        if self.runtime is not None:
            agent = self.runtime.agent
            if isinstance(agent, AgentGroup):
                default_member = agent.get_agent(agent.default_agent)
                if default_member is not None:
                    for item in default_member.list_tools():
                        tools[item.name] = item
            else:
                for item in agent.list_tools():
                    tools[item.name] = item
        if self.tool_registry is not None:
            for item in self.tool_registry.list_tools():
                tools[item.name] = item
        return tools

    async def _maybe_handle_tool_call(
        self,
        raw_frame: str | bytes,
        upstream: GeminiLiveUpstream,
        upstream_write_lock: anyio.Lock,
        context: AgentContext,
    ) -> bool:
        try:
            decoded = decode_json(raw_frame)
        except msgspec.DecodeError:
            return False
        if not isinstance(decoded, Mapping):
            return False
        tool_call_obj = decoded.get("toolCall")
        if not isinstance(tool_call_obj, Mapping):
            return False
        raw_calls = tool_call_obj.get("functionCalls")
        if not isinstance(raw_calls, Sequence) or isinstance(raw_calls, (str, bytes)):
            return False

        tools = self._collect_tools()
        function_responses: list[dict[str, Any]] = []
        for entry in raw_calls:
            if not isinstance(entry, Mapping):
                continue
            call_id = str(entry.get("id") or secrets.token_hex(8))
            name = str(entry.get("name") or "")
            raw_args = entry.get("args")
            args = dict(raw_args) if isinstance(raw_args, Mapping) else {}
            function_responses.append(await self._execute_single_tool(tools, call_id, name, args, context))

        response_frame = encode_json({"toolResponse": {"functionResponses": function_responses}})
        async with upstream_write_lock:
            await upstream.send(response_frame)
        return True

    async def _execute_single_tool(
        self,
        tools: Mapping[str, Tool],
        call_id: str,
        name: str,
        arguments: dict[str, Any],
        context: AgentContext,
    ) -> dict[str, Any]:
        target_tool = tools.get(name)
        if target_tool is None:
            return {
                "id": call_id,
                "name": name,
                "response": {"error": f"Tool not found: {name}"},
            }

        try:
            await target_tool.authorize(context)
        except (PermissionDeniedError, RateLimitExceededError, BudgetExceededError) as exc:
            return {
                "id": call_id,
                "name": name,
                "response": {"error": str(exc)},
            }

        needs_confirmation = await target_tool.should_confirm(arguments, context)
        if needs_confirmation:
            owner_id = context.identity.owner_key()
            ticket = self.confirmation_gate.request_confirmation(
                target_tool.name,
                call_id,
                arguments,
                owner_id=owner_id,
                reason=f"Gemini Live tool call {target_tool.name}",
                session_id=context.session_id,
            )
            if self.approval_handler is None:
                return {
                    "id": call_id,
                    "name": name,
                    "response": {
                        "error": f"Tool {name!r} requires confirmation before execution",
                        "confirmationRequired": True,
                        "confirmationToken": ticket.token,
                    },
                }
            decision = await maybe_await(
                self.approval_handler(
                    ticket,
                    target_tool,
                    ToolCall(id=call_id, name=name, arguments=arguments),
                    context,
                )
            )
            if decision != "approve":
                self.confirmation_gate.reject(
                    ticket.token,
                    owner_id=owner_id,
                    reason=f"Confirmation {decision}",
                )
                return {
                    "id": call_id,
                    "name": name,
                    "response": {
                        "error": f"Tool {name!r} execution rejected by confirmation gate",
                        "confirmationRequired": True,
                        "confirmationToken": ticket.token,
                    },
                }
            if not self.confirmation_gate.can_consume_call_approval(
                ticket.token,
                tool_name=target_tool.name,
                arguments=arguments,
                owner_id=owner_id,
            ):
                self.confirmation_gate.approve(ticket.token, owner_id=owner_id)
            consumed = self.confirmation_gate.consume_call_approval(
                ticket.token,
                tool_name=target_tool.name,
                arguments=arguments,
                owner_id=owner_id,
            )
            if not consumed:
                return {
                    "id": call_id,
                    "name": name,
                    "response": {
                        "error": f"Tool {name!r} confirmation ticket could not be consumed",
                        "confirmationRequired": True,
                        "confirmationToken": ticket.token,
                    },
                }

        try:
            with self.telemetry.span_tool(name, call_id):
                output = await target_tool.call(arguments, context=context)
        except (ToolArgumentError, PermissionDeniedError, RateLimitExceededError, BudgetExceededError) as exc:
            return {
                "id": call_id,
                "name": name,
                "response": {"error": str(exc)},
            }
        except Exception:
            logger.exception("Gemini Live tool '%s' execution failed", name)
            return {
                "id": call_id,
                "name": name,
                "response": {"error": "Tool execution failed"},
            }

        return {
            "id": call_id,
            "name": name,
            "response": self._normalize_tool_output(output),
        }

    @staticmethod
    def _normalize_tool_output(output: Any) -> dict[str, Any]:
        wire = to_json_builtins(output)
        if isinstance(wire, Mapping):
            return dict(wire)
        return {"result": wire}

    @staticmethod
    def _is_client_setup_frame(raw_frame: str | bytes) -> bool:
        try:
            decoded = decode_json(raw_frame)
        except (msgspec.DecodeError, UnicodeDecodeError):
            return False
        return isinstance(decoded, Mapping) and "setup" in decoded

    @staticmethod
    async def _close_upstream(upstream: GeminiLiveUpstream) -> None:
        close_fn = getattr(upstream, "aclose", None) or getattr(upstream, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                await maybe_await(close_fn())
