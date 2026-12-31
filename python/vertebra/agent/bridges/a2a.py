"""Bridges projecting MCP services and agents into A2A 1.0 services.

This module provides A2AAgentBridge, mcp_service_to_a2a, and agent_to_a2a for exposing
an MCPCore, Agent, or AgentGroup as an A2A 1.0 AgentCard and executable A2AService.
"""

import ipaddress
import re
import secrets
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any, Literal, Self, cast
from urllib.parse import quote, urlsplit
from uuid import uuid4

import msgspec

from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.models import (
    AgentCard,
    AgentInterface,
    AgentSkill,
    Artifact,
    DataPart,
    FileContent,
    FilePart,
    Message,
    Part,
    Task,
    TaskState,
    TaskStatus,
    TextPart,
)
from vertebra.agent.a2a.policy import DisallowedAction, FileUriPolicy, FileUriPolicyError
from vertebra.agent.a2a.service import A2AService, serialize_struct
from vertebra.agent.a2a.tasks import A2ATaskStore
from vertebra.agent.a2a.wire import SendMessageParams, message_to_wire
from vertebra.agent.agents import Agent, AgentGroup
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.skills import Skill
from vertebra.agent.runtime import AgentRuntime, BatchedModelProvider, ModelProvider, TurnRequest
from vertebra.telemetry.genai import inject_w3c_trace_context
from vertebra.telemetry.otel import TraceContext
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes, to_json_builtins
from vertebra.utils.validation import contains_control_or_whitespace

__all__ = [
    "A2AAgentBridge",
    "A2AClient",
    "DiscoveredA2ATools",
    "a2a_to_tools",
    "agent_to_a2a",
    "mcp_service_to_a2a",
]

type A2ADialect = Literal["1.0", "0.3"]
type A2ADialectOption = Literal["auto", "1.0", "0.3"]
type A2AProtocolBinding = Literal["JSONRPC", "HTTP+JSON"]
type A2AProtocolBindingOption = Literal["auto", "JSONRPC", "HTTP+JSON"]

_A2A_VERSIONS: dict[str, re.Pattern[str]] = {
    "1.0": re.compile(r"1\.0(?:\.[0-9]+)?"),
    "0.3": re.compile(r"0\.3(?:\.[0-9]+)?"),
}
_VALID_DIALECT_OPTIONS: tuple[str, ...] = ("auto", "1.0", "0.3")
_VALID_BINDING_OPTIONS: tuple[str, ...] = ("auto", "JSONRPC", "HTTP+JSON")
_SUPPORTED_BINDINGS: tuple[str, ...] = ("JSONRPC", "HTTP+JSON")
_V03_URI_KEYS: frozenset[str] = frozenset({"fileWithUri", "file_with_uri"})
_NON_SLUG_RE: re.Pattern[str] = re.compile(r"[^a-zA-Z0-9]+")
_NUMERIC_HOST_RE: re.Pattern[str] = re.compile(r"(?:0[xX][0-9a-fA-F]+|[0-9]+)(?:\.(?:0[xX][0-9a-fA-F]+|[0-9]+)){0,3}")


class _CandidateInterface(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    url: str
    protocol_binding: str
    protocol_version: str
    tenant: str = ""
    from_supported_interfaces: bool = False


class _ResolvedTarget(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    endpoint: str | None
    dialect: A2ADialect
    protocol_binding: A2AProtocolBinding
    tenant: str
    skills: tuple[tuple[str, str, str], ...] = ()
    card_name: str = ""
    card_description: str = ""
    is_url: bool = False


class A2AClient:
    """Pure-Vertebra outbound A2A client supporting 0.3/1.0 JSON-RPC and HTTP+JSON transports."""

    def __init__(
        self,
        target: AgentCard | Mapping[str, Any] | str,
        *,
        endpoint: str | None = None,
        dialect: A2ADialectOption = "auto",
        protocol_binding: A2AProtocolBindingOption = "auto",
        tenant: str = "",
        headers: Mapping[str, str] | None = None,
        client: AsyncHttpClient | AsyncHttpRequester | None = None,
        transport: Callable[[dict[str, Any], dict[str, str]], Any] | None = None,
        file_uri_policy: FileUriPolicy | None = None,
        allow_private_endpoints: bool = False,
    ) -> None:
        resolved = _resolve_remote_target(
            target,
            endpoint=endpoint,
            dialect=dialect,
            protocol_binding=protocol_binding,
            tenant=tenant,
            allow_private_endpoints=allow_private_endpoints,
        )
        self._init_from_resolved(
            resolved,
            headers=headers,
            client=client,
            transport=transport,
            file_uri_policy=file_uri_policy,
            allow_private_endpoints=allow_private_endpoints,
        )

    @classmethod
    def _from_resolved(
        cls,
        resolved: _ResolvedTarget,
        *,
        headers: Mapping[str, str] | None = None,
        client: AsyncHttpClient | AsyncHttpRequester | None = None,
        transport: Any | None = None,
        file_uri_policy: FileUriPolicy | None = None,
        allow_private_endpoints: bool = False,
    ) -> Self:
        instance = cls.__new__(cls)
        instance._init_from_resolved(
            resolved,
            headers=headers,
            client=client,
            transport=transport,
            file_uri_policy=file_uri_policy,
            allow_private_endpoints=allow_private_endpoints,
        )
        return instance

    def _init_from_resolved(
        self,
        resolved: _ResolvedTarget,
        *,
        headers: Mapping[str, str] | None,
        client: AsyncHttpClient | AsyncHttpRequester | None,
        transport: Any | None,
        file_uri_policy: FileUriPolicy | None,
        allow_private_endpoints: bool,
    ) -> None:
        if transport is not None and not callable(transport) and not callable(getattr(transport, "send_message", None)):
            raise TypeError("A2AClient transport must be callable or provide send_message()")
        if resolved.endpoint is None and transport is None:
            raise ValueError("An absolute http(s):// A2A endpoint URL is required")
        self._endpoint: str = resolved.endpoint or ""
        self._dialect: A2ADialect = resolved.dialect
        self._protocol_binding: A2AProtocolBinding = resolved.protocol_binding
        self._tenant: str = resolved.tenant
        self._headers: dict[str, str] = dict(headers) if headers is not None else {}
        self._client: AsyncHttpClient | AsyncHttpRequester | None = client
        self._owned_client: AsyncHttpClient | None = None
        self._transport: Any | None = transport
        self._policy: FileUriPolicy = file_uri_policy if file_uri_policy is not None else FileUriPolicy()
        self._allow_private_endpoints: bool = allow_private_endpoints

    @property
    def endpoint(self) -> str:
        """Resolved remote endpoint URL."""
        return self._endpoint

    @property
    def dialect(self) -> A2ADialect:
        """Resolved A2A protocol dialect."""
        return self._dialect

    @property
    def protocol_binding(self) -> A2AProtocolBinding:
        """Resolved A2A transport binding."""
        return self._protocol_binding

    @property
    def tenant(self) -> str:
        """Resolved tenant identifier."""
        return self._tenant

    def _get_client(self) -> AsyncHttpClient | AsyncHttpRequester:
        if self._client is not None:
            return self._client
        if self._owned_client is None:
            self._owned_client = AsyncHttpClient(
                follow_redirects=False,
                address_policy="private" if self._allow_private_endpoints else "public",
            )
        return self._owned_client

    def _build_request(
        self,
        message: Message,
        *,
        context: AgentContext | None,
        stream: bool,
    ) -> tuple[str, dict[str, str], dict[str, Any], str]:
        if self._protocol_binding == "HTTP+JSON":
            base = self._endpoint.rstrip("/")
            if self._dialect == "0.3":
                suffix = "/v1/message:stream" if stream else "/v1/message:send"
                url = f"{base}{suffix}"
                payload = _encode_v03_rest_send_body(message)
                req_headers = _build_outbound_headers(self._headers, "0.3", context)
            else:
                tenant_seg = f"/{quote(self._tenant, safe='')}" if self._tenant else ""
                suffix = "/message:stream" if stream else "/message:send"
                url = f"{base}{tenant_seg}{suffix}"
                wire_msg = message_to_wire(message)
                payload = cast(
                    "dict[str, Any]", to_json_builtins(SendMessageParams(tenant=self._tenant, message=wire_msg))
                )
                req_headers = _build_outbound_headers(self._headers, "1.0", context)
            return url, req_headers, payload, ""

        request_id = str(uuid4())
        if self._dialect == "1.0":
            wire_msg = message_to_wire(message)
            params = cast("dict[str, Any]", to_json_builtins(SendMessageParams(tenant=self._tenant, message=wire_msg)))
            method = "SendStreamingMessage" if stream else "SendMessage"
            req_headers = _build_outbound_headers(self._headers, "1.0", context)
        else:
            params = _v03_jsonrpc_params(message)
            method = "message/stream" if stream else "message/send"
            req_headers = _build_outbound_headers(self._headers, "0.3", context, rpc_params=params)
        payload = {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}
        return self._endpoint, req_headers, payload, request_id

    def _http_headers(self, req_headers: dict[str, str], *, stream: bool) -> dict[str, str]:
        if self._protocol_binding == "HTTP+JSON" and self._dialect == "1.0":
            content_type = "application/a2a+json"
            accept = "text/event-stream" if stream else "application/a2a+json, application/json"
        else:
            content_type = "application/json"
            accept = "text/event-stream" if stream else "application/json"
        return {"Content-Type": content_type, "Accept": accept, **req_headers}

    async def send_message(self, message: Message, *, context: AgentContext | None = None) -> Any:
        """Send a unary A2A message and return the sanitized task, message, or response payload."""
        sanitized_message = self._policy.sanitize_message(message)
        send_message_method = getattr(self._transport, "send_message", None) if self._transport is not None else None
        if callable(send_message_method):
            result = await maybe_await(send_message_method(sanitized_message))
            if isinstance(result, Task):
                return _sanitize_a2a_value(self._policy, serialize_struct(self._policy.sanitize_task(result)))
            if isinstance(result, Message):
                return _sanitize_a2a_value(self._policy, serialize_struct(self._policy.sanitize_message(result)))
            return _sanitize_a2a_value(self._policy, result)

        url, req_headers, payload, request_id = self._build_request(sanitized_message, context=context, stream=False)
        if self._transport is not None:
            response = cast("dict[str, Any]", await maybe_await(self._transport(payload, req_headers)))
        else:
            if not url:
                raise ValueError("An absolute http(s):// A2A endpoint URL is required")
            _validate_a2a_endpoint_url(url, allow_private_endpoints=self._allow_private_endpoints)
            raw_response = await self._get_client().request(
                "POST",
                url,
                headers=self._http_headers(req_headers, stream=False),
                body=encode_json_bytes(payload),
            )
            raw_response.raise_for_status()
            envelope = decode_json(raw_response.content)
            if not isinstance(envelope, dict):
                kind = "HTTP+JSON" if self._protocol_binding == "HTTP+JSON" else "JSON-RPC"
                raise ValueError(f"Invalid A2A {kind} response")
            response = envelope

        if self._protocol_binding == "HTTP+JSON":
            return _sanitize_a2a_value(self._policy, _unwrap_rest_response(response))
        if self._dialect == "1.0":
            return _sanitize_a2a_value(self._policy, _unwrap_v10_response(response, request_id))
        raw = {"error": response["error"]} if "error" in response else response.get("result", response)
        return _sanitize_a2a_value(self._policy, raw)

    async def stream_message(
        self,
        message: Message,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Send a streaming A2A message and yield sanitized SSE event dictionaries."""
        http_client = self._get_client()
        stream_method = getattr(http_client, "stream", None)
        if not callable(stream_method):
            raise TypeError("Streaming A2A requests require an AsyncHttpClient supporting stream()")
        sanitized_message = self._policy.sanitize_message(message)
        url, req_headers, payload, _ = self._build_request(sanitized_message, context=context, stream=True)
        if not url:
            raise ValueError("An absolute http(s):// A2A endpoint URL is required for streaming")
        _validate_a2a_endpoint_url(url, allow_private_endpoints=self._allow_private_endpoints)
        stream = await cast("Callable[..., Awaitable[Any]]", stream_method)(
            "POST",
            url,
            headers=self._http_headers(req_headers, stream=True),
            body=encode_json_bytes(payload),
        )
        try:
            content_type = (stream.header("content-type") or "").split(";", 1)[0].strip().lower()
            if stream.status >= 400:
                raw_error = await stream.read()
                detail = raw_error.decode("utf-8", errors="replace").strip()
                msg = f"A2A streaming request failed with HTTP {stream.status}"
                if detail:
                    msg = f"{msg}: {detail}"
                raise ValueError(msg)
            if content_type != "text/event-stream":
                raw_body = await stream.read()
                detail = raw_body.decode("utf-8", errors="replace").strip()
                msg = f"A2A streaming request returned non-SSE content type {content_type!r} (HTTP {stream.status})"
                if detail:
                    msg = f"{msg}: {detail}"
                raise ValueError(msg)
            while True:
                events = await stream.next_events()
                if events is None:
                    break
                for _event_name, data in events:
                    if not data or not data.strip():
                        continue
                    decoded = decode_json(data)
                    sanitized = _sanitize_a2a_value(self._policy, decoded)
                    if isinstance(sanitized, Mapping):
                        yield dict(sanitized)
                    else:
                        yield {"data": sanitized}
        finally:
            stream.close()

    async def aclose(self) -> None:
        """Close the HTTP client created internally by this client, if any."""
        active, self._owned_client = self._owned_client, None
        if active is not None:
            active.close()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        _ = exc_info
        await self.aclose()


class DiscoveredA2ATools(list[Tool]):
    """List of projected A2A tools with explicit cleanup for internally created HTTP clients."""

    def __init__(
        self,
        tools: Iterable[Tool] = (),
        *,
        close_fn: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        super().__init__(tools)
        self._close_fn = close_fn

    async def aclose(self) -> None:
        """Close the HTTP client created internally by ``a2a_to_tools``, if any."""
        close_fn, self._close_fn = self._close_fn, None
        if close_fn is not None:
            await close_fn()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        _ = exc_info
        await self.aclose()


class A2AAgentBridge:
    """Projects an MCP core engine and registry into an A2A 1.0 compliant agent service."""

    @classmethod
    def from_mcp_service(
        cls,
        mcp_service: MCPCore,
        *,
        base_url: str | None = None,
        path: str = "/a2a",
        name: str | None = None,
        description: str = "",
        file_uri_policy: FileUriPolicy | None = None,
        max_tasks: int = 10_000,
        task_ttl_seconds: int = 86_400,
    ) -> A2AService:
        """Create an A2AService wrapping an MCPCore instance."""
        effective_policy = file_uri_policy if file_uri_policy is not None else FileUriPolicy()
        skills: list[AgentSkill] = []
        seen_skill_ids: set[str] = set()

        def _append_skill(skill: AgentSkill) -> None:
            if skill.id not in seen_skill_ids:
                seen_skill_ids.add(skill.id)
                skills.append(skill)

        skill_controllers = getattr(mcp_service.registry, "skill_controllers", {})
        for controller in skill_controllers.values():
            if hasattr(controller, "to_agent_skill"):
                s = controller.to_agent_skill()
                if isinstance(s, dict):
                    _append_skill(
                        AgentSkill(
                            id=s["id"],
                            name=s["name"],
                            description=s.get("description", ""),
                            tags=tuple(s.get("tags", ())),
                            examples=tuple(s.get("examples", ())),
                        )
                    )
                elif isinstance(s, AgentSkill):
                    _append_skill(s)

        for spec in mcp_service.registry.list_specs(exposure="a2a"):
            _append_skill(
                AgentSkill(
                    id=spec.name,
                    name=spec.title or spec.name,
                    description=spec.description,
                )
            )

        supported_interfaces: tuple[AgentInterface, ...] = ()
        if base_url:
            agent_url = f"{base_url.rstrip('/')}{path}"
            supported_interfaces = (
                AgentInterface(
                    url=agent_url,
                    protocol_binding="JSONRPC",
                    protocol_version="1.0",
                ),
            )

        card_name: str = name or str(getattr(mcp_service.config, "server_name", "mcp-agent"))
        card_desc: str = description or str(getattr(mcp_service.config, "instructions", ""))

        card = AgentCard(
            name=card_name,
            description=card_desc,
            version="1.0",
            supported_interfaces=supported_interfaces,
            skills=tuple(skills),
        )
        if supported_interfaces:
            card.validate_for_path(path)

        async def _executor(
            message: Message,
            context_id: str | None,
            task_id: str,
        ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
            message = effective_policy.sanitize_message(message)
            target_name: str | None = None
            target_args: dict[str, Any] = {}

            if message.metadata and "skill_id" in message.metadata:
                target_name = str(message.metadata["skill_id"])

            for part in message.parts:
                if isinstance(part, DataPart) and isinstance(part.data, dict):
                    if "tool" in part.data:
                        target_name = str(part.data["tool"])
                    if "arguments" in part.data and isinstance(part.data["arguments"], dict):
                        target_args = part.data["arguments"]
                    elif "data" in part.data and isinstance(part.data["data"], dict):
                        target_args = part.data["data"]
                elif isinstance(part, TextPart) and not target_args and part.text:
                    target_args = {"prompt": part.text}

            if not target_name and (available_tools := mcp_service.registry.list_tools(exposure="a2a")):
                target_name = available_tools[0].name

            if not target_name:
                reply = Message(
                    message_id=f"msg-reply-{secrets.token_hex(4)}",
                    role="agent",
                    parts=(TextPart(text="No tool or skill specified"),),
                    task_id=task_id,
                    context_id=context_id,
                )
                status = TaskStatus(
                    state="completed",
                    message=reply,
                    timestamp=datetime.now(UTC).isoformat(),
                )
                return status, ()

            context = AgentContext.current()

            skill_controllers = getattr(mcp_service.registry, "skill_controllers", {})
            if target_name in skill_controllers:
                controller = skill_controllers[target_name]
                skill_content = await controller.read_skill_content(controller.skill_id)
                artifact = effective_policy.sanitize_artifact(
                    Artifact(
                        artifact_id=f"art-{secrets.token_hex(4)}",
                        name=target_name,
                        parts=(TextPart(text=skill_content),),
                    )
                )
                reply = effective_policy.sanitize_message(
                    Message(
                        message_id=f"msg-reply-{secrets.token_hex(4)}",
                        role="agent",
                        parts=(TextPart(text=f"Skill {target_name} loaded"),),
                        task_id=task_id,
                        context_id=context_id,
                    )
                )
                status = TaskStatus(
                    state="completed",
                    message=reply,
                    timestamp=datetime.now(UTC).isoformat(),
                )
                return status, (artifact,)

            spec = mcp_service.registry.get_spec(target_name)
            if spec is not None and "a2a" in spec.exposure:
                resp = await mcp_service.handle_tool_call(
                    {"name": target_name, "arguments": target_args, "callId": f"call_{task_id}"},
                    context=context,
                    exposure="a2a",
                )
                sanitized_resp = effective_policy.sanitize_value(resp)
                artifact = effective_policy.sanitize_artifact(
                    Artifact(
                        artifact_id=f"art-{secrets.token_hex(4)}",
                        name=target_name,
                        parts=(DataPart(data=sanitized_resp),),
                    )
                )
                reply = effective_policy.sanitize_message(
                    Message(
                        message_id=f"msg-reply-{secrets.token_hex(4)}",
                        role="agent",
                        parts=(TextPart(text=f"Tool {target_name} completed"),),
                        task_id=task_id,
                        context_id=context_id,
                    )
                )
                status = TaskStatus(
                    state="completed",
                    message=reply,
                    timestamp=datetime.now(UTC).isoformat(),
                )
                return status, (artifact,)

            err_reply = Message(
                message_id=f"msg-err-{secrets.token_hex(4)}",
                role="agent",
                parts=(TextPart(text=f"Tool or skill '{target_name}' not found"),),
                task_id=task_id,
                context_id=context_id,
            )
            status = TaskStatus(
                state="failed",
                message=err_reply,
                timestamp=datetime.now(UTC).isoformat(),
            )
            return status, ()

        config = A2AConfig(
            path=path,
            base_url=base_url,
            agent_card=card,
            max_tasks=max_tasks,
            task_ttl_seconds=task_ttl_seconds,
            file_uri_policy=effective_policy,
        )

        return A2AService(
            config=config,
            executor=_executor,
            telemetry=mcp_service.telemetry,
        )


def mcp_service_to_a2a(
    mcp_service: MCPCore,
    *,
    base_url: str | None = None,
    path: str = "/a2a",
    name: str | None = None,
    description: str = "",
    file_uri_policy: FileUriPolicy | None = None,
    max_tasks: int = 10_000,
    task_ttl_seconds: int = 86_400,
) -> A2AService:
    """Project an MCPCore instance into an A2AService."""
    return A2AAgentBridge.from_mcp_service(
        mcp_service,
        base_url=base_url,
        path=path,
        name=name,
        description=description,
        file_uri_policy=file_uri_policy,
        max_tasks=max_tasks,
        task_ttl_seconds=task_ttl_seconds,
    )


def agent_to_a2a(
    agent: Agent | AgentGroup,
    path: str = "/a2a",
    *,
    base_url: str | None = None,
    runtime: AgentRuntime | None = None,
    model_provider: ModelProvider | BatchedModelProvider | None = None,
    task_store: A2ATaskStore | None = None,
    context_builder: Callable[
        [AgentContext | None, Message],
        AgentContext | Awaitable[AgentContext | None] | None,
    ]
    | None = None,
    tenant_header: str | None = "X-A2A-Tenant",
    agent_card_route_opt: Mapping[str, Any] | None = None,
    enable_rest: bool = True,
    name: str | None = None,
    description: str = "",
    file_uri_policy: FileUriPolicy | None = None,
    max_tasks: int = 10_000,
    task_ttl_seconds: int = 86_400,
) -> A2AService:
    """Expose an ``Agent`` or ``AgentGroup`` directly as an executable A2A 1.0 ``A2AService``."""
    effective_policy = file_uri_policy if file_uri_policy is not None else FileUriPolicy()
    effective_runtime = runtime if runtime is not None else AgentRuntime(agent=agent, model_provider=model_provider)
    skills = _collect_agent_skills(agent)

    supported_interfaces: tuple[AgentInterface, ...] = ()
    if base_url:
        normalized_path = "/" + path.strip("/")
        agent_url = f"{base_url.rstrip('/')}{normalized_path}"
        interfaces = [
            AgentInterface(
                url=agent_url,
                protocol_binding="JSONRPC",
                protocol_version="1.0",
            ),
        ]
        if enable_rest:
            interfaces.append(
                AgentInterface(
                    url=agent_url,
                    protocol_binding="HTTP+JSON",
                    protocol_version="1.0",
                )
            )
        supported_interfaces = tuple(interfaces)

    card_name = name or agent.name
    card_desc = description or (agent.description if isinstance(agent, Agent) else "")
    card = AgentCard(
        name=card_name,
        description=card_desc,
        version="1.0",
        supported_interfaces=supported_interfaces,
        skills=skills,
    )
    if supported_interfaces:
        card.validate_for_path(path)

    async def _executor(
        message: Message,
        context_id: str | None,
        task_id: str,
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        message = effective_policy.sanitize_message(message)
        prompt, data_items = _extract_message_prompt(message)
        base_context = AgentContext.current()
        ctx = await maybe_await(context_builder(base_context, message)) if context_builder is not None else base_context
        raw_metadata: dict[str, Any] = dict(message.metadata) if isinstance(message.metadata, Mapping) else {}
        if data_items:
            raw_metadata["data"] = data_items
        sanitized_meta = effective_policy.sanitize_value(raw_metadata)
        request_metadata: dict[str, Any] = sanitized_meta if isinstance(sanitized_meta, dict) else {}
        turn = await effective_runtime.run_turn(
            TurnRequest(
                prompt=prompt,
                session_id=context_id or "",
                turn_id=task_id,
                metadata=request_metadata,
            ),
            context=ctx,
        )
        state = _turn_status_to_task_state(turn.status)
        reply_text = turn.text or (f"Agent turn ended with status '{turn.status}'" if state != "completed" else "")
        reply_metadata: dict[str, Any] | None = (
            {"confirmation_token": turn.confirmation_ticket.token}
            if state == "input-required" and turn.confirmation_ticket is not None
            else None
        )
        reply = effective_policy.sanitize_message(
            Message(
                message_id=f"msg-reply-{secrets.token_hex(4)}",
                role="agent",
                parts=(TextPart(text=reply_text),),
                task_id=task_id,
                context_id=context_id,
                metadata=reply_metadata,
            )
        )
        status = TaskStatus(
            state=state,
            message=reply,
            timestamp=datetime.now(UTC).isoformat(),
        )
        artifacts: tuple[Artifact, ...] = ()
        if state == "completed" or turn.text:
            artifacts = (
                effective_policy.sanitize_artifact(
                    Artifact(
                        artifact_id=f"art-{secrets.token_hex(4)}",
                        name=turn.agent_name or card_name,
                        parts=(TextPart(text=turn.text),),
                    )
                ),
            )
        return status, artifacts

    config = A2AConfig(
        path=path,
        base_url=base_url,
        agent_card=card,
        enable_rest=enable_rest,
        task_store=task_store,
        tenant_header=tenant_header,
        agent_card_route_opt=dict(agent_card_route_opt) if agent_card_route_opt is not None else {},
        max_tasks=max_tasks,
        task_ttl_seconds=task_ttl_seconds,
        file_uri_policy=effective_policy,
    )
    return A2AService(
        config=config,
        task_store=task_store,
        executor=_executor,
        telemetry=effective_runtime.telemetry,
    )


def a2a_to_tools(
    target: AgentCard | Mapping[str, Any] | str,
    *,
    transport: Any | None = None,
    client: AsyncHttpRequester | None = None,
    file_uri_policy: FileUriPolicy | None = None,
    prefix: str | None = None,
    endpoint: str | None = None,
    dialect: A2ADialectOption = "auto",
    protocol_binding: A2AProtocolBindingOption = "auto",
    tenant: str = "",
    headers: Mapping[str, str] | None = None,
    name: str | None = None,
    description: str | None = None,
    allow_private_endpoints: bool = False,
) -> DiscoveredA2ATools:
    """Project a remote A2A ``AgentCard``, card mapping, or endpoint URL into callable Vertebra ``Tool`` objects."""
    policy = file_uri_policy if file_uri_policy is not None else FileUriPolicy()
    resolved = _resolve_remote_target(
        target,
        endpoint=endpoint,
        dialect=dialect,
        protocol_binding=protocol_binding,
        tenant=tenant,
        allow_private_endpoints=allow_private_endpoints,
    )
    tool_entries = _build_tool_entries(resolved, prefix=prefix, name=name, description=description)
    a2a_client = A2AClient._from_resolved(
        resolved,
        headers=headers,
        client=client,
        transport=transport,
        file_uri_policy=policy,
        allow_private_endpoints=allow_private_endpoints,
    )

    async def _send_fn(message: Message, context: AgentContext | None) -> Any:
        return await a2a_client.send_message(message, context=context)

    return DiscoveredA2ATools(
        [
            _build_a2a_tool(
                tool_name=entry_name,
                title=entry_title,
                description=entry_desc,
                skill_id=skill_id,
                policy=policy,
                send_fn=_send_fn,
            )
            for entry_name, entry_title, entry_desc, skill_id in tool_entries
        ],
        close_fn=a2a_client.aclose,
    )


def _collect_agent_skills(agent: Agent | AgentGroup) -> tuple[AgentSkill, ...]:
    members = agent.list_agents() if isinstance(agent, AgentGroup) else [agent]
    skills: list[AgentSkill] = []
    seen_ids: set[str] = set()

    def _append(skill: AgentSkill) -> None:
        if skill.id not in seen_ids:
            seen_ids.add(skill.id)
            skills.append(skill)

    for member in members:
        for item in member.skills:
            projected = _coerce_agent_skill(item)
            if projected is not None:
                _append(projected)

    for member in members:
        for tool_obj in member.tools:
            _append(
                AgentSkill(
                    id=tool_obj.name,
                    name=tool_obj.title or tool_obj.name,
                    description=tool_obj.description,
                )
            )

    return tuple(skills)


def _coerce_agent_skill(item: Any) -> AgentSkill | None:
    if isinstance(item, AgentSkill):
        return item
    candidate = item() if isinstance(item, type) and hasattr(item, "to_agent_skill") else item
    to_agent_skill = getattr(candidate, "to_agent_skill", None)
    if callable(to_agent_skill):
        projected = to_agent_skill()
        if isinstance(projected, AgentSkill):
            return projected
        if isinstance(projected, Mapping):
            return AgentSkill(
                id=str(projected["id"]),
                name=str(projected["name"]),
                description=str(projected.get("description", "")),
                tags=tuple(str(tag) for tag in projected.get("tags", ())),
                examples=tuple(str(example) for example in projected.get("examples", ())),
            )
    if isinstance(candidate, Skill):
        return AgentSkill(
            id=candidate.name,
            name=candidate.title or candidate.name,
            description=candidate.description,
            tags=tuple(candidate.tags),
        )
    if hasattr(candidate, "name") and hasattr(candidate, "description"):
        skill_name = str(candidate.name)
        title = getattr(candidate, "title", None)
        raw_tags = getattr(candidate, "tags", ())
        return AgentSkill(
            id=skill_name,
            name=str(title) if title else skill_name,
            description=str(candidate.description),
            tags=tuple(str(tag) for tag in raw_tags),
        )
    return None


def _extract_message_prompt(message: Message) -> tuple[str, list[Any]]:
    segments: list[str] = []
    data_items: list[Any] = []
    for part in message.parts:
        if isinstance(part, TextPart) and part.text:
            segments.append(part.text)
        elif isinstance(part, DataPart):
            data_items.append(part.data)
            segments.append(encode_json(part.data))
    return "\n".join(segments), data_items


def _turn_status_to_task_state(turn_status: str) -> TaskState:
    if turn_status == "completed":
        return "completed"
    if turn_status == "confirmation_required":
        return "input-required"
    if turn_status == "cancelled":
        return "canceled"
    return "failed"


def _validate_a2a_endpoint_url(url: str, *, allow_private_endpoints: bool = False) -> str:
    if not url or contains_control_or_whitespace(url):
        raise ValueError("A2A endpoint URL must be non-empty and must not contain control or whitespace characters")
    try:
        parsed = urlsplit(url)
        _ = parsed.port
    except ValueError as exc:
        raise ValueError(f"Invalid A2A endpoint URL: {url!r}") from exc
    if parsed.scheme.lower() not in ("http", "https") or not parsed.netloc or parsed.hostname is None:
        raise ValueError("An absolute http(s):// A2A endpoint URL is required")
    if parsed.username is not None or parsed.password is not None or "@" in parsed.netloc:
        raise ValueError("A2A endpoint URL must not contain userinfo credentials")
    if not allow_private_endpoints:
        host = parsed.hostname.rstrip(".").lower()
        if (
            host in {"localhost", "localhost.localdomain"}
            or host.endswith((".localhost", ".local", ".internal"))
            or _NUMERIC_HOST_RE.fullmatch(host) is not None
        ):
            raise ValueError("A2A endpoint URL must target a public hostname unless allow_private_endpoints=True")
        try:
            ipaddress.ip_address(host)
        except ValueError:
            pass
        else:
            raise ValueError("A2A endpoint URL must not use an IP literal unless allow_private_endpoints=True")
    return url


def _slugify_agent_name(name: str) -> str:
    slug = _NON_SLUG_RE.sub("_", name.strip()).strip("_").lower()
    return slug or "a2a_agent"


def _extract_card_candidates(
    card: AgentCard | Mapping[str, Any],
) -> tuple[list[_CandidateInterface], bool, str]:
    candidates: list[_CandidateInterface] = []
    seen: set[tuple[str, str, str, str]] = set()
    has_supported_interfaces = False
    preferred_transport = "JSONRPC"

    def _add(
        url: str,
        protocol_binding: str,
        protocol_version: str,
        tenant: str = "",
        *,
        from_supported_interfaces: bool = False,
    ) -> None:
        key = (url, protocol_binding, protocol_version, tenant)
        if key in seen:
            return
        seen.add(key)
        candidates.append(
            _CandidateInterface(
                url=url,
                protocol_binding=protocol_binding,
                protocol_version=protocol_version,
                tenant=tenant,
                from_supported_interfaces=from_supported_interfaces,
            )
        )

    if isinstance(card, AgentCard):
        for iface in card.supported_interfaces:
            if not iface.url:
                continue
            has_supported_interfaces = True
            _add(
                iface.url,
                iface.protocol_binding,
                iface.protocol_version,
                iface.tenant or "",
                from_supported_interfaces=True,
            )
        return candidates, has_supported_interfaces, preferred_transport

    raw_supported = card.get("supportedInterfaces")
    if isinstance(raw_supported, Sequence) and not isinstance(raw_supported, (str, bytes, bytearray)):
        for entry in raw_supported:
            if not isinstance(entry, Mapping):
                continue
            entry_url = entry.get("url")
            if not isinstance(entry_url, str) or not entry_url:
                continue
            has_supported_interfaces = True
            raw_binding = entry.get("protocolBinding") or entry.get("transport") or "JSONRPC"
            raw_version = entry.get("protocolVersion") or "1.0"
            entry_tenant = entry.get("tenant")
            _add(
                entry_url,
                str(raw_binding),
                str(raw_version),
                str(entry_tenant) if isinstance(entry_tenant, str) else "",
                from_supported_interfaces=True,
            )

    top_version_raw = card.get("protocolVersion")
    top_version = str(top_version_raw) if isinstance(top_version_raw, str) and top_version_raw else "0.3.0"
    top_transport_raw = card.get("preferredTransport")
    if isinstance(top_transport_raw, str) and top_transport_raw:
        preferred_transport = top_transport_raw
    top_url = card.get("url")
    if isinstance(top_url, str) and top_url:
        _add(top_url, preferred_transport, top_version)

    raw_additional = card.get("additionalInterfaces")
    if isinstance(raw_additional, Sequence) and not isinstance(raw_additional, (str, bytes, bytearray)):
        for entry in raw_additional:
            if not isinstance(entry, Mapping):
                continue
            entry_url = entry.get("url")
            if not isinstance(entry_url, str) or not entry_url:
                continue
            entry_transport_raw = entry.get("transport") or entry.get("protocolBinding") or "JSONRPC"
            entry_version_raw = entry.get("protocolVersion")
            entry_version = (
                str(entry_version_raw) if isinstance(entry_version_raw, str) and entry_version_raw else top_version
            )
            entry_tenant = entry.get("tenant")
            _add(
                entry_url,
                str(entry_transport_raw),
                entry_version,
                str(entry_tenant) if isinstance(entry_tenant, str) else "",
            )

    return candidates, has_supported_interfaces, preferred_transport


def _extract_raw_skills(card: Mapping[str, Any]) -> tuple[tuple[str, str, str], ...]:
    raw_skills = card.get("skills")
    if not isinstance(raw_skills, Sequence) or isinstance(raw_skills, (str, bytes, bytearray)):
        return ()
    skills: list[tuple[str, str, str]] = []
    for item in raw_skills:
        if isinstance(item, AgentSkill):
            skills.append((item.id, item.name or item.id, item.description or ""))
        elif isinstance(item, Mapping):
            raw_id = item.get("id")
            if not isinstance(raw_id, str) or not raw_id:
                continue
            raw_name = item.get("name")
            skill_name = str(raw_name) if isinstance(raw_name, str) and raw_name else raw_id
            raw_desc = item.get("description")
            skill_desc = str(raw_desc) if isinstance(raw_desc, str) else ""
            skills.append((raw_id, skill_name, skill_desc))
    return tuple(skills)


def _resolve_remote_target(
    target: AgentCard | Mapping[str, Any] | str,
    *,
    endpoint: str | None,
    dialect: A2ADialectOption,
    protocol_binding: A2AProtocolBindingOption,
    tenant: str,
    allow_private_endpoints: bool,
) -> _ResolvedTarget:
    if dialect not in _VALID_DIALECT_OPTIONS:
        raise ValueError("Unknown A2A bridge dialect")
    if protocol_binding not in _VALID_BINDING_OPTIONS:
        raise ValueError("Unknown A2A protocol binding")

    raw_target = cast("object", target)
    if isinstance(raw_target, str):
        _validate_a2a_endpoint_url(raw_target, allow_private_endpoints=allow_private_endpoints)
        if endpoint is not None:
            _validate_a2a_endpoint_url(endpoint, allow_private_endpoints=allow_private_endpoints)
        resolved_dialect: A2ADialect = "1.0" if dialect == "auto" else dialect
        resolved_binding: A2AProtocolBinding = "JSONRPC" if protocol_binding == "auto" else protocol_binding
        return _ResolvedTarget(
            endpoint=endpoint or raw_target,
            dialect=resolved_dialect,
            protocol_binding=resolved_binding,
            tenant=tenant,
            is_url=True,
        )

    if not isinstance(raw_target, (AgentCard, Mapping)):
        msg = f"Expected AgentCard, card mapping, or endpoint URL string, got {type(target).__name__}"
        raise TypeError(msg)

    if endpoint is not None:
        _validate_a2a_endpoint_url(endpoint, allow_private_endpoints=allow_private_endpoints)

    candidates, has_supported_interfaces, preferred_transport = _extract_card_candidates(raw_target)
    filtered = [
        candidate
        for candidate in candidates
        if candidate.protocol_binding in _SUPPORTED_BINDINGS
        and (endpoint is None or candidate.url == endpoint)
        and (not tenant or not candidate.tenant or candidate.tenant == tenant)
        and (dialect == "auto" or _A2A_VERSIONS[dialect].fullmatch(candidate.protocol_version) is not None)
        and protocol_binding in ("auto", candidate.protocol_binding)
    ]

    if dialect != "auto":
        chosen_dialect: A2ADialect = dialect
    elif any(_A2A_VERSIONS["1.0"].fullmatch(c.protocol_version) is not None for c in filtered):
        chosen_dialect = "1.0"
    elif any(_A2A_VERSIONS["0.3"].fullmatch(c.protocol_version) is not None for c in filtered):
        chosen_dialect = "0.3"
    else:
        chosen_dialect = "1.0"

    dialect_matches = [c for c in filtered if _A2A_VERSIONS[chosen_dialect].fullmatch(c.protocol_version) is not None]
    if protocol_binding != "auto":
        selected = next((c for c in dialect_matches if c.protocol_binding == protocol_binding), None)
    elif chosen_dialect == "0.3" and not has_supported_interfaces and preferred_transport == "HTTP+JSON":
        selected = next(
            (c for c in dialect_matches if c.protocol_binding == "HTTP+JSON"),
            dialect_matches[0] if dialect_matches else None,
        )
    else:
        selected = next(
            (c for c in dialect_matches if c.protocol_binding == "JSONRPC"),
            dialect_matches[0] if dialect_matches else None,
        )

    if protocol_binding != "auto":
        chosen_binding: A2AProtocolBinding = protocol_binding
    elif selected is not None:
        chosen_binding = cast("A2AProtocolBinding", selected.protocol_binding)
    else:
        chosen_binding = "JSONRPC"

    resolved_endpoint = endpoint or (selected.url if selected is not None else None)
    if resolved_endpoint is not None:
        _validate_a2a_endpoint_url(resolved_endpoint, allow_private_endpoints=allow_private_endpoints)
    resolved_tenant = tenant or (selected.tenant if selected is not None else "")

    if isinstance(raw_target, AgentCard):
        skills = tuple((skill.id, skill.name or skill.id, skill.description or "") for skill in raw_target.skills)
        card_name = raw_target.name
        card_description = raw_target.description
    else:
        skills = _extract_raw_skills(raw_target)
        card_name = str(raw_target.get("name") or "")
        card_description = str(raw_target.get("description") or "")

    return _ResolvedTarget(
        endpoint=resolved_endpoint,
        dialect=chosen_dialect,
        protocol_binding=chosen_binding,
        tenant=resolved_tenant,
        skills=skills,
        card_name=card_name,
        card_description=card_description,
    )


def _build_tool_entries(
    resolved: _ResolvedTarget,
    *,
    prefix: str | None,
    name: str | None,
    description: str | None,
) -> list[tuple[str, str, str, str | None]]:
    if resolved.is_url:
        base_name = name or "a2a_agent"
        tool_name = f"{prefix}_{base_name}" if prefix else base_name
        tool_desc = description or f"Invoke remote A2A agent at {resolved.endpoint}"
        return [(tool_name, name or base_name, tool_desc, None)]
    if resolved.skills:
        return [
            (
                f"{prefix}_{skill_id}" if prefix else skill_id,
                skill_name or (f"{prefix}_{skill_id}" if prefix else skill_id),
                skill_desc or description or skill_name or f"A2A skill {skill_id}",
                skill_id,
            )
            for skill_id, skill_name, skill_desc in resolved.skills
        ]
    base_name = name or _slugify_agent_name(resolved.card_name)
    tool_name = f"{prefix}_{base_name}" if prefix else base_name
    tool_desc = (
        description
        or resolved.card_description
        or resolved.card_name
        or f"Invoke remote A2A agent '{resolved.card_name}'"
    )
    return [(tool_name, resolved.card_name or tool_name, tool_desc, None)]


def _build_outbound_headers(
    extra_headers: Mapping[str, str],
    dialect: A2ADialect,
    context: AgentContext | None,
    *,
    rpc_params: dict[str, Any] | None = None,
) -> dict[str, str]:
    headers = dict(extra_headers)
    headers["A2A-Version"] = dialect
    headers.update(_trace_headers_a2a(context, rpc_params))
    if dialect == "0.3":
        ext_value = next((value for key, value in headers.items() if key.lower() == "a2a-extensions"), None)
        if ext_value is not None and not any(key.lower() == "x-a2a-extensions" for key in headers):
            headers["X-A2A-Extensions"] = ext_value
    return headers


def _v03_jsonrpc_params(message: Message) -> dict[str, Any]:
    params: dict[str, Any] = {"message": serialize_struct(message)}
    if message.context_id is not None:
        params["contextId"] = message.context_id
    return params


def _encode_v03_rest_part(part: Part) -> dict[str, Any]:
    if isinstance(part, TextPart):
        encoded: dict[str, Any] = {"text": part.text}
    elif isinstance(part, DataPart):
        encoded = {"data": {"data": to_json_builtins(part.data)}}
    else:
        file_payload: dict[str, Any] = {}
        if part.file.uri:
            file_payload["fileWithUri"] = part.file.uri
        elif part.file.data is not None:
            file_payload["fileWithBytes"] = part.file.data
        mime_type = part.file.mime_type or part.media_type
        if mime_type:
            file_payload["mimeType"] = mime_type
        file_name = part.file.filename or part.filename
        if file_name:
            file_payload["name"] = file_name
        encoded = {"file": file_payload}
    if part.metadata:
        encoded["metadata"] = to_json_builtins(part.metadata)
    return encoded


def _encode_v03_rest_send_body(message: Message) -> dict[str, Any]:
    body: dict[str, Any] = {
        "messageId": message.message_id,
        "role": "ROLE_USER" if message.role == "user" else "ROLE_AGENT",
        "content": [_encode_v03_rest_part(part) for part in message.parts],
    }
    if message.context_id:
        body["contextId"] = message.context_id
    if message.task_id:
        body["taskId"] = message.task_id
    if message.metadata:
        body["metadata"] = to_json_builtins(message.metadata)
    if message.extensions:
        body["extensions"] = list(message.extensions)
    return {"message": body}


def _sanitize_a2a_value(policy: FileUriPolicy, value: Any) -> Any:
    return _sanitize_v03_uri_keys(policy, policy.sanitize_value(value))


def _sanitize_v03_uri_keys(policy: FileUriPolicy, value: Any) -> Any:
    if isinstance(value, Mapping):
        out: dict[Any, Any] = {}
        for key, item in value.items():
            if key in _V03_URI_KEYS and isinstance(item, str):
                allowed, reason = policy.check_uri(item)
                if not allowed:
                    if policy.disallowed_action == DisallowedAction.REJECT:
                        raise FileUriPolicyError(reason or "Disallowed file URI")
                    if policy.disallowed_action == DisallowedAction.DROP:
                        continue
                    out[key] = policy.placeholder_text
                    continue
            out[key] = _sanitize_v03_uri_keys(policy, item)
        return out
    if isinstance(value, list):
        return [_sanitize_v03_uri_keys(policy, item) for item in value]
    if isinstance(value, tuple):
        return tuple(_sanitize_v03_uri_keys(policy, item) for item in value)
    return value


def _unwrap_rest_response(response: Any) -> dict[str, Any]:
    if not isinstance(response, Mapping):
        raise ValueError("Invalid A2A HTTP+JSON response")
    for key in ("task", "message", "msg"):
        value = response.get(key)
        if isinstance(value, Mapping):
            return dict(value)
    return dict(response)


def _trace_headers_a2a(context: AgentContext | None, params: dict[str, Any] | None = None) -> dict[str, str]:
    trace = TraceContext.current()
    if trace is None and context is not None and isinstance(context.trace_context, TraceContext):
        trace = context.trace_context
    headers: dict[str, str] = {}
    if trace is not None:
        inject_w3c_trace_context(trace, headers=headers, rpc_params=params)
    return headers


def _unwrap_v10_response(response: Any, request_id: str) -> Any:
    if not isinstance(response, Mapping) or response.get("jsonrpc") != "2.0" or response.get("id") != request_id:
        raise ValueError("Invalid A2A JSON-RPC response")
    if "error" in response:
        if not isinstance(response["error"], Mapping) or "result" in response:
            raise ValueError("Invalid A2A JSON-RPC response")
        return {"error": dict(response["error"])}
    result = response.get("result")
    if isinstance(result, Mapping):
        if "task" in result and isinstance(result["task"], Mapping) and "message" not in result:
            return dict(result["task"])
        if "message" in result and isinstance(result["message"], Mapping) and "task" not in result:
            return dict(result["message"])
        return dict(result)
    return result


def _build_a2a_tool(
    *,
    tool_name: str,
    title: str,
    description: str,
    skill_id: str | None,
    policy: FileUriPolicy,
    send_fn: Callable[[Message, AgentContext | None], Awaitable[Any]],
) -> Tool:
    input_schema: dict[str, Any] = {
        "type": "object",
        "properties": {
            "prompt": {"type": "string", "description": "Instruction or prompt for the remote A2A agent"},
            "context_id": {"type": "string", "description": "Optional conversational context ID"},
            "data": {"type": "object", "description": "Optional structured parameters"},
            "file_uris": {
                "type": "array",
                "items": {"type": "string"},
                "description": "Optional external file URIs attached as A2A FilePart items",
            },
        },
        "required": ["prompt"],
    }

    async def invoke(
        prompt: str,
        context_id: str | None = None,
        data: dict[str, Any] | None = None,
        file_uris: Sequence[str] | None = None,
        context: AgentContext | None = None,
    ) -> Any:
        parts: list[Part] = []
        if prompt or (data is None and not file_uris):
            parts.append(TextPart(text=prompt))
        if data is not None:
            parts.append(DataPart(data=data))
        if file_uris:
            parts.extend(FilePart(file=FileContent(uri=uri)) for uri in file_uris)
        raw_message = Message(
            message_id=str(uuid4()),
            role="user",
            parts=tuple(parts),
            context_id=context_id,
            metadata={"skill_id": skill_id} if skill_id is not None else None,
        )
        sanitized_message = policy.sanitize_message(raw_message)
        active_ctx = context if context is not None else AgentContext.current()
        return await send_fn(sanitized_message, active_ctx)

    invoke.__name__ = tool_name
    invoke.__doc__ = description
    return Tool(invoke, name=tool_name, title=title, description=description, input_schema=input_schema)
