"""Bridges projecting MCP services and agents into A2A 1.0 services.

This module provides A2AAgentBridge, mcp_service_to_a2a, and agent_to_a2a for exposing
an MCPCore, Agent, or AgentGroup as an A2A 1.0 AgentCard and executable A2AService.
"""

import ipaddress
import re
import secrets
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any, Literal, Self, cast
from urllib.parse import urlsplit
from uuid import uuid4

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
from vertebra.agent.a2a.policy import FileUriPolicy
from vertebra.agent.a2a.service import A2AService, serialize_struct
from vertebra.agent.a2a.tasks import A2ATaskStore
from vertebra.agent.a2a.wire import SendMessageParams, message_to_wire
from vertebra.agent.agents import Agent, AgentGroup
from vertebra.agent.core.awaitables import aclose_quietly, maybe_await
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
    "DiscoveredA2ATools",
    "a2a_to_tools",
    "agent_to_a2a",
    "mcp_service_to_a2a",
]

_A2A_VERSIONS: dict[str, re.Pattern[str]] = {
    "1.0": re.compile(r"1\.0(?:\.[0-9]+)?"),
    "0.3": re.compile(r"0\.3(?:\.[0-9]+)?"),
}
_NON_SLUG_RE: re.Pattern[str] = re.compile(r"[^a-zA-Z0-9]+")
_NUMERIC_HOST_RE: re.Pattern[str] = re.compile(r"(?:0[xX][0-9a-fA-F]+|[0-9]+)(?:\.(?:0[xX][0-9a-fA-F]+|[0-9]+)){0,3}")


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
    target: AgentCard | str,
    *,
    transport: Any | None = None,
    client: AsyncHttpRequester | None = None,
    file_uri_policy: FileUriPolicy | None = None,
    prefix: str | None = None,
    endpoint: str | None = None,
    dialect: Literal["1.0", "0.3"] = "1.0",
    tenant: str = "",
    headers: Mapping[str, str] | None = None,
    name: str | None = None,
    description: str | None = None,
    allow_private_endpoints: bool = False,
) -> DiscoveredA2ATools:
    """Project a remote A2A ``AgentCard`` or endpoint URL into callable Vertebra ``Tool`` objects."""
    if dialect not in ("1.0", "0.3"):
        raise ValueError("Unknown A2A bridge dialect")
    policy = file_uri_policy if file_uri_policy is not None else FileUriPolicy()
    extra_headers = dict(headers) if headers is not None else {}

    resolved_endpoint: str | None = None
    resolved_tenant = tenant
    tool_entries: list[tuple[str, str, str, str | None]] = []

    raw_target = cast("object", target)
    if isinstance(raw_target, str):
        _validate_a2a_endpoint_url(raw_target, allow_private_endpoints=allow_private_endpoints)
        if endpoint is not None:
            _validate_a2a_endpoint_url(endpoint, allow_private_endpoints=allow_private_endpoints)
        resolved_endpoint = endpoint or raw_target
        base_name = name or "a2a_agent"
        tool_name = f"{prefix}_{base_name}" if prefix else base_name
        tool_desc = description or f"Invoke remote A2A agent at {resolved_endpoint}"
        tool_entries.append((tool_name, name or base_name, tool_desc, None))
    elif isinstance(raw_target, AgentCard):
        if endpoint is not None:
            _validate_a2a_endpoint_url(endpoint, allow_private_endpoints=allow_private_endpoints)
        interface = _select_a2a_interface(raw_target, endpoint, dialect, tenant)
        resolved_endpoint = endpoint or (interface.url if interface is not None else None)
        if resolved_endpoint is not None:
            _validate_a2a_endpoint_url(resolved_endpoint, allow_private_endpoints=allow_private_endpoints)
        if interface is not None and not resolved_tenant and interface.tenant:
            resolved_tenant = interface.tenant
        if raw_target.skills:
            for skill in raw_target.skills:
                skill_tool_name = f"{prefix}_{skill.id}" if prefix else skill.id
                skill_title = skill.name or skill_tool_name
                skill_desc = skill.description or description or skill.name or f"A2A skill {skill.id}"
                tool_entries.append((skill_tool_name, skill_title, skill_desc, skill.id))
        else:
            base_name = name or _slugify_agent_name(raw_target.name)
            tool_name = f"{prefix}_{base_name}" if prefix else base_name
            tool_desc = (
                description
                or raw_target.description
                or raw_target.name
                or f"Invoke remote A2A agent '{raw_target.name}'"
            )
            tool_entries.append((tool_name, raw_target.name or tool_name, tool_desc, None))
    else:
        msg = f"Expected AgentCard or endpoint URL string, got {type(target).__name__}"
        raise TypeError(msg)

    owned_client: AsyncHttpClient | None = None

    def _get_client() -> AsyncHttpRequester:
        nonlocal owned_client
        if client is not None:
            return client
        if owned_client is None:
            owned_client = AsyncHttpClient(
                follow_redirects=False,
                address_policy="private" if allow_private_endpoints else "public",
            )
        return owned_client

    async def _close_owned_client() -> None:
        nonlocal owned_client
        active, owned_client = owned_client, None
        if active is not None:
            await aclose_quietly(active)

    send_message_method = getattr(transport, "send_message", None) if transport is not None else None
    send_fn: Callable[[Message, AgentContext | None], Awaitable[Any]]

    if callable(send_message_method):

        async def _send_interactions(message: Message, context: AgentContext | None) -> Any:
            _ = context
            result = await maybe_await(send_message_method(message))
            if isinstance(result, Task):
                return policy.sanitize_value(serialize_struct(policy.sanitize_task(result)))
            if isinstance(result, Message):
                return policy.sanitize_value(serialize_struct(policy.sanitize_message(result)))
            return policy.sanitize_value(result)

        send_fn = _send_interactions
    else:
        post: Callable[[dict[str, Any], dict[str, str]], Awaitable[dict[str, Any]]]
        if transport is not None:
            if not callable(transport):
                msg = "a2a_to_tools transport must be callable or provide send_message()"
                raise TypeError(msg)

            async def _callable_post(payload: dict[str, Any], req_headers: dict[str, str]) -> dict[str, Any]:
                return cast("dict[str, Any]", await maybe_await(transport(payload, req_headers)))

            post = _callable_post
        else:
            post = _http_json_transport(
                resolved_endpoint,
                _get_client,
                allow_private_endpoints=allow_private_endpoints,
            )

        if dialect == "1.0":

            async def _send_v10(message: Message, context: AgentContext | None) -> Any:
                request_id = str(uuid4())
                wire_msg = message_to_wire(message)
                params = to_json_builtins(SendMessageParams(tenant=resolved_tenant, message=wire_msg))
                req_headers = {**extra_headers, "A2A-Version": "1.0", **_trace_headers_a2a(context)}
                response = await post(
                    {"jsonrpc": "2.0", "id": request_id, "method": "SendMessage", "params": params},
                    req_headers,
                )
                return policy.sanitize_value(_unwrap_v10_response(response, request_id))

            send_fn = _send_v10
        else:

            async def _send_v03(message: Message, context: AgentContext | None) -> Any:
                params = {"message": serialize_struct(message), "contextId": message.context_id}
                req_headers = {**extra_headers, **_trace_headers_a2a(context, params)}
                response = await post(
                    {"jsonrpc": "2.0", "id": str(uuid4()), "method": "message/send", "params": params},
                    req_headers,
                )
                raw = {"error": response["error"]} if "error" in response else response.get("result", response)
                return policy.sanitize_value(raw)

            send_fn = _send_v03

    return DiscoveredA2ATools(
        [
            _build_a2a_tool(
                tool_name=entry_name,
                title=entry_title,
                description=entry_desc,
                skill_id=skill_id,
                policy=policy,
                send_fn=send_fn,
            )
            for entry_name, entry_title, entry_desc, skill_id in tool_entries
        ],
        close_fn=_close_owned_client,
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


def _select_a2a_interface(
    card: AgentCard,
    endpoint: str | None,
    dialect: Literal["1.0", "0.3"],
    tenant: str,
) -> AgentInterface | None:
    return next(
        (
            iface
            for iface in card.supported_interfaces
            if iface.url
            and iface.protocol_binding == "JSONRPC"
            and _A2A_VERSIONS[dialect].fullmatch(iface.protocol_version) is not None
            and (endpoint is None or iface.url == endpoint)
            and (not tenant or not iface.tenant or iface.tenant == tenant)
        ),
        None,
    )


def _trace_headers_a2a(context: AgentContext | None, params: dict[str, Any] | None = None) -> dict[str, str]:
    trace = TraceContext.current()
    if trace is None and context is not None and isinstance(context.trace_context, TraceContext):
        trace = context.trace_context
    headers: dict[str, str] = {}
    if trace is not None:
        inject_w3c_trace_context(trace, headers=headers, rpc_params=params)
    return headers


def _http_json_transport(
    url: str | None,
    get_client: Callable[[], AsyncHttpRequester],
    *,
    allow_private_endpoints: bool = False,
) -> Callable[[dict[str, Any], dict[str, str]], Awaitable[dict[str, Any]]]:
    if url is None:
        raise ValueError("An absolute HTTP JSON-RPC endpoint is required for the A2A bridge")
    _validate_a2a_endpoint_url(url, allow_private_endpoints=allow_private_endpoints)

    async def _request(payload: dict[str, Any], req_headers: dict[str, str]) -> dict[str, Any]:
        response = await get_client().request(
            "POST",
            url,
            headers={"Content-Type": "application/json", "Accept": "application/json", **req_headers},
            body=encode_json_bytes(payload),
        )
        response.raise_for_status()
        envelope = decode_json(response.content)
        if not isinstance(envelope, dict):
            raise ValueError("Invalid A2A JSON-RPC response")
        return envelope

    return _request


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
