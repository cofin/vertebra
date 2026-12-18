"""Bridges projecting MCP services and agents into A2A 1.0 services.

This module provides A2AAgentBridge, mcp_service_to_a2a, and agent_to_a2a for exposing
an MCPCore, Agent, or AgentGroup as an A2A 1.0 AgentCard and executable A2AService.
"""

import secrets
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from typing import Any

from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.models import (
    AgentCard,
    AgentInterface,
    AgentSkill,
    Artifact,
    DataPart,
    Message,
    TaskState,
    TaskStatus,
    TextPart,
)
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.a2a.tasks import A2ATaskStore
from vertebra.agent.agents import Agent, AgentGroup
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.skills import Skill
from vertebra.agent.runtime import AgentRuntime, BatchedModelProvider, ModelProvider, TurnRequest
from vertebra.utils.serializers import encode_json

__all__ = [
    "A2AAgentBridge",
    "agent_to_a2a",
    "mcp_service_to_a2a",
]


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
    ) -> A2AService:
        """Create an A2AService wrapping an MCPCore instance."""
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
                artifact = Artifact(
                    artifact_id=f"art-{secrets.token_hex(4)}",
                    name=target_name,
                    parts=(TextPart(text=skill_content),),
                )
                reply = Message(
                    message_id=f"msg-reply-{secrets.token_hex(4)}",
                    role="agent",
                    parts=(TextPart(text=f"Skill {target_name} loaded"),),
                    task_id=task_id,
                    context_id=context_id,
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
                artifact = Artifact(
                    artifact_id=f"art-{secrets.token_hex(4)}",
                    name=target_name,
                    parts=(DataPart(data=resp),),
                )
                reply = Message(
                    message_id=f"msg-reply-{secrets.token_hex(4)}",
                    role="agent",
                    parts=(TextPart(text=f"Tool {target_name} completed"),),
                    task_id=task_id,
                    context_id=context_id,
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
) -> A2AService:
    """Project an MCPCore instance into an A2AService."""
    return A2AAgentBridge.from_mcp_service(
        mcp_service,
        base_url=base_url,
        path=path,
        name=name,
        description=description,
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
        AgentContext | None | Awaitable[AgentContext | None],
    ]
    | None = None,
    tenant_header: str | None = "X-A2A-Tenant",
    agent_card_route_opt: Mapping[str, Any] | None = None,
    enable_rest: bool = True,
    name: str | None = None,
    description: str = "",
) -> A2AService:
    """Expose an ``Agent`` or ``AgentGroup`` directly as an executable A2A 1.0 ``A2AService``."""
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
        prompt, data_items = _extract_message_prompt(message)
        base_context = AgentContext.current()
        ctx = await maybe_await(context_builder(base_context, message)) if context_builder is not None else base_context
        request_metadata: dict[str, Any] = dict(message.metadata) if isinstance(message.metadata, Mapping) else {}
        if data_items:
            request_metadata["data"] = data_items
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
        reply = Message(
            message_id=f"msg-reply-{secrets.token_hex(4)}",
            role="agent",
            parts=(TextPart(text=reply_text),),
            task_id=task_id,
            context_id=context_id,
            metadata=reply_metadata,
        )
        status = TaskStatus(
            state=state,
            message=reply,
            timestamp=datetime.now(UTC).isoformat(),
        )
        artifacts: tuple[Artifact, ...] = ()
        if state == "completed" or turn.text:
            artifacts = (
                Artifact(
                    artifact_id=f"art-{secrets.token_hex(4)}",
                    name=turn.agent_name or card_name,
                    parts=(TextPart(text=turn.text),),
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
    )
    return A2AService(
        config=config,
        task_store=task_store,
        executor=_executor,
        telemetry=effective_runtime.telemetry,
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
