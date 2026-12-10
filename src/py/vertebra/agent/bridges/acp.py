"""Bridges between Vertebra agents, external ACP agents, Vertebra tools, and A2A 1.0 services."""

from __future__ import annotations

from typing import Literal
from uuid import uuid4

from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.models import AgentCard, AgentSkill, Artifact, Message, TaskStatus, TextPart
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.acp.client import ACPClient
from vertebra.agent.acp.models import ACPConfig, ACPSessionUpdate
from vertebra.agent.acp.service import ACPService
from vertebra.agent.agents import Agent, AgentGroup
from vertebra.agent.core.schema import Tool, ToolAnnotations, ToolSpec
from vertebra.agent.mcp.skills import SkillCatalog
from vertebra.agent.runtime import AgentRuntime, BatchedModelProvider, ModelProvider
from vertebra.agent.sessions import AgentSessionStore

__all__ = (
    "acp_to_a2a",
    "acp_to_tools",
    "agent_to_acp",
)


def agent_to_acp(
    agent: Agent | AgentGroup,
    *,
    model_provider: ModelProvider | BatchedModelProvider | None = None,
    config: ACPConfig | None = None,
    session_store: AgentSessionStore | None = None,
    skill_catalog: SkillCatalog | None = None,
) -> ACPService:
    """Wrap a Vertebra ``Agent`` or ``AgentGroup`` as an ``ACPService``."""
    resolved_config = config or ACPConfig(
        agent_name=agent.name,
        agent_title=agent.name,
    )
    runtime = AgentRuntime(agent=agent, model_provider=model_provider)
    return ACPService(
        runtime=runtime,
        config=resolved_config,
        session_store=session_store,
        skill_catalog=skill_catalog,
    )


def acp_to_tools(
    client: ACPClient,
    *,
    cwd: str,
    tool_name: str = "acp_agent",
    description: str = "Delegate a task to an external ACP agent.",
) -> list[Tool]:
    """Wrap an external ``ACPClient`` as a callable Vertebra ``Tool``."""

    async def invoke_acp_agent(prompt: str, session_id: str | None = None) -> dict[str, str]:
        chunks: list[str] = []

        def on_update(update: ACPSessionUpdate) -> None:
            if (
                update.session_update == "agent_message_chunk"
                and update.content is not None
                and not isinstance(update.content, tuple)
                and update.content.text
            ):
                chunks.append(update.content.text)

        active_session_id = session_id
        if not active_session_id:
            created = await client.new_session(cwd)
            active_session_id = str(created["sessionId"])
        result = await client.prompt(active_session_id, prompt, on_update=on_update)
        return {
            "session_id": active_session_id,
            "stop_reason": str(result.get("stopReason") or "end_turn"),
            "text": "".join(chunks),
        }

    return [
        Tool(
            spec=ToolSpec(
                name=tool_name,
                description=description,
                input_schema={
                    "type": "object",
                    "properties": {
                        "prompt": {"type": "string", "description": "Task prompt to send to the ACP agent."},
                        "session_id": {
                            "type": "string",
                            "description": "Optional existing ACP session ID to continue.",
                        },
                    },
                    "required": ["prompt"],
                },
                annotations=ToolAnnotations(open_world=True),
            ),
            fn=invoke_acp_agent,
        )
    ]


def acp_to_a2a(
    client: ACPClient,
    *,
    cwd: str,
    name: str = "acp-agent",
    description: str = "A2A 1.0 service delegating tasks to an external ACP agent.",
    base_url: str = "http://localhost:8000",
    path: str = "/a2a",
) -> A2AService:
    """Expose an external ``ACPClient`` as a standard A2A 1.0 ``A2AService``."""
    context_sessions: dict[str, str] = {}

    async def execute(
        message: Message,
        context_id: str | None,
        task_id: str,
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        _ = task_id
        prompt_text = "\n".join(part.text for part in message.parts if isinstance(part, TextPart) and part.text)
        session_id = context_sessions.get(context_id) if context_id else None
        if not session_id:
            created = await client.new_session(cwd)
            session_id = str(created["sessionId"])
            if context_id:
                context_sessions[context_id] = session_id

        chunks: list[str] = []

        def on_update(update: ACPSessionUpdate) -> None:
            if (
                update.session_update == "agent_message_chunk"
                and update.content is not None
                and not isinstance(update.content, tuple)
                and update.content.text
            ):
                chunks.append(update.content.text)

        result = await client.prompt(session_id, prompt_text, on_update=on_update)
        stop_reason = str(result.get("stopReason") or "end_turn")
        state: Literal["canceled", "completed"] = "canceled" if stop_reason == "cancelled" else "completed"
        artifact = Artifact(
            artifact_id=f"acp-{uuid4().hex[:12]}",
            parts=(TextPart(text="".join(chunks)),),
        )
        return TaskStatus(state=state), (artifact,)

    card = AgentCard(
        name=name,
        description=description,
        version="1.0",
        skills=(AgentSkill(id="prompt", name="ACP Prompt", description=description),),
    )
    return A2AService(
        config=A2AConfig(agent_card=card, base_url=base_url, path=path),
        executor=execute,
    )
