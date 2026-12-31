"""Bridges between Vertebra agents, external ACP agents, Vertebra tools, and A2A 1.0 services."""

import asyncio
import logging
from collections import OrderedDict
from typing import Literal
from uuid import uuid4

from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.models import AgentCard, AgentSkill, Artifact, Message, TaskStatus, TextPart
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.acp.client import ACPClient
from vertebra.agent.acp.connection import ACPProtocolError
from vertebra.agent.acp.models import ACPConfig, ACPSessionUpdate
from vertebra.agent.acp.service import ACPService
from vertebra.agent.agents import Agent, AgentGroup
from vertebra.agent.core.schema import Tool, ToolAnnotations, ToolSpec
from vertebra.agent.core.validation import require_positive_int
from vertebra.agent.mcp.skills import SkillCatalog
from vertebra.agent.runtime import AgentRuntime, BatchedModelProvider, ModelProvider
from vertebra.agent.sessions import AgentSessionStore
from vertebra.utils.concurrency import shield_cleanup

__all__ = (
    "acp_to_a2a",
    "acp_to_tools",
    "agent_to_acp",
)

logger = logging.getLogger(__name__)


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

        ephemeral = not session_id
        active_session_id = session_id
        if not active_session_id:
            created = await client.new_session(cwd)
            active_session_id = str(created["sessionId"])
        try:
            result = await client.prompt(active_session_id, prompt, on_update=on_update)
        finally:
            if ephemeral:
                try:
                    await shield_cleanup(client.close_session(active_session_id))
                except (ACPProtocolError, OSError, RuntimeError):
                    logger.debug("Failed to close ephemeral ACP tool session %s", active_session_id, exc_info=True)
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
    max_sessions: int = 1024,
) -> A2AService:
    """Expose an external ``ACPClient`` as a standard A2A 1.0 ``A2AService``."""
    validated_max_sessions = require_positive_int(max_sessions, "max_sessions")
    context_sessions: OrderedDict[str, str] = OrderedDict()
    sessions_lock = asyncio.Lock()

    async def execute(
        message: Message,
        context_id: str | None,
        task_id: str,
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        _ = task_id
        prompt_text = "\n".join(part.text for part in message.parts if isinstance(part, TextPart) and part.text)
        ephemeral = not context_id
        session_id: str | None = None
        if context_id:
            async with sessions_lock:
                existing = context_sessions.get(context_id)
                if existing is not None:
                    context_sessions.move_to_end(context_id)
                    session_id = existing

        if session_id is None:
            created = await client.new_session(cwd)
            session_id = str(created["sessionId"])
            if context_id:
                evicted: list[str] = []
                async with sessions_lock:
                    existing = context_sessions.get(context_id)
                    if existing is not None:
                        context_sessions.move_to_end(context_id)
                        evicted.append(session_id)
                        session_id = existing
                    else:
                        context_sessions[context_id] = session_id
                        while len(context_sessions) > validated_max_sessions:
                            _, evicted_sid = context_sessions.popitem(last=False)
                            evicted.append(evicted_sid)
                for evicted_sid in evicted:
                    try:
                        await client.close_session(evicted_sid)
                    except (ACPProtocolError, OSError, RuntimeError):
                        logger.debug("Failed to close evicted ACP A2A session %s", evicted_sid, exc_info=True)

        chunks: list[str] = []

        def on_update(update: ACPSessionUpdate) -> None:
            if (
                update.session_update == "agent_message_chunk"
                and update.content is not None
                and not isinstance(update.content, tuple)
                and update.content.text
            ):
                chunks.append(update.content.text)

        try:
            result = await client.prompt(session_id, prompt_text, on_update=on_update)
        finally:
            if ephemeral:
                try:
                    await shield_cleanup(client.close_session(session_id))
                except (ACPProtocolError, OSError, RuntimeError):
                    logger.debug("Failed to close ephemeral ACP A2A session %s", session_id, exc_info=True)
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
