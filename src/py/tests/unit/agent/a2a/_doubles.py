"""Shared A2A caller, message, and AgentCard test helpers."""

from vertebra.agent.a2a.models import AgentCard, AgentInterface, AgentSkill, Message, TextPart
from vertebra.agent.core.context import AgentContext, CallerIdentity


def caller(name: str, tenant: str = "team") -> AgentContext:
    """Build a test caller with a verified tenant and principal."""
    return AgentContext(identity=CallerIdentity(user_id=name, tenant_id=tenant))


def message(
    message_id: str, text: str = "start", *, task_id: str | None = None, context_id: str | None = None
) -> Message:
    """Build an incoming A2A message with optional task or context references."""
    return Message(
        message_id=message_id, role="user", parts=(TextPart(text=text),), task_id=task_id, context_id=context_id
    )


def _sample_card(route_path: str = "/a2a") -> AgentCard:
    interface = AgentInterface(
        url=f"http://localhost:8000{route_path}",
        protocol_binding="JSONRPC",
        protocol_version="1.0",
    )
    skill = AgentSkill(
        id="summarize",
        name="Summarizer",
        description="Summarizes text into bullet points",
        tags=("nlp", "text"),
        examples=("Summarize the latest quarterly report",),
    )
    return AgentCard(
        name="test-agent",
        description="A2A test agent",
        version="1.0",
        supported_interfaces=(interface,),
        skills=(skill,),
    )
