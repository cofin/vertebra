"""Typed registry of agent protocol services attached to a Vertebra or host application."""

from collections.abc import Mapping, MutableMapping, Sequence
from typing import TYPE_CHECKING, Any, Final

import msgspec

if TYPE_CHECKING:
    from vertebra.agent.a2a.service import A2AService
    from vertebra.agent.acp.service import ACPService
    from vertebra.agent.bots.router import BotRouter
    from vertebra.agent.bots.types import BotAdapter
    from vertebra.agent.mcp.service import MCPCore
    from vertebra.agent.runtime import AgentRuntime

__all__ = (
    "AGENT_SERVICES_STATE_KEY",
    "AgentServices",
)

AGENT_SERVICES_STATE_KEY: Final = "vertebra_agent"


class AgentServices(msgspec.Struct, frozen=True):
    """Typed container of agent protocol services registered on an application.

    Stored under ``AGENT_SERVICES_STATE_KEY`` in application ``state`` (or
    ``app.extensions`` for Flask) so CLI commands and stdio runners discover
    mounted MCP, A2A, ACP, bot adapters, and runtime instances without attribute probing.
    """

    mcp: "MCPCore | None" = None
    """Mounted MCPCore service instance, if configured."""
    a2a: "A2AService | None" = None
    """Mounted A2AService instance, if configured."""
    acp: "ACPService | None" = None
    """Mounted ACPService instance, if configured."""
    runtime: "AgentRuntime | None" = None
    """Mounted AgentRuntime instance, if configured."""
    bots: "tuple[BotAdapter, ...]" = ()
    """Mounted native chat bot adapters, if configured."""
    bot_router: "BotRouter | None" = None
    """Mounted BotRouter dispatching chat bot webhooks and dev loops, if configured."""

    @classmethod
    def register(
        cls,
        target: Any,
        *,
        mcp: "MCPCore | None" = None,
        a2a: "A2AService | None" = None,
        acp: "ACPService | None" = None,
        runtime: "AgentRuntime | None" = None,
        bots: "Sequence[BotAdapter] | None" = None,
        bot_router: "BotRouter | None" = None,
    ) -> "AgentServices":
        """Attach or merge agent services onto ``target`` under ``AGENT_SERVICES_STATE_KEY``."""
        existing = cls.from_app(target)
        resolved_bots = tuple(bots) if bots is not None else (existing.bots if existing is not None else ())
        merged = cls(
            mcp=mcp if mcp is not None else (existing.mcp if existing is not None else None),
            a2a=a2a if a2a is not None else (existing.a2a if existing is not None else None),
            acp=acp if acp is not None else (existing.acp if existing is not None else None),
            runtime=runtime if runtime is not None else (existing.runtime if existing is not None else None),
            bots=resolved_bots,
            bot_router=bot_router
            if bot_router is not None
            else (existing.bot_router if existing is not None else None),
        )
        _store_agent_services(target, merged)
        return merged

    @classmethod
    def from_app(cls, app: Any) -> "AgentServices | None":
        """Return the ``AgentServices`` registered on ``app``, or ``None`` when absent."""
        if app is None:
            return None
        if isinstance(app, cls):
            return app

        state = getattr(app, "state", None)
        if state is not None:
            candidate = (
                state.get(AGENT_SERVICES_STATE_KEY)
                if isinstance(state, Mapping)
                else getattr(state, AGENT_SERVICES_STATE_KEY, None)
            )
            if isinstance(candidate, cls):
                return candidate

        extensions = getattr(app, "extensions", None)
        if isinstance(extensions, Mapping):
            candidate = extensions.get(AGENT_SERVICES_STATE_KEY)
            if isinstance(candidate, cls):
                return candidate

        return None


def _store_agent_services(target: Any, services: AgentServices) -> None:
    """Persist ``services`` in ``target.state`` or ``target.extensions``."""
    state = getattr(target, "state", None)
    if state is not None:
        if isinstance(state, MutableMapping):
            state[AGENT_SERVICES_STATE_KEY] = services
            return
        try:
            setattr(state, AGENT_SERVICES_STATE_KEY, services)
        except (AttributeError, TypeError):
            if hasattr(state, "__setitem__"):
                state[AGENT_SERVICES_STATE_KEY] = services
                return
        else:
            return

    extensions = getattr(target, "extensions", None)
    if isinstance(extensions, MutableMapping):
        extensions[AGENT_SERVICES_STATE_KEY] = services
        return

    msg = f"Cannot register AgentServices on target of type {type(target).__qualname__!r}"
    raise TypeError(msg)
