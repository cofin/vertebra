"""Vertebra Extendable Agentic Harness.

Provides native MCP 2026-07-28, A2A 1.0, ACP, multi-turn AgentRuntime,
Workflow DAG orchestration, pluggable session stores, and streaming chat controllers.
"""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent import (
        a2a,
        acp,
        artifacts,
        bots,
        bridges,
        classifiers,
        environments,
        eval,  # noqa: A004
        gcp,
        hooks,
        live,
        mcp,
        tools,
        ui,
    )
    from vertebra.agent.a2a import A2AService
    from vertebra.agent.acp import ACPMount
    from vertebra.agent.agents import Agent, AgentGroup, AgentMessage
    from vertebra.agent.controller import AgentChatController
    from vertebra.agent.core import AgentContext, CallerIdentity, Tool, ToolCall, ToolResult, tool
    from vertebra.agent.mcp import MCPClient, MCPServer
    from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
    from vertebra.agent.runtime import (
        AgentRuntime,
        AgentStreamFrame,
        ModelDelta,
        ModelProvider,
        TurnRequest,
        TurnResponse,
    )
    from vertebra.agent.services import AgentServices
    from vertebra.agent.sessions import AgentSessionStore
    from vertebra.agent.workflow import Workflow, WorkflowContext, WorkflowEngine, node

__all__ = (
    "A2AService",
    "ACPMount",
    "Agent",
    "AgentChatController",
    "AgentContext",
    "AgentGroup",
    "AgentMessage",
    "AgentPlugin",
    "AgentPluginConfig",
    "AgentRuntime",
    "AgentServices",
    "AgentSessionStore",
    "AgentStreamFrame",
    "CallerIdentity",
    "MCPClient",
    "MCPServer",
    "ModelDelta",
    "ModelProvider",
    "Tool",
    "ToolCall",
    "ToolResult",
    "TurnRequest",
    "TurnResponse",
    "Workflow",
    "WorkflowContext",
    "WorkflowEngine",
    "a2a",
    "acp",
    "artifacts",
    "bots",
    "bridges",
    "classifiers",
    "environments",
    "eval",
    "gcp",
    "hooks",
    "live",
    "mcp",
    "node",
    "tool",
    "tools",
    "ui",
)

__lazy_modules__ = [
    "vertebra.agent.a2a",
    "vertebra.agent.acp",
    "vertebra.agent.agents",
    "vertebra.agent.aistudio",
    "vertebra.agent.artifacts",
    "vertebra.agent.bots",
    "vertebra.agent.bridges",
    "vertebra.agent.classifiers",
    "vertebra.agent.confirmation",
    "vertebra.agent.controller",
    "vertebra.agent.core",
    "vertebra.agent.environments",
    "vertebra.agent.eval",
    "vertebra.agent.gcp",
    "vertebra.agent.hooks",
    "vertebra.agent.live",
    "vertebra.agent.mcp",
    "vertebra.agent.planning",
    "vertebra.agent.plugin",
    "vertebra.agent.providers",
    "vertebra.agent.runtime",
    "vertebra.agent.services",
    "vertebra.agent.sessions",
    "vertebra.agent.stdio",
    "vertebra.agent.telemetry",
    "vertebra.agent.tools",
    "vertebra.agent.ui",
    "vertebra.agent.workflow",
    "vertebra.agent.workflow_store",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "A2AService": ("vertebra.agent.a2a", "A2AService"),
    "ACPMount": ("vertebra.agent.acp", "ACPMount"),
    "Agent": ("vertebra.agent.agents", "Agent"),
    "AgentChatController": ("vertebra.agent.controller", "AgentChatController"),
    "AgentContext": ("vertebra.agent.core", "AgentContext"),
    "AgentGroup": ("vertebra.agent.agents", "AgentGroup"),
    "AgentMessage": ("vertebra.agent.agents", "AgentMessage"),
    "AgentPlugin": ("vertebra.agent.plugin", "AgentPlugin"),
    "AgentPluginConfig": ("vertebra.agent.plugin", "AgentPluginConfig"),
    "AgentRuntime": ("vertebra.agent.runtime", "AgentRuntime"),
    "AgentServices": ("vertebra.agent.services", "AgentServices"),
    "AgentSessionStore": ("vertebra.agent.sessions", "AgentSessionStore"),
    "AgentStreamFrame": ("vertebra.agent.runtime", "AgentStreamFrame"),
    "CallerIdentity": ("vertebra.agent.core", "CallerIdentity"),
    "MCPClient": ("vertebra.agent.mcp", "MCPClient"),
    "MCPServer": ("vertebra.agent.mcp", "MCPServer"),
    "ModelDelta": ("vertebra.agent.runtime", "ModelDelta"),
    "ModelProvider": ("vertebra.agent.runtime", "ModelProvider"),
    "Tool": ("vertebra.agent.core", "Tool"),
    "ToolCall": ("vertebra.agent.core", "ToolCall"),
    "ToolResult": ("vertebra.agent.core", "ToolResult"),
    "TurnRequest": ("vertebra.agent.runtime", "TurnRequest"),
    "TurnResponse": ("vertebra.agent.runtime", "TurnResponse"),
    "Workflow": ("vertebra.agent.workflow", "Workflow"),
    "WorkflowContext": ("vertebra.agent.workflow", "WorkflowContext"),
    "WorkflowEngine": ("vertebra.agent.workflow", "WorkflowEngine"),
    "a2a": ("vertebra.agent.a2a", ""),
    "acp": ("vertebra.agent.acp", ""),
    "artifacts": ("vertebra.agent.artifacts", ""),
    "bots": ("vertebra.agent.bots", ""),
    "bridges": ("vertebra.agent.bridges", ""),
    "classifiers": ("vertebra.agent.classifiers", ""),
    "environments": ("vertebra.agent.environments", ""),
    "eval": ("vertebra.agent.eval", ""),
    "gcp": ("vertebra.agent.gcp", ""),
    "hooks": ("vertebra.agent.hooks", ""),
    "live": ("vertebra.agent.live", ""),
    "mcp": ("vertebra.agent.mcp", ""),
    "node": ("vertebra.agent.workflow", "node"),
    "tool": ("vertebra.agent.core", "tool"),
    "tools": ("vertebra.agent.tools", ""),
    "ui": ("vertebra.agent.ui", ""),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
