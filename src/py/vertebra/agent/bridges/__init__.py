"""Bidirectional bridges between Model Context Protocol (MCP), agents, A2A 1.0, and ACP.

This package provides translation adapters allowing agents and MCP tools/skills to be
exposed as A2A or ACP agents or MCP servers and remote agents/tools to be consumed locally.
"""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.bridges.a2a import (
        A2AAgentBridge,
        A2AClient,
        DiscoveredA2ATools,
        a2a_to_tools,
        agent_to_a2a,
        mcp_service_to_a2a,
    )
    from vertebra.agent.bridges.acp import acp_to_a2a, acp_to_tools, agent_to_acp
    from vertebra.agent.bridges.mcp import (
        MCPToolBridge,
        a2a_card_to_mcp_tools,
        agent_to_mcp,
        discover_mcp_tools,
        mcp_to_tools,
        workflow_to_mcp,
    )

__all__ = [
    "A2AAgentBridge",
    "A2AClient",
    "DiscoveredA2ATools",
    "MCPToolBridge",
    "a2a_card_to_mcp_tools",
    "a2a_to_tools",
    "acp_to_a2a",
    "acp_to_tools",
    "agent_to_a2a",
    "agent_to_acp",
    "agent_to_mcp",
    "discover_mcp_tools",
    "mcp_service_to_a2a",
    "mcp_to_tools",
    "workflow_to_mcp",
]

_EXPORTS: dict[str, tuple[str, str]] = {
    "A2AAgentBridge": ("vertebra.agent.bridges.a2a", "A2AAgentBridge"),
    "A2AClient": ("vertebra.agent.bridges.a2a", "A2AClient"),
    "DiscoveredA2ATools": ("vertebra.agent.bridges.a2a", "DiscoveredA2ATools"),
    "MCPToolBridge": ("vertebra.agent.bridges.mcp", "MCPToolBridge"),
    "a2a_card_to_mcp_tools": ("vertebra.agent.bridges.mcp", "a2a_card_to_mcp_tools"),
    "a2a_to_tools": ("vertebra.agent.bridges.a2a", "a2a_to_tools"),
    "acp_to_a2a": ("vertebra.agent.bridges.acp", "acp_to_a2a"),
    "acp_to_tools": ("vertebra.agent.bridges.acp", "acp_to_tools"),
    "agent_to_a2a": ("vertebra.agent.bridges.a2a", "agent_to_a2a"),
    "agent_to_acp": ("vertebra.agent.bridges.acp", "agent_to_acp"),
    "agent_to_mcp": ("vertebra.agent.bridges.mcp", "agent_to_mcp"),
    "discover_mcp_tools": ("vertebra.agent.bridges.mcp", "discover_mcp_tools"),
    "mcp_service_to_a2a": ("vertebra.agent.bridges.a2a", "mcp_service_to_a2a"),
    "mcp_to_tools": ("vertebra.agent.bridges.mcp", "mcp_to_tools"),
    "workflow_to_mcp": ("vertebra.agent.bridges.mcp", "workflow_to_mcp"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORTS)
