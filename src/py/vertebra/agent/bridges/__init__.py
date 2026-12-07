"""Bidirectional bridges between Model Context Protocol (MCP), agents, and A2A 1.0.

This package provides translation adapters allowing agents and MCP tools/skills to be
exposed as A2A agents or MCP servers and remote agents/tools to be consumed locally.
"""

from vertebra.agent.bridges.a2a import A2AAgentBridge, agent_to_a2a, mcp_service_to_a2a
from vertebra.agent.bridges.mcp import (
    MCPToolBridge,
    a2a_card_to_mcp_tools,
    agent_to_mcp,
    discover_mcp_tools,
    mcp_to_tools,
)

__all__ = [
    "A2AAgentBridge",
    "MCPToolBridge",
    "a2a_card_to_mcp_tools",
    "agent_to_a2a",
    "agent_to_mcp",
    "discover_mcp_tools",
    "mcp_service_to_a2a",
    "mcp_to_tools",
]
