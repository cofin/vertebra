"""Outbound MCP client transport implementations and configuration loaders."""

from __future__ import annotations

from typing import TYPE_CHECKING

from vertebra.agent._lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.mcp.client import MCPTransport, validate_mcp_server_url
    from vertebra.agent.mcp.transports.memory import InMemoryMCPTransport
    from vertebra.agent.mcp.transports.multi import MultiServerMCPTransport, parse_mcp_servers_config
    from vertebra.agent.mcp.transports.stdio import StdioMCPTransport, StdioServerConfig

__all__ = (
    "InMemoryMCPTransport",
    "MCPTransport",
    "MultiServerMCPTransport",
    "StdioMCPTransport",
    "StdioServerConfig",
    "parse_mcp_servers_config",
    "validate_mcp_server_url",
)

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "InMemoryMCPTransport": ("vertebra.agent.mcp.transports.memory", "InMemoryMCPTransport"),
    "MCPTransport": ("vertebra.agent.mcp.client", "MCPTransport"),
    "MultiServerMCPTransport": ("vertebra.agent.mcp.transports.multi", "MultiServerMCPTransport"),
    "StdioMCPTransport": ("vertebra.agent.mcp.transports.stdio", "StdioMCPTransport"),
    "StdioServerConfig": ("vertebra.agent.mcp.transports.stdio", "StdioServerConfig"),
    "parse_mcp_servers_config": ("vertebra.agent.mcp.transports.multi", "parse_mcp_servers_config"),
    "validate_mcp_server_url": ("vertebra.agent.mcp.client", "validate_mcp_server_url"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
