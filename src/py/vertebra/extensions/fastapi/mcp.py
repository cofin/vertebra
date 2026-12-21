"""Route-annotation/controller-driven MCP and browser WebMCP integration for FastAPI."""

from typing import Any

from vertebra.agent.mcp.controllers import (
    PromptController,
    SkillController,
    mcp_prompt,
    mcp_resource,
    mcp_tool,
)
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.routes import AsgiMCPApp, MCPBindingsConfig
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.skills import MCPSkillsConfig, SkillCatalog
from vertebra.agent.mcp.webmcp import (
    WebMCPConfig,
    WebMCPManifest,
    WebMCPToolDescriptor,
    build_webmcp_manifest,
    render_webmcp_manifest_json,
)
from vertebra.extensions.web.asgi_mcp import mount_asgi_mcp_routes

__all__ = (
    "AsgiMCPApp",
    "MCPConfig",
    "MCPCore",
    "PromptController",
    "SkillController",
    "ToolRegistry",
    "WebMCPConfig",
    "WebMCPManifest",
    "WebMCPToolDescriptor",
    "build_webmcp_manifest",
    "mcp_prompt",
    "mcp_resource",
    "mcp_tool",
    "mount_mcp_routes",
    "render_webmcp_manifest_json",
)


def mount_mcp_routes(
    app: Any,
    *,
    registry: ToolRegistry | None = None,
    config: MCPConfig | None = None,
    webmcp_config: WebMCPConfig | None = None,
    skills: MCPSkillsConfig | SkillCatalog | None = None,
    bindings: MCPBindingsConfig | None = None,
) -> ToolRegistry:
    """Discover ``@mcp_tool``/``@mcp_resource``/``@mcp_prompt`` on ``app`` routes and mount shared ``AsgiMCPApp``."""
    return mount_asgi_mcp_routes(
        app,
        registry=registry,
        config=config,
        webmcp_config=webmcp_config,
        skills=skills,
        bindings=bindings,
        required_module="fastapi",
        required_package="fastapi",
    )
