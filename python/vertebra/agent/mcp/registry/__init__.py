"""MCP tool, resource, and prompt registration, discovery, and schema caching."""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.mcp.registry.catalog import (
        ComponentKind,
        MCPAppAudience,
        RegistryChangeKind,
        infer_http_method_annotations,
    )
    from vertebra.agent.mcp.registry.core import ToolRegistry

__all__ = (
    "ComponentKind",
    "MCPAppAudience",
    "RegistryChangeKind",
    "ToolRegistry",
    "infer_http_method_annotations",
)

__lazy_modules__ = (
    "vertebra.agent.mcp.registry.catalog",
    "vertebra.agent.mcp.registry.core",
)

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "ComponentKind": ("vertebra.agent.mcp.registry.catalog", "ComponentKind"),
    "MCPAppAudience": ("vertebra.agent.mcp.registry.catalog", "MCPAppAudience"),
    "RegistryChangeKind": ("vertebra.agent.mcp.registry.catalog", "RegistryChangeKind"),
    "ToolRegistry": ("vertebra.agent.mcp.registry.core", "ToolRegistry"),
    "infer_http_method_annotations": ("vertebra.agent.mcp.registry.catalog", "infer_http_method_annotations"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
