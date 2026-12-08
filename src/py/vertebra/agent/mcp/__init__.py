"""Model Context Protocol (MCP) 2026-07-28 implementations for Vertebra.

This package provides native registries, handlers, Streamable HTTP/stdio transports,
progressive skills catalog, durable tasks, and controllers.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from vertebra.agent._lazy import agent_lazy_exports
from vertebra.agent.mcp.client import (
    MCPStreamableHttpClient,
    decode_mcp_header_value,
    encode_mcp_header_value,
    mcp_request_headers,
)
from vertebra.agent.mcp.controllers import (
    PromptController,
    SkillController,
    mcp_prompt,
    mcp_resource,
    mcp_tool,
    prompt,
    resource,
)
from vertebra.agent.mcp.extensions import ExtensionBinding, ExtensionMethod, ExtensionToolHook, MCPExtensionRegistry
from vertebra.agent.mcp.models import (
    HEADER_MISMATCH,
    MCP_LOG_LEVELS,
    MCP_PROTOCOL_VERSION,
    MCP_SESSION_PROTOCOL_VERSION,
    SESSION_CAPACITY_EXHAUSTED,
    SESSION_ONLY_METHODS,
    SESSION_PROTOCOL_VERSIONS,
    SKILLS_EXTENSION,
    SUPPORTED_PROTOCOL_VERSIONS,
    UI_EXTENSION,
    UI_MIME_TYPE,
    UNSUPPORTED_PROTOCOL_VERSION,
    BlobContent,
    ContentBlock,
    EmbeddedResourceContent,
    MCPConfig,
    MCPHttpRequest,
    MCPHttpResponse,
    MCPIcon,
    MCPLogLevel,
    NegotiatedProtocol,
    PromptArgument,
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    ResourceLinkContent,
    ResourceTemplateEntry,
    TextContent,
    ToolCallOutput,
)
from vertebra.agent.mcp.registry import MCPAppAudience, RegistryChangeKind, ToolRegistry
from vertebra.agent.mcp.routes import (
    AsgiMCPApp,
    MCPHttpHandler,
    WsgiMCPApp,
    build_well_known_mcp_document,
    render_well_known_mcp_json,
)
from vertebra.agent.mcp.service import (
    CONFIRMATION_CONTEXT_KEY,
    CONFIRMATION_REQUIRED,
    CONFIRMATION_TOKEN_META_KEY,
    PERMISSION_DENIED,
    RATE_LIMITED,
    MCPCore,
)
from vertebra.agent.mcp.sessions import (
    MCPSession,
    MCPSessionStore,
    SessionLimitExceededError,
)
from vertebra.agent.mcp.skills import (
    SKILL_FILE_NAME,
    SKILL_URI_PREFIX,
    FilesystemSkillSource,
    MCPSkillsConfig,
    Skill,
    SkillAccessError,
    SkillCatalog,
    SkillFile,
    SkillIntegrityError,
    SkillSource,
    parse_skill_frontmatter,
)
from vertebra.agent.mcp.stdio import run_stdio_server
from vertebra.agent.mcp.stdio_bridge import run_stdio_http_bridge
from vertebra.agent.mcp.tasks import (
    MCPTaskConfig,
    MCPTaskStatus,
    MCPTaskStore,
    TaskLookupError,
    TaskRecord,
    TaskStateError,
)
from vertebra.agent.mcp.webmcp import (
    WebMCPConfig,
    WebMCPManifest,
    WebMCPToolDescriptor,
    build_webmcp_manifest,
    render_webmcp_manifest_json,
)

if TYPE_CHECKING:
    from vertebra.agent.mcp.mrtr import MCPInputRequest, MCPInputRequired, MCPStepContinuation, MRTRManager

__all__ = [
    "CONFIRMATION_CONTEXT_KEY",
    "CONFIRMATION_REQUIRED",
    "CONFIRMATION_TOKEN_META_KEY",
    "HEADER_MISMATCH",
    "MCP_LOG_LEVELS",
    "MCP_PROTOCOL_VERSION",
    "MCP_SESSION_PROTOCOL_VERSION",
    "PERMISSION_DENIED",
    "RATE_LIMITED",
    "SESSION_CAPACITY_EXHAUSTED",
    "SESSION_ONLY_METHODS",
    "SESSION_PROTOCOL_VERSIONS",
    "SKILLS_EXTENSION",
    "SKILL_FILE_NAME",
    "SKILL_URI_PREFIX",
    "SUPPORTED_PROTOCOL_VERSIONS",
    "UI_EXTENSION",
    "UI_MIME_TYPE",
    "UNSUPPORTED_PROTOCOL_VERSION",
    "AsgiMCPApp",
    "BlobContent",
    "ContentBlock",
    "EmbeddedResourceContent",
    "ExtensionBinding",
    "ExtensionMethod",
    "ExtensionToolHook",
    "FilesystemSkillSource",
    "MCPAppAudience",
    "MCPConfig",
    "MCPCore",
    "MCPExtensionRegistry",
    "MCPHttpHandler",
    "MCPHttpRequest",
    "MCPHttpResponse",
    "MCPIcon",
    "MCPInputRequest",
    "MCPInputRequired",
    "MCPLogLevel",
    "MCPSession",
    "MCPSessionStore",
    "MCPSkillsConfig",
    "MCPStepContinuation",
    "MCPStreamableHttpClient",
    "MCPTaskConfig",
    "MCPTaskStatus",
    "MCPTaskStore",
    "MRTRManager",
    "NegotiatedProtocol",
    "PromptArgument",
    "PromptController",
    "PromptEntry",
    "PromptMessage",
    "RegistryChangeKind",
    "ResourceEntry",
    "ResourceLinkContent",
    "ResourceTemplateEntry",
    "SessionLimitExceededError",
    "Skill",
    "SkillAccessError",
    "SkillCatalog",
    "SkillController",
    "SkillFile",
    "SkillIntegrityError",
    "SkillSource",
    "TaskLookupError",
    "TaskRecord",
    "TaskStateError",
    "TextContent",
    "ToolCallOutput",
    "ToolRegistry",
    "WebMCPConfig",
    "WebMCPManifest",
    "WebMCPToolDescriptor",
    "WsgiMCPApp",
    "build_webmcp_manifest",
    "build_well_known_mcp_document",
    "decode_mcp_header_value",
    "encode_mcp_header_value",
    "mcp_prompt",
    "mcp_request_headers",
    "mcp_resource",
    "mcp_tool",
    "parse_skill_frontmatter",
    "prompt",
    "render_webmcp_manifest_json",
    "render_well_known_mcp_json",
    "resource",
    "run_stdio_http_bridge",
    "run_stdio_server",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "MCPInputRequest": ("vertebra.agent.mcp.mrtr", "MCPInputRequest"),
    "MCPInputRequired": ("vertebra.agent.mcp.mrtr", "MCPInputRequired"),
    "MCPStepContinuation": ("vertebra.agent.mcp.mrtr", "MCPStepContinuation"),
    "MRTRManager": ("vertebra.agent.mcp.mrtr", "MRTRManager"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
