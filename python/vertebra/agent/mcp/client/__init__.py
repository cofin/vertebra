"""Model Context Protocol clients, multi-transport facade, typed results, and routing header helpers."""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.mcp.client.facade import MCPClient
    from vertebra.agent.mcp.client.http import MCPStreamableHttpClient
    from vertebra.agent.mcp.client.models import (
        MAX_OUTPUT_SCHEMA_CHARS,
        CallToolResult,
        MCPClientError,
        MCPInputPending,
        MCPTask,
        MCPTransport,
        decode_mcp_header_value,
        encode_mcp_header_value,
        mcp_request_headers,
        sanitize_output_schema,
        sanitize_tools_list_result,
        validate_mcp_server_url,
    )
    from vertebra.agent.mcp.client.models import MCP_NAME_FIELDS as MCP_NAME_FIELDS
    from vertebra.agent.mcp.client.models import MCPMode as MCPMode
    from vertebra.agent.mcp.client.models import RootsSpec as RootsSpec

__all__ = (
    "MAX_OUTPUT_SCHEMA_CHARS",
    "CallToolResult",
    "MCPClient",
    "MCPClientError",
    "MCPInputPending",
    "MCPStreamableHttpClient",
    "MCPTask",
    "MCPTransport",
    "decode_mcp_header_value",
    "encode_mcp_header_value",
    "mcp_request_headers",
    "sanitize_output_schema",
    "sanitize_tools_list_result",
    "validate_mcp_server_url",
)

__lazy_modules__ = (
    "vertebra.agent.mcp.client.facade",
    "vertebra.agent.mcp.client.http",
    "vertebra.agent.mcp.client.models",
)

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "MAX_OUTPUT_SCHEMA_CHARS": ("vertebra.agent.mcp.client.models", "MAX_OUTPUT_SCHEMA_CHARS"),
    "MCP_NAME_FIELDS": ("vertebra.agent.mcp.client.models", "MCP_NAME_FIELDS"),
    "CallToolResult": ("vertebra.agent.mcp.client.models", "CallToolResult"),
    "MCPClient": ("vertebra.agent.mcp.client.facade", "MCPClient"),
    "MCPClientError": ("vertebra.agent.mcp.client.models", "MCPClientError"),
    "MCPInputPending": ("vertebra.agent.mcp.client.models", "MCPInputPending"),
    "MCPMode": ("vertebra.agent.mcp.client.models", "MCPMode"),
    "MCPStreamableHttpClient": ("vertebra.agent.mcp.client.http", "MCPStreamableHttpClient"),
    "MCPTask": ("vertebra.agent.mcp.client.models", "MCPTask"),
    "MCPTransport": ("vertebra.agent.mcp.client.models", "MCPTransport"),
    "RootsSpec": ("vertebra.agent.mcp.client.models", "RootsSpec"),
    "decode_mcp_header_value": ("vertebra.agent.mcp.client.models", "decode_mcp_header_value"),
    "encode_mcp_header_value": ("vertebra.agent.mcp.client.models", "encode_mcp_header_value"),
    "mcp_request_headers": ("vertebra.agent.mcp.client.models", "mcp_request_headers"),
    "sanitize_output_schema": ("vertebra.agent.mcp.client.models", "sanitize_output_schema"),
    "sanitize_tools_list_result": ("vertebra.agent.mcp.client.models", "sanitize_tools_list_result"),
    "validate_mcp_server_url": ("vertebra.agent.mcp.client.models", "validate_mcp_server_url"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
