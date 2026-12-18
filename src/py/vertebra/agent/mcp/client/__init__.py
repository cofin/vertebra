"""Model Context Protocol clients, multi-transport facade, typed results, and routing header helpers."""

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
from vertebra.agent.mcp.client.models import _build_handlers_and_capabilities as _build_handlers_and_capabilities
from vertebra.agent.mcp.client.models import _build_listen_notifications as _build_listen_notifications
from vertebra.agent.mcp.client.models import _dispatch_client_notification as _dispatch_client_notification
from vertebra.agent.mcp.client.models import _events as _events
from vertebra.agent.mcp.client.models import _InputHandler as _InputHandler
from vertebra.agent.mcp.client.models import _invoke_server_request_handler as _invoke_server_request_handler
from vertebra.agent.mcp.client.models import _Observer as _Observer
from vertebra.agent.mcp.client.models import _response_envelope as _response_envelope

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
