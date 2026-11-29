"""Published MCP 2026-07-28 metadata and Streamable HTTP routing fields."""

import base64
import binascii
import email.header
import re
from collections.abc import Mapping
from email.errors import HeaderParseError
from typing import Any

from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION

PROTOCOL_VERSION_META = "io.modelcontextprotocol/protocolVersion"
CLIENT_INFO_META = "io.modelcontextprotocol/clientInfo"
CLIENT_CAPABILITIES_META = "io.modelcontextprotocol/clientCapabilities"
SERVER_INFO_META = "io.modelcontextprotocol/serverInfo"
LOG_LEVEL_META = "io.modelcontextprotocol/logLevel"
MCP_NAME_FIELDS = {"tools/call": "name", "resources/read": "uri", "prompts/get": "name"}
SESSION_NAME_FIELDS = {
    **MCP_NAME_FIELDS,
    "skills/get": "name",
    "resources/subscribe": "uri",
    "resources/unsubscribe": "uri",
    "tasks/get": "taskId",
    "tasks/update": "taskId",
    "tasks/cancel": "taskId",
}
MCP_HTTP_ACCEPT = "application/json, text/event-stream"

_BASE64_PREFIX = "=?base64?"
_BASE64_SUFFIX = "?="
_HEADER_TOKEN = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")
_PLAIN_HEADER_VALUE = re.compile(r"[\t -~]*")
_MAX_SAFE_INTEGER = (1 << 53) - 1
_HEADER_TYPES = {"string": str, "integer": int, "boolean": bool}

type MCPParameterHeaders = tuple[tuple[str, tuple[str, ...], type[str] | type[int] | type[bool]], ...]


def stateless_request_meta(
    *,
    client_info: Mapping[str, Any] | None = None,
    capabilities: Mapping[str, Any] | None = None,
    protocol_version: str = MCP_PROTOCOL_VERSION,
) -> dict[str, Any]:
    """Build request-local protocol metadata with the required fields."""
    result: dict[str, Any] = {
        PROTOCOL_VERSION_META: protocol_version,
        CLIENT_CAPABILITIES_META: dict(capabilities or {}),
    }
    if client_info is not None:
        result[CLIENT_INFO_META] = dict(client_info)
    return result


def _is_plain_header_value(value: str) -> bool:
    return value == value.strip(" \t") and _PLAIN_HEADER_VALUE.fullmatch(value) is not None


def encode_mcp_header_value(value: str) -> str:
    """Encode text as visible ASCII or the published UTF-8 Base64 sentinel."""
    if _is_plain_header_value(value) and not value.startswith(_BASE64_PREFIX):
        return value
    encoded = base64.b64encode(value.encode("utf-8")).decode("ascii")
    return f"{_BASE64_PREFIX}{encoded}{_BASE64_SUFFIX}"


def decode_mcp_header_value(value: str) -> str:
    """Decode a valid routing field value, rejecting malformed transport metadata."""
    if value.startswith(_BASE64_PREFIX):
        if not value.endswith(_BASE64_SUFFIX):
            raise ValueError("Incomplete MCP Base64 sentinel")
        body = value[len(_BASE64_PREFIX) : -len(_BASE64_SUFFIX)]
        try:
            raw = base64.b64decode(body, validate=True)
            if base64.b64encode(raw).decode("ascii") != body:
                raise ValueError("Noncanonical MCP Base64 value")
            return raw.decode("utf-8")
        except (binascii.Error, UnicodeDecodeError) as exc:
            raise ValueError("Invalid MCP Base64 value") from exc
    if not _is_plain_header_value(value):
        raise ValueError("Invalid MCP header field value")
    return value


def decode_session_header_value(value: str) -> str:
    """Decode the header codecs accepted by the session transport."""
    if not value.startswith("=?") or not value.endswith("?="):
        return value
    inner = value[2:-2].split("?")
    if len(inner) == 2 and inner[0].lower() in ("base64", "b"):
        try:
            return base64.b64decode(inner[1]).decode("utf-8")
        except (ValueError, UnicodeDecodeError):
            return value
    try:
        return "".join(
            piece.decode(charset or "utf-8", errors="replace") if isinstance(piece, bytes) else piece
            for piece, charset in email.header.decode_header(value)
        )
    except (ValueError, LookupError, HeaderParseError):
        return value


def compile_mcp_parameter_headers(schema: Mapping[str, Any]) -> MCPParameterHeaders:
    """Resolve validated tool header annotations to case-sensitive instance paths."""
    fields: list[tuple[str, tuple[str, ...], type[str] | type[int] | type[bool]]] = []
    seen: set[str] = set()
    schema_children = (
        "items",
        "prefixItems",
        "contains",
        "additionalProperties",
        "unevaluatedProperties",
        "unevaluatedItems",
        "propertyNames",
        "patternProperties",
        "$defs",
        "definitions",
        "dependentSchemas",
        "allOf",
        "anyOf",
        "oneOf",
        "not",
        "if",
        "then",
        "else",
    )

    def visit(node: Mapping[str, Any], path: tuple[str, ...], reachable: bool) -> None:
        if "x-mcp-header" in node:
            name = node["x-mcp-header"]
            value_type = node.get("type")
            if (
                not reachable
                or not path
                or "$ref" in node
                or not isinstance(name, str)
                or _HEADER_TOKEN.fullmatch(name) is None
                or name.lower() in seen
                or not isinstance(value_type, str)
                or value_type not in _HEADER_TYPES
            ):
                raise ValueError("Invalid x-mcp-header annotation")
            seen.add(name.lower())
            fields.append((f"Mcp-Param-{name}", path, _HEADER_TYPES[value_type]))
        properties = node.get("properties")
        if isinstance(properties, Mapping):
            for property_name, definition in properties.items():
                if isinstance(property_name, str) and isinstance(definition, Mapping):
                    visit(definition, (*path, property_name), reachable and "$ref" not in node)
        for child_name in schema_children:
            child = node.get(child_name)
            if isinstance(child, Mapping):
                if child_name in {"patternProperties", "$defs", "definitions", "dependentSchemas"}:
                    for definition in child.values():
                        if isinstance(definition, Mapping):
                            visit(definition, path, False)
                else:
                    visit(child, path, False)
            elif isinstance(child, list):
                for definition in child:
                    if isinstance(definition, Mapping):
                        visit(definition, path, False)

    visit(schema, (), True)
    return tuple(fields)


def mcp_parameter_headers(
    declarations: MCPParameterHeaders,
    arguments: Mapping[str, Any],
) -> dict[str, str]:
    """Encode present, non-null tool values at their exact declared paths."""
    headers: dict[str, str] = {}
    for name, path, expected_type in declarations:
        value: Any = arguments
        for part in path:
            value = value.get(part) if isinstance(value, Mapping) else None
        if value is None:
            continue
        if type(value) is not expected_type or (isinstance(value, int) and abs(value) > _MAX_SAFE_INTEGER):
            raise ValueError(f"Invalid body parameter for {name}")
        field = ("true" if value else "false") if expected_type is bool else str(value)
        headers[name] = encode_mcp_header_value(field)
    return headers
