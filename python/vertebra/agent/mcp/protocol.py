"""Published MCP 2026-07-28 metadata and Streamable HTTP routing fields."""

import base64
import binascii
import email.header
import re
from collections.abc import Mapping
from email.errors import HeaderParseError
from typing import Any
from urllib.parse import unquote

from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION

__all__ = (
    "CLIENT_CAPABILITIES_META",
    "CLIENT_INFO_META",
    "LOG_LEVEL_META",
    "MCP_HTTP_ACCEPT",
    "MCP_NAME_FIELDS",
    "PROTOCOL_VERSION_META",
    "SERVER_INFO_META",
    "SESSION_NAME_FIELDS",
    "MCPParameterHeaders",
    "compile_mcp_parameter_headers",
    "decode_mcp_header_value",
    "decode_session_header_value",
    "encode_mcp_header_value",
    "mcp_parameter_headers",
    "stateless_request_meta",
)

PROTOCOL_VERSION_META = "io.modelcontextprotocol/protocolVersion"
CLIENT_INFO_META = "io.modelcontextprotocol/clientInfo"
CLIENT_CAPABILITIES_META = "io.modelcontextprotocol/clientCapabilities"
SERVER_INFO_META = "io.modelcontextprotocol/serverInfo"
LOG_LEVEL_META = "io.modelcontextprotocol/logLevel"
MCP_NAME_FIELDS = {"tools/call": "name", "resources/read": "uri", "prompts/get": "name"}
SESSION_NAME_FIELDS = {
    **MCP_NAME_FIELDS,
    "skills/get": "name",
    "skills/read_file": "name",
    "resources/subscribe": "uri",
    "resources/unsubscribe": "uri",
    "tasks/get": "taskId",
    "tasks/result": "taskId",
    "tasks/update": "taskId",
    "tasks/cancel": "taskId",
}
MCP_HTTP_ACCEPT = "application/json, text/event-stream"

type MCPParameterHeaders = tuple[tuple[str, tuple[str, ...], type[str | int | bool]], ...]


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


def encode_mcp_header_value(value: str) -> str:
    """Encode text as visible ASCII or the published UTF-8 Base64 sentinel."""
    if _is_plain_header_value(value) and not value.startswith(_BASE64_PREFIX):
        return value
    encoded = base64.b64encode(value.encode("utf-8")).decode("ascii")
    return f"{_BASE64_PREFIX}{encoded}{_BASE64_SUFFIX}"


def decode_mcp_header_value(value: str) -> str:
    """Decode a valid routing field value, rejecting malformed or overlapping transport sentinels."""
    if value.startswith(_BASE64_PREFIX):
        if len(value) < _MIN_BASE64_SENTINEL_LEN or not value.endswith(_BASE64_SUFFIX):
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
    if len(value) < 4 or not value.startswith("=?") or not value.endswith("?="):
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


def is_valid_mcp_header_name(name: Any) -> bool:
    """Return True when ``name`` is a non-empty RFC 9110 header token."""
    return isinstance(name, str) and _HEADER_TOKEN.fullmatch(name) is not None


def compile_mcp_parameter_headers(schema: Mapping[str, Any]) -> MCPParameterHeaders:
    """Resolve validated tool header annotations to case-sensitive instance paths.

    Resolves local ``$ref`` pointers using RFC 6901 unescaping, supports JSON Schema 2020-12
    list-valued ``type`` declarations (such as ``["string", "null"]``), memoizes header-free
    definition subtrees, and enforces depth (``64``) and node-visit (``10_000``) bounds.
    """
    fields: list[tuple[str, tuple[str, ...], type[str | int | bool]]] = []
    seen: set[str] = set()
    header_free: set[int] = set()
    reached_defs: set[int] = set()
    active_refs: set[str] = set()
    visits = 0

    def visit(node: Mapping[str, Any], path: tuple[str, ...], reachable: bool, depth: int) -> tuple[bool, bool]:
        nonlocal visits
        if depth > _MAX_SCHEMA_DEPTH:
            raise ValueError("Schema exceeds maximum MCP parameter header depth")
        visits += 1
        if visits > _MAX_SCHEMA_VISITS:
            raise ValueError("Schema exceeds maximum MCP parameter header visit limit")

        node_id = id(node)
        if node_id in header_free:
            return False, False

        found_header = False
        saw_cycle = False

        if "x-mcp-header" in node:
            name = node["x-mcp-header"]
            resolved_type = _resolve_header_value_type(node.get("type"))
            if (
                not reachable
                or not path
                or "$ref" in node
                or not is_valid_mcp_header_name(name)
                or name.lower() in seen
                or resolved_type is None
            ):
                raise ValueError("Invalid x-mcp-header annotation")
            seen.add(name.lower())
            fields.append((f"Mcp-Param-{name}", path, resolved_type))
            found_header = True

        ref = node.get("$ref")
        has_ref = "$ref" in node
        if isinstance(ref, str):
            if ref in active_refs:
                saw_cycle = True
            else:
                target = _resolve_local_ref(schema, ref)
                if target is not None:
                    target_id = id(target)
                    if target_id not in header_free:
                        if reachable:
                            reached_defs.add(target_id)
                        active_refs.add(ref)
                        try:
                            ref_has_header, ref_cycle = visit(target, path, reachable, depth + 1)
                        finally:
                            active_refs.remove(ref)
                        found_header = found_header or ref_has_header
                        saw_cycle = saw_cycle or ref_cycle
                        if not ref_has_header and not ref_cycle:
                            header_free.add(target_id)

        properties = node.get("properties")
        if isinstance(properties, Mapping):
            prop_reachable = reachable and not has_ref
            for property_name, definition in properties.items():
                if isinstance(property_name, str) and isinstance(definition, Mapping):
                    child_header, child_cycle = visit(definition, (*path, property_name), prop_reachable, depth + 1)
                    found_header = found_header or child_header
                    saw_cycle = saw_cycle or child_cycle

        for child_name in _UNREACHABLE_CHILDREN:
            child = node.get(child_name)
            if isinstance(child, Mapping):
                if child_name in {"patternProperties", "dependentSchemas"}:
                    for definition in child.values():
                        if isinstance(definition, Mapping):
                            child_header, child_cycle = visit(definition, path, False, depth + 1)
                            found_header = found_header or child_header
                            saw_cycle = saw_cycle or child_cycle
                else:
                    child_header, child_cycle = visit(child, path, False, depth + 1)
                    found_header = found_header or child_header
                    saw_cycle = saw_cycle or child_cycle
            elif isinstance(child, list):
                for definition in child:
                    if isinstance(definition, Mapping):
                        child_header, child_cycle = visit(definition, path, False, depth + 1)
                        found_header = found_header or child_header
                        saw_cycle = saw_cycle or child_cycle

        for defs_key in ("$defs", "definitions"):
            defs_map = node.get(defs_key)
            if isinstance(defs_map, Mapping):
                for definition in defs_map.values():
                    if isinstance(definition, Mapping):
                        def_id = id(definition)
                        if def_id in header_free or def_id in reached_defs:
                            continue
                        child_header, child_cycle = visit(definition, path, False, depth + 1)
                        found_header = found_header or child_header
                        saw_cycle = saw_cycle or child_cycle
                        if not child_header and not child_cycle:
                            header_free.add(def_id)

        if not found_header and not saw_cycle:
            header_free.add(node_id)
        return found_header, saw_cycle

    visit(schema, (), True, 0)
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


_BASE64_PREFIX = "=?base64?"
_BASE64_SUFFIX = "?="
_MIN_BASE64_SENTINEL_LEN = len(_BASE64_PREFIX) + len(_BASE64_SUFFIX)
_HEADER_TOKEN = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")
_PLAIN_HEADER_VALUE = re.compile(r"[\t -~]*")
_MAX_SAFE_INTEGER = (1 << 53) - 1
_MAX_SCHEMA_DEPTH = 64
_MAX_SCHEMA_VISITS = 10_000
_HEADER_TYPES: dict[str, type[str] | type[int] | type[bool]] = {
    "string": str,
    "integer": int,
    "boolean": bool,
}
_UNREACHABLE_CHILDREN = (
    "items",
    "prefixItems",
    "contains",
    "additionalProperties",
    "unevaluatedProperties",
    "unevaluatedItems",
    "propertyNames",
    "patternProperties",
    "dependentSchemas",
    "allOf",
    "anyOf",
    "oneOf",
    "not",
    "if",
    "then",
    "else",
)


def _is_plain_header_value(value: str) -> bool:
    return value == value.strip(" \t") and _PLAIN_HEADER_VALUE.fullmatch(value) is not None


def _resolve_header_value_type(raw_type: Any) -> type[str] | type[int] | type[bool] | None:
    """Extract the scalar header type from a JSON Schema 2020-12 string or list-valued ``type``."""
    if isinstance(raw_type, str):
        return _HEADER_TYPES.get(raw_type)
    if isinstance(raw_type, list) and raw_type and all(isinstance(item, str) for item in raw_type):
        non_null = [item for item in raw_type if item != "null"]
        if len(non_null) == 1:
            return _HEADER_TYPES.get(non_null[0])
    return None


def _resolve_local_ref(root: Mapping[str, Any], ref: str) -> Mapping[str, Any] | None:
    """Resolve an RFC 6901 local JSON Pointer fragment (with percent-decoding and ``~1``/``~0`` unescaping)."""
    if ref == "#":
        return root
    if not ref.startswith("#/"):
        return None
    current: Any = root
    for raw_token in ref[2:].split("/"):
        token = unquote(raw_token).replace("~1", "/").replace("~0", "~")
        if isinstance(current, Mapping):
            if token not in current:
                return None
            current = current[token]
        elif isinstance(current, list):
            if not token.isascii() or not token.isdigit():
                return None
            idx = int(token)
            if idx >= len(current):
                return None
            current = current[idx]
        else:
            return None
    return current if isinstance(current, Mapping) else None
