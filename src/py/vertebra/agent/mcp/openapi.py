"""OpenAPI 3.x to MCP tool importer with cycle-safe ``$ref`` resolution and fail-closed SSRF protection.

Converts OpenAPI 3.x JSON specifications into callable MCP ``Tool`` descriptors using only
``msgspec`` and ``AsyncHttpClient`` with zero additional runtime dependencies. Every outbound
HTTP request is validated against URL scheme, authority integrity, explicit ``allowed_hosts``,
and private-network / DNS SSRF rules before dispatch.
"""

from __future__ import annotations

import inspect
import ipaddress
import re
import socket
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from typing import Any, Literal
from urllib.parse import quote, unquote, urlencode, urlsplit

import anyio.to_thread
import msgspec

from vertebra.agent.core._validation import (
    match_allowed_host,
    require_positive_finite,
    validate_allowed_host_patterns,
)
from vertebra.agent.core.guards import PermissionDeniedError
from vertebra.agent.core.schema import Tool, ToolAnnotations, ToolArgumentError
from vertebra.agent.mcp.models import TextContent, ToolCallOutput
from vertebra.agent.mcp.transforms import coerce_tags, matches_tag_filter
from vertebra.typing import FrozenBaseStruct
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.validation import contains_control_or_whitespace

__all__ = (
    "OpenAPIOperation",
    "OpenAPIParameter",
    "OpenAPISecurityError",
    "OpenAPIToolBundle",
    "build_openapi_tools",
    "infer_openapi_annotations",
    "resolve_openapi_refs",
    "validate_outbound_url",
)

type _HTTPMethod = Literal["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"]
type _ParamLocation = Literal["path", "query", "header"]
type _DnsResolver = Callable[[str, int], Sequence[str] | Awaitable[Sequence[str]]]
type _OpenAPITransport = Callable[[str, str, Mapping[str, str], bytes | None], Any]

_SUPPORTED_METHODS: tuple[_HTTPMethod, ...] = ("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE")
_SUPPORTED_LOCATIONS: frozenset[str] = frozenset({"path", "query", "header"})
_MAX_REF_DEPTH: int = 32
_IDENTIFIER_SANITIZE_RE = re.compile(r"[^a-zA-Z0-9_.-]+")
_PATH_PARAM_RE = re.compile(r"\{([^}]+)\}")
_BLOCKED_HOSTNAMES: frozenset[str] = frozenset(
    {
        "localhost",
        "localhost.localdomain",
        "metadata.google.internal",
        "metadata.goog",
    }
)
_CGNAT_NETWORK = ipaddress.IPv4Network("100.64.0.0/10")


class OpenAPISecurityError(PermissionDeniedError, ValueError):
    """Raised when an OpenAPI outbound request violates URL, host allowlist, or SSRF policy."""


class OpenAPIParameter(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Normalized OpenAPI path, query, or header parameter descriptor."""

    name: str
    """Parameter name as declared in the OpenAPI operation."""
    location: _ParamLocation
    """HTTP transport location (`"path"`, `"query"`, or `"header"`)."""
    required: bool = False
    """Whether callers must supply this parameter."""
    description: str = ""
    """Human-readable description of the parameter."""


class OpenAPIOperation(FrozenBaseStruct, frozen=True, kw_only=True):
    """Compiled metadata for a single OpenAPI 3.x operation converted into an MCP tool."""

    tool_name: str
    """Derived MCP tool identifier."""
    operation_id: str | None = None
    """Original OpenAPI ``operationId`` when declared."""
    method: _HTTPMethod
    """Uppercase HTTP verb."""
    path: str
    """OpenAPI path template (for example ``"/users/{id}"``)."""
    summary: str = ""
    """Short operation summary used as tool title."""
    description: str = ""
    """Detailed description exposed to MCP clients."""
    parameters: tuple[OpenAPIParameter, ...] = ()
    """Normalized path, query, and header parameters."""
    body_param_name: str | None = None
    """Tool argument name carrying the JSON request body, or ``None`` when no JSON body exists."""
    body_required: bool = False
    """Whether the JSON request body is required."""
    body_content_type: str = "application/json"
    """Selected JSON media type sent as ``Content-Type`` when a body is supplied."""
    tags: frozenset[str] = frozenset()
    """Normalized OpenAPI operation tags."""
    annotations: ToolAnnotations = msgspec.field(default_factory=ToolAnnotations)
    """Inferred MCP behavioral hints derived from the HTTP method."""
    input_schema: dict[str, Any] = msgspec.field(default_factory=dict)
    """JSON Schema 2020-12 input schema built from parameters and requestBody."""


class OpenAPIToolBundle(FrozenBaseStruct, frozen=True, kw_only=True):
    """Compiled OpenAPI toolset, metadata, and lifecycle teardown callback."""

    name: str
    """Derived MCP server name."""
    version: str
    """Derived MCP server version."""
    instructions: str
    """Derived MCP server instructions."""
    base_url: str
    """Validated base URL used for outbound requests."""
    tools: tuple[tuple[Tool, frozenset[str]], ...]
    """Ordered ``(Tool, tags)`` pairs ready to register on ``ToolRegistry``."""
    operations: tuple[OpenAPIOperation, ...]
    """Compiled ``OpenAPIOperation`` descriptors corresponding to ``tools``."""
    close: Callable[[], None]
    """Idempotent callback closing any owned ``AsyncHttpClient`` (never closes injected clients)."""


def infer_openapi_annotations(method: str) -> ToolAnnotations:
    """Infer default MCP ``ToolAnnotations`` hints from an OpenAPI HTTP method."""
    verb = method.strip().upper()
    if verb in ("GET", "HEAD"):
        return ToolAnnotations(read_only=True, destructive=False, idempotent=True)
    if verb == "PUT":
        return ToolAnnotations(read_only=False, idempotent=True)
    if verb == "DELETE":
        return ToolAnnotations(read_only=False, destructive=True, idempotent=True)
    if verb in ("POST", "PATCH"):
        return ToolAnnotations(read_only=False)
    return ToolAnnotations()


def resolve_openapi_refs(
    node: Any,
    root: Mapping[str, Any],
    *,
    _seen: frozenset[str] = frozenset(),
    _depth: int = 0,
) -> Any:
    """Recursively resolve local JSON Pointer ``$ref`` entries in an OpenAPI 3.x document.

    Stops cleanly on recursive schema cycles and rejects external non-fragment references.

    Raises:
        ValueError: When a ``$ref`` targets an external URI or an unresolvable JSON Pointer.
    """
    if _depth > _MAX_REF_DEPTH:
        return {"type": "object"}
    if isinstance(node, list):
        return [resolve_openapi_refs(item, root, _seen=_seen, _depth=_depth + 1) for item in node]
    if not isinstance(node, Mapping):
        return node

    raw_ref = node.get("$ref")
    if isinstance(raw_ref, str):
        if not raw_ref.startswith("#/"):
            msg = f"External OpenAPI $ref {raw_ref!r} is not permitted; only local '#/' pointers are supported"
            raise ValueError(msg)
        if raw_ref in _seen:
            cycle_schema: dict[str, Any] = {"type": "object"}
            if isinstance(node.get("description"), str):
                cycle_schema["description"] = node["description"]
            return cycle_schema
        target = _resolve_local_pointer(root, raw_ref)
        if not isinstance(target, Mapping):
            msg = f"Unresolvable OpenAPI $ref pointer: {raw_ref!r}"
            raise ValueError(msg)
        resolved_target = resolve_openapi_refs(
            target,
            root,
            _seen=_seen | {raw_ref},
            _depth=_depth + 1,
        )
        merged = dict(resolved_target) if isinstance(resolved_target, Mapping) else {}
        for key, value in node.items():
            if key != "$ref":
                merged[key] = resolve_openapi_refs(value, root, _seen=_seen | {raw_ref}, _depth=_depth + 1)
        return _normalize_nullable(merged)

    resolved_map: dict[str, Any] = {
        str(key): resolve_openapi_refs(value, root, _seen=_seen, _depth=_depth + 1) for key, value in node.items()
    }
    return _normalize_nullable(resolved_map)


async def validate_outbound_url(
    url: str,
    *,
    allowed_hosts: Sequence[str] = (),
    allow_private_addresses: bool = False,
    dns_resolver: _DnsResolver | None = None,
    expected_authority: tuple[str, str, int] | None = None,
) -> tuple[str, str, int]:
    """Validate an outbound HTTP URL against scheme, host allowlist, authority, and SSRF policy.

    Returns:
        A validated ``(scheme, host, port)`` tuple.

    Raises:
        OpenAPISecurityError: When the URL violates scheme, authority, allowlist, or private-IP policy.
    """
    scheme, host, port, authority = _parse_http_authority(url)
    if expected_authority is not None and (scheme, host, port) != expected_authority:
        msg = f"Outbound URL authority {authority!r} does not match configured base_url authority"
        raise OpenAPISecurityError(msg)

    if allowed_hosts:
        default_port = 443 if scheme == "https" else 80
        host_token = _format_host_for_authority(host)
        allowed = match_allowed_host(authority, allowed_hosts) or (
            port == default_port and match_allowed_host(host_token, allowed_hosts)
        )
        if not allowed:
            msg = f"Outbound host {authority!r} is not permitted by allowed_hosts"
            raise OpenAPISecurityError(msg)

    if allow_private_addresses:
        return scheme, host, port

    if host in _BLOCKED_HOSTNAMES or host.endswith((".localhost", ".local")):
        msg = f"Outbound host {host!r} is blocked by private-address SSRF policy"
        raise OpenAPISecurityError(msg)

    literal_addr = _parse_literal_ip(host)
    if literal_addr is not None:
        if _is_blocked_ip(literal_addr):
            msg = f"Outbound IP address {host!r} is blocked by private-address SSRF policy"
            raise OpenAPISecurityError(msg)
        return scheme, host, port

    resolved_ips = await _resolve_host_ips(host, port, dns_resolver=dns_resolver)
    if not resolved_ips:
        msg = f"Outbound host {host!r} resolved to no IP addresses"
        raise OpenAPISecurityError(msg)
    for raw_ip in resolved_ips:
        cleaned_ip = raw_ip.split("%", 1)[0]
        try:
            addr = ipaddress.ip_address(cleaned_ip)
        except ValueError as exc:
            msg = f"Outbound host {host!r} resolved to invalid IP address {raw_ip!r}"
            raise OpenAPISecurityError(msg) from exc
        if _is_blocked_ip(addr):
            msg = f"Outbound host {host!r} resolved to blocked private/internal IP {cleaned_ip!r}"
            raise OpenAPISecurityError(msg)

    return scheme, host, port


def build_openapi_tools(
    spec: Mapping[str, Any] | bytes | bytearray | str,
    *,
    base_url: str | None = None,
    name: str | None = None,
    version: str | None = None,
    instructions: str | None = None,
    allowed_hosts: Sequence[str] | None = None,
    allow_private_addresses: bool = False,
    headers: Mapping[str, str] | None = None,
    http_client: AsyncHttpRequester | None = None,
    transport: _OpenAPITransport | None = None,
    timeout_s: float = 30.0,
    include_operations: Collection[str] | None = None,
    exclude_operations: Collection[str] | None = None,
    include_tags: Collection[str] | None = None,
    exclude_tags: Collection[str] | None = None,
    dns_resolver: _DnsResolver | None = None,
) -> OpenAPIToolBundle:
    """Parse an OpenAPI 3.x document into validated, SSRF-guarded MCP ``Tool`` descriptors.

    Raises:
        ValueError: When ``spec`` is not a valid OpenAPI 3.x mapping, ``base_url`` is missing
            or invalid, or ``allowed_hosts`` contains invalid patterns.
        OpenAPISecurityError: When ``base_url`` uses a disallowed scheme or malformed authority.
    """
    parsed_spec = _coerce_spec_mapping(spec)
    validated_timeout = require_positive_finite(timeout_s, "timeout_s")

    raw_base_url = base_url if base_url is not None else _extract_default_server_url(parsed_spec)
    if not raw_base_url or not raw_base_url.strip():
        msg = "OpenAPI import requires a non-empty base_url or a spec servers[0].url entry"
        raise ValueError(msg)
    normalized_base = raw_base_url.strip().rstrip("/")
    expected_authority = _parse_http_authority(normalized_base)[:3]

    resolved_allowed_hosts = tuple(allowed_hosts or ())
    if resolved_allowed_hosts:
        validate_allowed_host_patterns(resolved_allowed_hosts, name="OpenAPI allowed_hosts")

    if (
        http_client is not None
        and getattr(http_client, "follow_redirects", False)
        and (not allow_private_addresses or bool(resolved_allowed_hosts))
    ):
        msg = "OpenAPI http_client must disable follow_redirects when SSRF or allowed_hosts enforcement is active"
        raise ValueError(msg)

    base_headers = _sanitize_static_headers(headers)
    inc_ops = _coerce_operation_set(include_operations, "include_operations")
    exc_ops = _coerce_operation_set(exclude_operations, "exclude_operations") or frozenset()
    inc_tags = coerce_tags(include_tags) if include_tags is not None else None
    exc_tags = coerce_tags(exclude_tags)

    info = parsed_spec.get("info")
    info_map: Mapping[str, Any] = info if isinstance(info, Mapping) else {}
    resolved_name = str(name or info_map.get("title") or "openapi-mcp").strip() or "openapi-mcp"
    resolved_version = str(version or info_map.get("version") or "0.1.0").strip() or "0.1.0"
    resolved_instructions = instructions if instructions is not None else str(info_map.get("description") or "")

    owned_client_holder: list[AsyncHttpClient | None] = [None]

    def _get_client() -> AsyncHttpRequester:
        if http_client is not None:
            return http_client
        owned = owned_client_holder[0]
        if owned is None:
            owned = AsyncHttpClient(
                connect_timeout_s=validated_timeout,
                read_timeout_s=validated_timeout,
                follow_redirects=False,
                address_policy="any" if allow_private_addresses else "public",
            )
            owned_client_holder[0] = owned
        return owned

    def _close_owned() -> None:
        owned = owned_client_holder[0]
        owned_client_holder[0] = None
        if owned is not None:
            owned.close()

    operations = _compile_operations(
        parsed_spec,
        include_operations=inc_ops,
        exclude_operations=exc_ops,
        include_tags=inc_tags,
        exclude_tags=exc_tags,
    )

    compiled_tools: list[tuple[Tool, frozenset[str]]] = []
    for operation in operations:
        tool_obj = _build_operation_tool(
            operation,
            base_url=normalized_base,
            expected_authority=expected_authority,
            allowed_hosts=resolved_allowed_hosts,
            allow_private_addresses=allow_private_addresses,
            base_headers=base_headers,
            get_client=_get_client,
            transport=transport,
            timeout_s=validated_timeout,
            dns_resolver=dns_resolver,
        )
        compiled_tools.append((tool_obj, operation.tags))

    return OpenAPIToolBundle(
        name=resolved_name,
        version=resolved_version,
        instructions=resolved_instructions,
        base_url=normalized_base,
        tools=tuple(compiled_tools),
        operations=tuple(operations),
        close=_close_owned,
    )


def _coerce_spec_mapping(spec: Mapping[str, Any] | bytes | bytearray | str) -> Mapping[str, Any]:
    if isinstance(spec, (bytes, bytearray, str)):
        raw_bytes = spec.encode("utf-8") if isinstance(spec, str) else bytes(spec)
        try:
            decoded = decode_json(raw_bytes)
        except (ValueError, msgspec.DecodeError) as exc:
            msg = f"Failed to decode OpenAPI JSON specification: {exc}"
            raise ValueError(msg) from exc
    else:
        decoded = spec

    if not isinstance(decoded, Mapping):
        msg = "OpenAPI specification must be a JSON object mapping"
        raise ValueError(msg)
    if "swagger" in decoded and "openapi" not in decoded:
        msg = f"Unsupported Swagger specification version {decoded.get('swagger')!r}; OpenAPI 3.x is required"
        raise ValueError(msg)
    raw_version = decoded.get("openapi")
    if raw_version is not None and (not isinstance(raw_version, str) or not raw_version.startswith("3.")):
        msg = f"Unsupported OpenAPI version {raw_version!r}; OpenAPI 3.x is required"
        raise ValueError(msg)
    if not isinstance(decoded.get("paths"), Mapping):
        msg = "OpenAPI specification requires a 'paths' object mapping"
        raise ValueError(msg)
    return decoded


def _extract_default_server_url(spec: Mapping[str, Any]) -> str | None:
    servers = spec.get("servers")
    if isinstance(servers, Sequence) and not isinstance(servers, (str, bytes)):
        for entry in servers:
            if isinstance(entry, Mapping):
                raw_url = entry.get("url")
                if isinstance(raw_url, str) and raw_url.strip():
                    return raw_url.strip()
    return None


def _coerce_operation_set(values: Collection[str] | None, label: str) -> frozenset[str] | None:
    if values is None:
        return None
    if isinstance(values, (str, bytes)):
        msg = f"{label} must be a collection of operation identifiers, not a bare str or bytes"
        raise TypeError(msg)
    return frozenset(cleaned for item in values if (cleaned := str(item).strip()))


def _sanitize_static_headers(headers: Mapping[str, str] | None) -> dict[str, str]:
    sanitized: dict[str, str] = {}
    if not headers:
        return sanitized
    for key, value in headers.items():
        name_str = str(key).strip()
        val_str = str(value)
        if not name_str or contains_control_or_whitespace(name_str) or _has_header_crlf(val_str):
            msg = f"Invalid outbound HTTP header {name_str!r}"
            raise ValueError(msg)
        sanitized[name_str] = val_str
    return sanitized


def _has_header_crlf(value: str) -> bool:
    return "\r" in value or "\n" in value or "\x00" in value


def _parse_http_authority(url: str) -> tuple[str, str, int, str]:
    if not url.strip() or contains_control_or_whitespace(url):
        msg = f"Invalid outbound HTTP URL: {url!r}"
        raise OpenAPISecurityError(msg)
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        msg = f"Disallowed outbound URL scheme {scheme!r}; only 'http' and 'https' are permitted"
        raise OpenAPISecurityError(msg)
    if parsed.username is not None or parsed.password is not None:
        msg = "Outbound URLs must not contain embedded userinfo credentials"
        raise OpenAPISecurityError(msg)
    if not parsed.hostname:
        msg = f"Outbound URL is missing a valid hostname: {url!r}"
        raise OpenAPISecurityError(msg)
    try:
        port = parsed.port if parsed.port is not None else (443 if scheme == "https" else 80)
    except ValueError as exc:
        msg = f"Invalid outbound URL port in {url!r}"
        raise OpenAPISecurityError(msg) from exc
    if port < 1 or port > 65535:
        msg = f"Invalid outbound URL port {port} in {url!r}"
        raise OpenAPISecurityError(msg)
    host = parsed.hostname.lower().rstrip(".")
    if not host:
        msg = f"Outbound URL has empty hostname: {url!r}"
        raise OpenAPISecurityError(msg)
    authority = parsed.netloc.lower()
    return scheme, host, port, authority


def _format_host_for_authority(host: str) -> str:
    return f"[{host}]" if ":" in host else host


def _parse_literal_ip(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    cleaned = host.split("%", 1)[0]
    try:
        return ipaddress.ip_address(cleaned)
    except ValueError:
        pass
    if cleaned.isdigit():
        val = int(cleaned)
        if 0 <= val <= 0xFFFFFFFF:
            return ipaddress.IPv4Address(val)
    if cleaned.startswith("0x") and len(cleaned) > 2:
        try:
            hex_val = int(cleaned, 16)
        except ValueError:
            return None
        if 0 <= hex_val <= 0xFFFFFFFF:
            return ipaddress.IPv4Address(hex_val)
    return None


def _is_blocked_ip(addr: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if isinstance(addr, ipaddress.IPv6Address):
        if addr.ipv4_mapped is not None:
            return _is_blocked_ip(addr.ipv4_mapped)
        if addr.sixtofour is not None and _is_blocked_ip(addr.sixtofour):
            return True
        if addr.teredo is not None:
            server_ip, client_ip = addr.teredo
            if _is_blocked_ip(server_ip) or _is_blocked_ip(client_ip):
                return True
    elif addr in _CGNAT_NETWORK:
        return True
    return (
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_reserved
        or addr.is_multicast
        or addr.is_unspecified
    )


async def _resolve_host_ips(
    host: str,
    port: int,
    *,
    dns_resolver: _DnsResolver | None,
) -> list[str]:
    if dns_resolver is not None:
        try:
            raw = dns_resolver(host, port)
            if inspect.isawaitable(raw):
                raw = await raw
        except OpenAPISecurityError:
            raise
        except Exception as exc:
            msg = f"DNS resolution failed for outbound host {host!r}: {exc}"
            raise OpenAPISecurityError(msg) from exc
        return [str(item) for item in raw]

    try:
        addr_infos = await anyio.to_thread.run_sync(socket.getaddrinfo, host, port)
    except OSError as exc:
        msg = f"Outbound host {host!r} could not be resolved"
        raise OpenAPISecurityError(msg) from exc
    return [str(sockaddr[0]) for _family, _socktype, _proto, _canonname, sockaddr in addr_infos]


def _resolve_local_pointer(root: Mapping[str, Any], pointer: str) -> Any:
    current: Any = root
    for raw_token in pointer[2:].split("/"):
        token = unquote(raw_token).replace("~1", "/").replace("~0", "~")
        if isinstance(current, Mapping):
            if token not in current:
                return None
            current = current[token]
        elif isinstance(current, Sequence) and not isinstance(current, (str, bytes)):
            if not token.isdigit():
                return None
            index = int(token)
            if index >= len(current):
                return None
            current = current[index]
        else:
            return None
    return current


def _normalize_nullable(schema: dict[str, Any]) -> dict[str, Any]:
    if not schema.get("nullable"):
        return schema
    cleaned = dict(schema)
    cleaned.pop("nullable", None)
    raw_type = cleaned.get("type")
    if isinstance(raw_type, str):
        cleaned["type"] = [raw_type, "null"]
    elif isinstance(raw_type, list) and "null" not in raw_type:
        cleaned["type"] = [*raw_type, "null"]
    elif raw_type is None and "anyOf" not in cleaned and "oneOf" not in cleaned:
        cleaned["anyOf"] = [dict(cleaned), {"type": "null"}]
    return cleaned


def _compile_operations(
    spec: Mapping[str, Any],
    *,
    include_operations: frozenset[str] | None,
    exclude_operations: frozenset[str],
    include_tags: frozenset[str] | None,
    exclude_tags: frozenset[str],
) -> list[OpenAPIOperation]:
    paths = spec.get("paths")
    if not isinstance(paths, Mapping):
        return []

    operations: list[OpenAPIOperation] = []
    used_names: set[str] = set()

    for raw_path, raw_path_item in paths.items():
        path_str = str(raw_path)
        path_item = resolve_openapi_refs(raw_path_item, spec)
        if not isinstance(path_item, Mapping):
            continue
        path_params = _collect_parameters(path_item.get("parameters"), spec)

        for method in _SUPPORTED_METHODS:
            raw_op = path_item.get(method.lower())
            if not isinstance(raw_op, Mapping):
                continue

            raw_op_id = raw_op.get("operationId")
            op_id = str(raw_op_id).strip() if isinstance(raw_op_id, str) and raw_op_id.strip() else None
            base_name = _derive_tool_name(op_id, method, path_str)
            method_path_key = f"{method} {path_str}"
            op_keys = {base_name, method_path_key}
            if op_id is not None:
                op_keys.add(op_id)

            if exclude_operations and (op_keys & exclude_operations):
                continue
            if include_operations is not None and not (op_keys & include_operations):
                continue

            raw_tags = raw_op.get("tags")
            op_tags = (
                coerce_tags(raw_tags)
                if isinstance(raw_tags, Collection) and not isinstance(raw_tags, (str, bytes))
                else frozenset()
            )
            if not matches_tag_filter(op_tags, include_tags=include_tags, exclude_tags=exclude_tags):
                continue

            tool_name = _deduplicate_name(base_name, used_names)
            used_names.add(tool_name)

            op_params = _collect_parameters(raw_op.get("parameters"), spec)
            merged_params = _merge_parameters(path_params, op_params)
            param_models, properties, required = _build_parameter_schemas(merged_params)

            body_param_name, body_required, body_content_type, body_schema = _extract_request_body(
                raw_op.get("requestBody"),
                spec,
                existing_param_names=set(properties),
            )
            if body_param_name is not None and body_schema is not None:
                properties[body_param_name] = body_schema
                if body_required:
                    required.append(body_param_name)

            input_schema: dict[str, Any] = {
                "type": "object",
                "properties": properties,
            }
            if required:
                input_schema["required"] = required

            summary = str(raw_op.get("summary") or "").strip()
            description = str(raw_op.get("description") or summary or f"{method} {path_str}").strip()
            annotations = infer_openapi_annotations(method)

            operations.append(
                OpenAPIOperation(
                    tool_name=tool_name,
                    operation_id=op_id,
                    method=method,
                    path=path_str,
                    summary=summary,
                    description=description,
                    parameters=tuple(param_models),
                    body_param_name=body_param_name,
                    body_required=body_required,
                    body_content_type=body_content_type,
                    tags=op_tags,
                    annotations=annotations,
                    input_schema=input_schema,
                )
            )

    return operations


def _derive_tool_name(operation_id: str | None, method: str, path: str) -> str:
    if operation_id:
        sanitized = _IDENTIFIER_SANITIZE_RE.sub("_", operation_id).strip("_")
        if sanitized:
            return sanitized
    cleaned_path = _IDENTIFIER_SANITIZE_RE.sub("_", path.replace("{", "").replace("}", "")).strip("_")
    return f"{method.lower()}_{cleaned_path}" if cleaned_path else method.lower()


def _deduplicate_name(base: str, used: set[str]) -> str:
    if base not in used:
        return base
    suffix = 2
    while f"{base}_{suffix}" in used:
        suffix += 1
    return f"{base}_{suffix}"


def _collect_parameters(raw_params: Any, root: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    if not isinstance(raw_params, Sequence) or isinstance(raw_params, (str, bytes)):
        return []
    collected: list[Mapping[str, Any]] = []
    for item in raw_params:
        resolved = resolve_openapi_refs(item, root)
        if isinstance(resolved, Mapping):
            collected.append(resolved)
    return collected


def _merge_parameters(
    path_params: Sequence[Mapping[str, Any]],
    op_params: Sequence[Mapping[str, Any]],
) -> list[Mapping[str, Any]]:
    merged: dict[tuple[str, str], Mapping[str, Any]] = {}
    for entry in (*path_params, *op_params):
        name = entry.get("name")
        location = entry.get("in")
        if isinstance(name, str) and name and isinstance(location, str) and location in _SUPPORTED_LOCATIONS:
            merged[(name, location)] = entry
    return list(merged.values())


def _build_parameter_schemas(
    params: Sequence[Mapping[str, Any]],
) -> tuple[list[OpenAPIParameter], dict[str, Any], list[str]]:
    models: list[OpenAPIParameter] = []
    properties: dict[str, Any] = {}
    required: list[str] = []

    for param in params:
        name = str(param["name"])
        location_raw = str(param["in"])
        location: _ParamLocation = (
            "path" if location_raw == "path" else ("query" if location_raw == "query" else "header")
        )
        is_required = True if location == "path" else bool(param.get("required", False))
        desc = str(param.get("description") or "").strip()
        raw_schema = param.get("schema")
        prop_schema: dict[str, Any] = dict(raw_schema) if isinstance(raw_schema, Mapping) else {"type": "string"}
        if desc and "description" not in prop_schema:
            prop_schema["description"] = desc

        models.append(
            OpenAPIParameter(
                name=name,
                location=location,
                required=is_required,
                description=desc,
            )
        )
        properties[name] = prop_schema
        if is_required and name not in required:
            required.append(name)

    return models, properties, required


def _extract_request_body(
    raw_body: Any,
    root: Mapping[str, Any],
    *,
    existing_param_names: set[str],
) -> tuple[str | None, bool, str, dict[str, Any] | None]:
    if raw_body is None:
        return None, False, "application/json", None
    resolved_body = resolve_openapi_refs(raw_body, root)
    if not isinstance(resolved_body, Mapping):
        return None, False, "application/json", None
    content = resolved_body.get("content")
    if not isinstance(content, Mapping):
        return None, False, "application/json", None

    selected_media_type: str | None = None
    selected_media_obj: Mapping[str, Any] | None = None
    if isinstance(content.get("application/json"), Mapping):
        selected_media_type = "application/json"
        selected_media_obj = content["application/json"]
    else:
        for media_type, media_obj in content.items():
            mt_str = str(media_type).lower()
            if (mt_str == "application/json" or mt_str.endswith("+json")) and isinstance(media_obj, Mapping):
                selected_media_type = str(media_type)
                selected_media_obj = media_obj
                break

    if selected_media_type is None or selected_media_obj is None:
        return None, False, "application/json", None

    raw_schema = selected_media_obj.get("schema")
    body_schema: dict[str, Any] = dict(raw_schema) if isinstance(raw_schema, Mapping) else {"type": "object"}
    body_desc = str(resolved_body.get("description") or "").strip()
    if body_desc and "description" not in body_schema:
        body_schema["description"] = body_desc

    param_name = "body" if "body" not in existing_param_names else "request_body"
    while param_name in existing_param_names:
        param_name = f"_{param_name}"

    return param_name, bool(resolved_body.get("required", False)), selected_media_type, body_schema


def _build_operation_tool(
    operation: OpenAPIOperation,
    *,
    base_url: str,
    expected_authority: tuple[str, str, int],
    allowed_hosts: tuple[str, ...],
    allow_private_addresses: bool,
    base_headers: Mapping[str, str],
    get_client: Callable[[], AsyncHttpRequester],
    transport: _OpenAPITransport | None,
    timeout_s: float,
    dns_resolver: _DnsResolver | None,
) -> Tool:
    path_params = tuple(p for p in operation.parameters if p.location == "path")
    query_params = tuple(p for p in operation.parameters if p.location == "query")
    header_params = tuple(p for p in operation.parameters if p.location == "header")

    async def _invoke_operation(**kwargs: Any) -> Any:
        rendered_path = operation.path
        for param in path_params:
            if param.name not in kwargs or kwargs[param.name] is None:
                raise ToolArgumentError(
                    param_name=param.name,
                    message=f"Missing required path parameter: {param.name}",
                )
            encoded_segment = quote(str(kwargs[param.name]), safe="")
            rendered_path = rendered_path.replace(f"{{{param.name}}}", encoded_segment)

        unresolved = _PATH_PARAM_RE.findall(rendered_path)
        if unresolved:
            raise ToolArgumentError(
                param_name=unresolved[0],
                message=f"Missing required path parameter: {unresolved[0]}",
            )

        query_pairs: list[tuple[str, str]] = []
        for param in query_params:
            if param.name not in kwargs or kwargs[param.name] is None:
                if param.required:
                    raise ToolArgumentError(
                        param_name=param.name,
                        message=f"Missing required query parameter: {param.name}",
                    )
                continue
            val = kwargs[param.name]
            if isinstance(val, (list, tuple)):
                query_pairs.extend((param.name, _stringify_query_value(elem)) for elem in val)
            else:
                query_pairs.append((param.name, _stringify_query_value(val)))

        req_headers = dict(base_headers)
        for param in header_params:
            if param.name not in kwargs or kwargs[param.name] is None:
                if param.required:
                    raise ToolArgumentError(
                        param_name=param.name,
                        message=f"Missing required header parameter: {param.name}",
                    )
                continue
            header_val = str(kwargs[param.name])
            if contains_control_or_whitespace(param.name) or _has_header_crlf(header_val):
                raise ToolArgumentError(
                    param_name=param.name,
                    message=f"Header parameter '{param.name}' contains disallowed control characters",
                )
            req_headers[param.name] = header_val

        body_bytes: bytes | None = None
        if operation.body_param_name is not None:
            if operation.body_param_name in kwargs and kwargs[operation.body_param_name] is not None:
                body_bytes = encode_json_bytes(kwargs[operation.body_param_name])
                if not any(k.lower() == "content-type" for k in req_headers):
                    req_headers["Content-Type"] = operation.body_content_type
            elif operation.body_required:
                raise ToolArgumentError(
                    param_name=operation.body_param_name,
                    message=f"Missing required request body parameter: {operation.body_param_name}",
                )

        normalized_path = rendered_path if rendered_path.startswith("/") else f"/{rendered_path}"
        target_url = f"{base_url}{normalized_path}"
        if query_pairs:
            target_url = f"{target_url}?{urlencode(query_pairs)}"

        await validate_outbound_url(
            target_url,
            allowed_hosts=allowed_hosts,
            allow_private_addresses=allow_private_addresses,
            dns_resolver=dns_resolver,
            expected_authority=expected_authority,
        )

        status, resp_headers, resp_body = await _send_http_request(
            method=operation.method,
            url=target_url,
            headers=req_headers,
            body=body_bytes,
            timeout_s=timeout_s,
            get_client=get_client,
            transport=transport,
        )
        return _format_http_response(status, resp_headers, resp_body)

    _invoke_operation.__name__ = operation.tool_name
    _invoke_operation.__doc__ = operation.description
    return Tool(
        _invoke_operation,
        name=operation.tool_name,
        title=operation.summary or operation.tool_name,
        description=operation.description,
        input_schema=operation.input_schema,
        annotations=operation.annotations,
    )


def _stringify_query_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


async def _send_http_request(
    *,
    method: str,
    url: str,
    headers: Mapping[str, str],
    body: bytes | None,
    timeout_s: float,
    get_client: Callable[[], AsyncHttpRequester],
    transport: _OpenAPITransport | None,
) -> tuple[int, Mapping[str, str], bytes]:
    if transport is not None:
        raw = transport(method, url, headers, body)
        if inspect.isawaitable(raw):
            raw = await raw
        return _coerce_transport_response(raw)

    client = get_client()
    response = await client.request(method, url, headers=headers, body=body, timeout_s=timeout_s)
    return _coerce_transport_response(response)


def _coerce_transport_response(raw: Any) -> tuple[int, Mapping[str, str], bytes]:
    if isinstance(raw, tuple) and len(raw) == 3:
        status, resp_headers, resp_body = raw
        body_bytes = _coerce_body_bytes(resp_body)
        return int(status), dict(resp_headers), body_bytes
    if isinstance(raw, Mapping) and "status" in raw:
        raw_mapping_body = raw.get("body") if "body" in raw else raw.get("content", b"")
        body_bytes = _coerce_body_bytes(raw_mapping_body)
        raw_headers = raw.get("headers") or {}
        return int(raw["status"]), dict(raw_headers), body_bytes
    raw_status = getattr(raw, "status", None)
    if raw_status is not None:
        raw_body = getattr(raw, "body", None)
        if raw_body is None:
            raw_body = getattr(raw, "content", b"")
        if callable(raw_body):
            raw_body = raw_body()
        raw_headers = getattr(raw, "headers", {})
        return int(raw_status), dict(raw_headers), _coerce_body_bytes(raw_body)
    if isinstance(raw, (bytes, bytearray, str)):
        return 200, {"content-type": "application/json"}, _coerce_body_bytes(raw)
    return 200, {"content-type": "application/json"}, encode_json_bytes(raw)


def _coerce_body_bytes(value: Any) -> bytes:
    if value is None:
        return b""
    if isinstance(value, bytes):
        return value
    if isinstance(value, bytearray):
        return bytes(value)
    if isinstance(value, memoryview):
        return value.tobytes()
    if isinstance(value, str):
        return value.encode("utf-8")
    return encode_json_bytes(value)


def _format_http_response(status: int, headers: Mapping[str, str], body: bytes) -> Any:
    content_type = next((v for k, v in headers.items() if k.lower() == "content-type"), "")
    is_json = "json" in content_type.lower()
    if status >= 400:
        detail = body.decode("utf-8", errors="replace").strip()
        msg = f"HTTP {status}: {detail}" if detail else f"HTTP {status}"
        return ToolCallOutput(content=(TextContent(text=msg),), isError=True)
    if not body:
        return {"status": status}
    if is_json or body.lstrip().startswith((b"{", b"[")):
        try:
            decoded = decode_json(body)
        except (ValueError, msgspec.DecodeError):
            return body.decode("utf-8", errors="replace")
        if isinstance(decoded, dict):
            return decoded
        return body.decode("utf-8", errors="replace")
    return body.decode("utf-8", errors="replace")
