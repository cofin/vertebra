"""AsyncAPI 3.0.0 normalization, specification generation, and typed ``channels.ts`` codegen."""

from __future__ import annotations

import copy
import inspect
import re
import typing
from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any

from vertebra.build.codegen._extractor import TypeExtractor
from vertebra.build.codegen._ir import (
    AnnotatedType,
    ArrayType,
    GenericType,
    LiteralType,
    NamedTypeRef,
    ObjectType,
    PrimitiveType,
    RawType,
    StreamType,
    TupleType,
    TypeNode,
    UnionType,
    UnknownType,
)
from vertebra.build.codegen._metadata import ChannelKeyAllocator, RouteMetadata
from vertebra.build.codegen._typescript import _extract_route_path_params
from vertebra.build.codegen.openapi import OpenAPIGenerator
from vertebra.utils.serializers import encode_json, format_json
from vertebra.utils.text import slugify

__all__ = (
    "AsyncAPIGenerator",
    "extract_ws_server_url",
    "normalize_asyncapi_document",
    "render_channels_ts",
)


class AsyncAPIGenerator:
    """Generate normalized AsyncAPI 3.0.0 documents by merging plugin state with realtime routes."""

    __slots__ = ()

    def generate(
        self,
        routes: Sequence[RouteMetadata],
        *,
        app: Any = None,
        title: str = "Vertebra Realtime API",
        version: str = "1.0.0",
    ) -> dict[str, Any]:
        """Build a normalized AsyncAPI 3.0.0 document from ``app`` plugin state and realtime ``routes``."""
        plugin_doc = _extract_app_asyncapi_spec(app)
        if plugin_doc is not None:
            doc = copy.deepcopy(plugin_doc)
            info = doc.setdefault("info", {})
            if isinstance(info, dict):
                info.setdefault("title", title)
                info.setdefault("version", version)
        else:
            doc = {
                "asyncapi": "3.0.0",
                "info": {"title": title, "version": version},
                "channels": {},
                "operations": {},
            }

        channels = doc.setdefault("channels", {})
        operations = doc.setdefault("operations", {})
        if not isinstance(channels, dict):
            channels = {}
            doc["channels"] = channels
        if not isinstance(operations, dict):
            operations = {}
            doc["operations"] = operations

        covered_addresses: set[str] = set()
        for ch_val in channels.values():
            if isinstance(ch_val, Mapping):
                addr = ch_val.get("address")
                if isinstance(addr, str) and addr:
                    covered_addresses.add(_normalize_address_template(addr))

        schema_gen = OpenAPIGenerator()
        for route in routes:
            if not route.include_in_schema:
                continue
            is_ws = route.protocol == "websocket"
            sse_item = _extract_sse_stream_item(route) if not is_ws else None
            if not is_ws and sse_item is None:
                continue

            normalized_addr = _normalize_address_template(route.path)
            if normalized_addr in covered_addresses:
                continue
            covered_addresses.add(normalized_addr)

            ch_key = route.channel_key or route.operation_id
            while ch_key in channels:
                ch_key = f"{ch_key}_route"

            parameters = _build_route_parameters(route)
            if is_ws:
                messages = _build_ws_messages(route, schema_gen)
                bindings: dict[str, Any] = {"ws": {}}
                actions: tuple[str, ...] = ("receive", "send")
            else:
                payload_schema = _type_node_to_inline_json_schema(sse_item, schema_gen) if sse_item is not None else {}
                messages = {"send": {"payload": payload_schema or {"type": "object"}}}
                bindings = {"http": {}}
                actions = ("send",)

            ch_entry: dict[str, Any] = {
                "address": normalized_addr,
                "description": "",
                "bindings": bindings,
                "messages": messages,
            }
            if parameters:
                ch_entry["parameters"] = parameters
            channels[ch_key] = ch_entry

            escaped_ch = _escape_json_pointer_token(ch_key)
            for action in actions:
                op_name = f"{action}_{ch_key}"
                while op_name in operations:
                    op_name = f"{op_name}_auto"
                msg_key = action if action in messages else next(iter(messages), "default")
                operations[op_name] = {
                    "action": action,
                    "channel": {"$ref": f"#/channels/{escaped_ch}"},
                    "messages": [{"$ref": f"#/channels/{escaped_ch}/messages/{msg_key}"}],
                }

        return normalize_asyncapi_document(doc)

    def generate_json(
        self,
        routes: Sequence[RouteMetadata],
        *,
        app: Any = None,
        title: str = "Vertebra Realtime API",
        version: str = "1.0.0",
    ) -> str:
        """Render the normalized AsyncAPI 3.0.0 document as formatted JSON."""
        return format_json(self.generate(routes, app=app, title=title, version=version), indent=2)


def normalize_asyncapi_document(document: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize AsyncAPI 3.0.0 channel keys, protocol bindings, and RFC 6901 ``$ref`` pointers."""
    doc: dict[str, Any] = copy.deepcopy(dict(document))
    doc.setdefault("asyncapi", "3.0.0")

    raw_servers = doc.get("servers")
    if isinstance(raw_servers, Mapping):
        doc["servers"] = {name: copy.deepcopy(raw_servers[name]) for name in sorted(raw_servers)}

    raw_channels = doc.get("channels")
    key_map: dict[str, str] = {}
    normalized_channels: dict[str, dict[str, Any]] = {}
    if isinstance(raw_channels, Mapping):
        allocator = ChannelKeyAllocator()
        sorted_raw_keys = sorted(
            raw_channels.keys(),
            key=lambda k: (
                str(k),
                str(raw_channels[k].get("address", "")) if isinstance(raw_channels[k], Mapping) else "",
            ),
        )
        allocated_entries: list[tuple[str, dict[str, Any]]] = []
        for old_key in sorted_raw_keys:
            raw_ch = raw_channels[old_key]
            ch_dict: dict[str, Any] = dict(raw_ch) if isinstance(raw_ch, Mapping) else {}
            address = ch_dict.get("address")
            addr_str = address if isinstance(address, str) else ""
            preferred = _preferred_channel_key(str(old_key), addr_str)
            new_key = allocator.allocate(addr_str or str(old_key), preferred_name=preferred)
            key_map[str(old_key)] = new_key
            ch_dict["bindings"] = _normalize_bindings(ch_dict.get("bindings"), ch_dict.get("protocol"))
            raw_params = ch_dict.get("parameters")
            if isinstance(raw_params, Mapping):
                ch_dict["parameters"] = {p: raw_params[p] for p in sorted(raw_params)}
            raw_msgs = ch_dict.get("messages")
            if isinstance(raw_msgs, Mapping):
                ch_dict["messages"] = {m: raw_msgs[m] for m in sorted(raw_msgs)}
            allocated_entries.append((new_key, ch_dict))

        for new_key, ch_dict in sorted(allocated_entries, key=lambda item: item[0]):
            normalized_channels[new_key] = ch_dict
    doc["channels"] = normalized_channels

    raw_operations = doc.get("operations")
    normalized_ops: dict[str, Any] = {}
    if isinstance(raw_operations, Mapping):
        for op_name in sorted(raw_operations):
            normalized_ops[str(op_name)] = _rewrite_refs_recursive(raw_operations[op_name], key_map)
    doc["operations"] = normalized_ops

    return doc


def extract_ws_server_url(asyncapi_schema: Mapping[str, Any] | None) -> str:
    """Extract the primary WebSocket base URL from an AsyncAPI 3.0.0 schema, or return ``""``."""
    if not isinstance(asyncapi_schema, Mapping):
        return ""
    servers = asyncapi_schema.get("servers")
    if not isinstance(servers, Mapping) or not servers:
        return ""

    ws_candidates: list[Mapping[str, Any]] = []
    http_candidates: list[Mapping[str, Any]] = []
    other_candidates: list[Mapping[str, Any]] = []
    for entry in servers.values():
        if not isinstance(entry, Mapping):
            continue
        proto = str(entry.get("protocol", "")).strip().lower()
        if proto in {"ws", "wss", "websocket", "websockets"}:
            ws_candidates.append(entry)
        elif proto in {"http", "https"}:
            http_candidates.append(entry)
        else:
            other_candidates.append(entry)

    for bucket in (ws_candidates, http_candidates, other_candidates):
        for server in bucket:
            formatted = _format_server_ws_url(server)
            if formatted:
                return formatted
    return ""


def render_channels_ts(asyncapi_schema: Mapping[str, Any]) -> str:
    """Render self-contained typed ``channels.ts`` helpers from an AsyncAPI 3.0.0 schema."""
    normalized = normalize_asyncapi_document(asyncapi_schema)
    ws_server_url = extract_ws_server_url(normalized)
    raw_channels = normalized.get("channels")
    channels_map: Mapping[str, Any] = raw_channels if isinstance(raw_channels, Mapping) else {}
    raw_operations = normalized.get("operations")
    operations_map: Mapping[str, Any] = raw_operations if isinstance(raw_operations, Mapping) else {}
    components = normalized.get("components")
    components_map: Mapping[str, Any] = components if isinstance(components, Mapping) else {}

    sorted_names = sorted(channels_map.keys())
    lines: list[str] = [
        "// Auto-generated AsyncAPI typed channels",
        f"export const WS_SERVER_URL = {encode_json(ws_server_url)};",
        "",
    ]

    if sorted_names:
        lines.append("export const channels = {")
        for ch_name in sorted_names:
            ch = channels_map[ch_name] if isinstance(channels_map[ch_name], Mapping) else {}
            address = str(ch.get("address", ""))
            protocol = _channel_protocol(ch)
            description = str(ch.get("description", ""))
            lines.append(
                f"  {encode_json(ch_name)}: {{ address: {encode_json(address)}, "
                f"protocol: {encode_json(protocol)}, description: {encode_json(description)} }},"
            )
        lines.append("} as const;")
    else:
        lines.append("export const channels = {} as const;")

    lines.extend(["", "export type ChannelName = keyof typeof channels;", ""])

    if sorted_names:
        lines.append("export interface ChannelParams {")
        for ch_name in sorted_names:
            ch = channels_map[ch_name] if isinstance(channels_map[ch_name], Mapping) else {}
            lines.append(f"  {encode_json(ch_name)}: {_render_channel_params_type(ch)};")
        lines.append("}")
    else:
        lines.append("export interface ChannelParams {}")

    lines.append("")

    if sorted_names:
        lines.append("export interface ChannelMessages {")
        for ch_name in sorted_names:
            ch = channels_map[ch_name] if isinstance(channels_map[ch_name], Mapping) else {}
            recv_ts, send_ts = _resolve_channel_message_types(
                ch_name,
                ch,
                operations=operations_map,
                components=components_map,
            )
            lines.append(f"  {encode_json(ch_name)}: {{ readonly receive: {recv_ts}; readonly send: {send_ts} }};")
        lines.append("}")
    else:
        lines.append("export interface ChannelMessages {}")

    lines.extend(_CHANNELS_RUNTIME_TEMPLATE)
    lines.append("")
    return "\n".join(lines)


_CLEAN_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ADDRESS_PARAM_RE = re.compile(
    r"\{(\*?)([A-Za-z_][A-Za-z0-9_]*)(?::([A-Za-z0-9_]+))?\}"
    r"|<([A-Za-z0-9_]+:)?([A-Za-z_][A-Za-z0-9_]*)>"
    r"|:([A-Za-z_][A-Za-z0-9_]*)(?=/|$)"
)
_WS_BINDING_ALIASES: frozenset[str] = frozenset({"ws", "wss", "websocket", "websockets"})
_HTTP_BINDING_ALIASES: frozenset[str] = frozenset({"http", "https", "sse"})
_SCHEME_PREFIX_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*://")

_CHANNELS_RUNTIME_TEMPLATE: tuple[str, ...] = (
    "",
    "export interface ChannelUrlOptions {",
    "  readonly baseUrl?: string;",
    "  readonly query?: Readonly<Record<string, string | number | boolean | null | undefined>>;",
    "}",
    "",
    "type ChannelArgs<K extends ChannelName> = [ChannelParams[K][keyof ChannelParams[K]]] extends [never]",
    "  ? [params?: ChannelParams[K], options?: ChannelUrlOptions]",
    "  : [params: ChannelParams[K], options?: ChannelUrlOptions];",
    "",
    "const CHANNEL_PARAM_PATTERN = /\\{([A-Za-z_][A-Za-z0-9_]*)(?::[A-Za-z0-9_]+)?\\}/g;",
    "",
    "function decodeChannelSegment(value: string): string {",
    "  try {",
    "    return decodeURIComponent(value);",
    "  } catch {",
    "    return value;",
    "  }",
    "}",
    "",
    "function interpolateChannelAddress(",
    "  template: string,",
    "  params?: Readonly<Record<string, string | number | boolean>>,",
    "): string {",
    "  return template.replace(CHANNEL_PARAM_PATTERN, (_match: string, paramName: string): string => {",
    "    if (!params || !Object.hasOwn(params, paramName)) {",
    '      throw new Error(`Missing required channel parameter "${paramName}" for "${template}"`);',
    "    }",
    "    const rawValue = params[paramName];",
    "    if (rawValue === undefined || rawValue === null) {",
    '      throw new Error(`Missing required channel parameter "${paramName}" for "${template}"`);',
    "    }",
    "    const raw = String(rawValue);",
    "    const decoded = decodeChannelSegment(raw);",
    "    if (",
    "      raw.length === 0 ||",
    '      raw === "." ||',
    '      raw === ".." ||',
    '      decoded === "." ||',
    '      decoded === ".." ||',
    '      raw.includes("/") ||',
    '      decoded.includes("/")',
    "    ) {",
    '      throw new Error(`Invalid channel parameter "${paramName}": "${raw}"`);',
    "    }",
    "    return encodeURIComponent(raw);",
    "  });",
    "}",
    "",
    "function appendChannelQuery(",
    "  url: string,",
    "  query?: Readonly<Record<string, string | number | boolean | null | undefined>>,",
    "): string {",
    "  if (!query) {",
    "    return url;",
    "  }",
    "  const pairs: string[] = [];",
    "  for (const [k, v] of Object.entries(query)) {",
    "    if (v === undefined || v === null) continue;",
    "    pairs.push(`${encodeURIComponent(k)}=${encodeURIComponent(String(v))}`);",
    "  }",
    '  return pairs.length > 0 ? `${url}?${pairs.join("&")}` : url;',
    "}",
    "",
    "function resolveChannelUrl(",
    "  name: string,",
    "  params?: Readonly<Record<string, string | number | boolean>>,",
    "  options?: ChannelUrlOptions,",
    "): string {",
    "  const entry = Object.hasOwn(channels, name)",
    "    ? (",
    "        channels as Readonly<",
    "          Record<string, { readonly address: string; readonly protocol: string; readonly description: string }>",
    "        >",
    "      )[name]",
    "    : undefined;",
    "  if (!entry) {",
    "    throw new Error(`Unknown channel: ${name}`);",
    "  }",
    "  let path = interpolateChannelAddress(entry.address, params);",
    '  if (!path.startsWith("/")) {',
    "    path = `/${path}`;",
    "  }",
    "  const globalLocation = (globalThis as { readonly location?: { readonly origin?: string } }).location;",
    '  if (entry.protocol === "http") {',
    '    const rawHttpBase = options?.baseUrl ?? "";',
    '    const httpBase = rawHttpBase ? rawHttpBase.replace(/\\/+$/, "") : "";',
    "    return appendChannelQuery(`${httpBase}${path}`, options?.query);",
    "  }",
    '  const rawBase = options?.baseUrl ?? (WS_SERVER_URL || globalLocation?.origin || "ws://localhost");',
    "  const wsBase = rawBase",
    '    .replace(/^http:/i, "ws:")',
    '    .replace(/^https:/i, "wss:")',
    '    .replace(/\\/+$/, "");',
    "  return appendChannelQuery(`${wsBase}${path}`, options?.query);",
    "}",
    "",
    "export function channelUrl<K extends ChannelName>(name: K, ...args: ChannelArgs<K>): string {",
    "  const [params, options] = args;",
    "  return resolveChannelUrl(",
    "    name,",
    "    params as Readonly<Record<string, string | number | boolean>> | undefined,",
    "    options,",
    "  );",
    "}",
    "",
    "export function createTypedChannels(options?: { readonly baseUrl?: string }) {",
    "  const defaultBaseUrl = options?.baseUrl;",
    "  const mergeOptions = (callOptions?: ChannelUrlOptions): ChannelUrlOptions | undefined =>",
    "    defaultBaseUrl !== undefined && callOptions?.baseUrl === undefined",
    "      ? { ...callOptions, baseUrl: defaultBaseUrl }",
    "      : callOptions;",
    "  return {",
    "    channels,",
    "    wsServerUrl: defaultBaseUrl ?? WS_SERVER_URL,",
    "    channelUrl<K extends ChannelName>(name: K, ...args: ChannelArgs<K>): string {",
    "      const [params, callOptions] = args;",
    "      return resolveChannelUrl(",
    "        name,",
    "        params as Readonly<Record<string, string | number | boolean>> | undefined,",
    "        mergeOptions(callOptions),",
    "      );",
    "    },",
    "    getChannel<K extends ChannelName>(name: K): (typeof channels)[K] {",
    "      return channels[name];",
    "    },",
    "    hasChannel(name: string): name is ChannelName {",
    "      return Object.hasOwn(channels, name);",
    "    },",
    "    getChannelNames(): ChannelName[] {",
    "      return Object.keys(channels) as unknown as ChannelName[];",
    "    },",
    "  } as const;",
    "}",
)


def _escape_json_pointer_token(token: str) -> str:
    """Escape ``~`` and ``/`` according to RFC 6901 JSON Pointer encoding."""
    return token.replace("~", "~0").replace("/", "~1")


def _unescape_json_pointer_token(token: str) -> str:
    """Decode RFC 6901 JSON Pointer escape sequences ``~1`` and ``~0``."""
    return token.replace("~1", "/").replace("~0", "~")


def _preferred_channel_key(old_key: str, address: str) -> str | None:
    """Derive a clean preferred channel key for ``ChannelKeyAllocator``."""
    if _CLEAN_KEY_RE.match(old_key):
        return old_key
    if "/" not in old_key and "{" not in old_key and "}" not in old_key and "<" not in old_key:
        cleaned = slugify(old_key, separator="_")
        if cleaned and _CLEAN_KEY_RE.match(cleaned):
            return cleaned
    if not address:
        return None
    return None


def _normalize_bindings(raw_bindings: Any, raw_protocol: Any) -> dict[str, Any]:
    """Normalize AsyncAPI channel bindings to canonical ``ws`` / ``http`` protocol keys."""
    normalized: dict[str, Any] = {}
    if isinstance(raw_bindings, Mapping):
        for key in sorted(raw_bindings, key=str):
            lowered = str(key).strip().lower()
            value = copy.deepcopy(raw_bindings[key])
            target_val: Any = value if isinstance(value, dict) else {}
            if lowered in _WS_BINDING_ALIASES:
                existing = normalized.get("ws")
                if isinstance(existing, dict) and isinstance(target_val, dict):
                    normalized["ws"] = {**existing, **target_val}
                else:
                    normalized["ws"] = target_val
            elif lowered in _HTTP_BINDING_ALIASES:
                existing = normalized.get("http")
                if isinstance(existing, dict) and isinstance(target_val, dict):
                    normalized["http"] = {**existing, **target_val}
                else:
                    normalized["http"] = target_val
            else:
                normalized[lowered] = target_val
    if normalized:
        return {k: normalized[k] for k in sorted(normalized)}
    proto_str = str(raw_protocol).strip().lower() if isinstance(raw_protocol, str) else ""
    if proto_str in _HTTP_BINDING_ALIASES:
        return {"http": {}}
    return {"ws": {}}


def _rewrite_channel_ref(ref: str, key_map: Mapping[str, str]) -> str:
    """Rewrite a ``#/channels/...`` RFC 6901 JSON Pointer using ``key_map``."""
    prefix = "#/channels/"
    if not ref.startswith(prefix):
        return ref
    rest = ref[len(prefix) :]
    token, sep, suffix = rest.partition("/")
    unescaped = _unescape_json_pointer_token(token)
    if unescaped in key_map:
        new_token = _escape_json_pointer_token(key_map[unescaped])
        return f"{prefix}{new_token}{sep}{suffix}"
    for old_key in sorted(key_map, key=len, reverse=True):
        if rest == old_key:
            return f"{prefix}{_escape_json_pointer_token(key_map[old_key])}"
        if rest.startswith(f"{old_key}/"):
            tail = rest[len(old_key) :]
            return f"{prefix}{_escape_json_pointer_token(key_map[old_key])}{tail}"
    return ref


def _rewrite_refs_recursive(obj: Any, key_map: Mapping[str, str]) -> Any:
    """Recursively rewrite ``$ref`` entries inside operation and reply structures."""
    if isinstance(obj, Mapping):
        rewritten: dict[str, Any] = {}
        for k, v in obj.items():
            if k == "$ref" and isinstance(v, str):
                rewritten[k] = _rewrite_channel_ref(v, key_map)
            else:
                rewritten[k] = _rewrite_refs_recursive(v, key_map)
        return rewritten
    if isinstance(obj, list):
        return [_rewrite_refs_recursive(item, key_map) for item in obj]
    return obj


def _format_server_ws_url(server: Mapping[str, Any]) -> str:
    """Format an AsyncAPI server entry into a canonical ``ws://`` or ``wss://`` base URL."""
    proto = str(server.get("protocol", "ws")).strip().lower()
    scheme = "wss" if proto in {"wss", "https"} else "ws"
    raw_host = server.get("host") or server.get("url")
    if not isinstance(raw_host, str) or not raw_host.strip():
        return ""
    host = _SCHEME_PREFIX_RE.sub("", raw_host.strip()).rstrip("/")
    if not host:
        return ""
    raw_pathname = server.get("pathname")
    pathname = ""
    if isinstance(raw_pathname, str) and raw_pathname.strip():
        cleaned = raw_pathname.strip().rstrip("/")
        if cleaned:
            pathname = cleaned if cleaned.startswith("/") else f"/{cleaned}"
    return f"{scheme}://{host}{pathname}"


def _extract_app_asyncapi_spec(app: Any) -> dict[str, Any] | None:
    """Extract an AsyncAPI 3.0.0 spec dictionary from ``AsyncAPIPlugin`` attached to ``app``."""
    if app is None:
        return None
    candidates: list[Any] = []
    state = getattr(app, "state", None)
    if isinstance(state, Mapping) or (state is not None and hasattr(state, "get")):
        for key in ("asyncapi_plugin", "asyncapi_builder"):
            item = state.get(key)
            if item is not None:
                candidates.append(item)
    plugins = getattr(app, "plugins", None)
    if plugins is not None:
        raw_plugins = getattr(plugins, "plugins", plugins)
        if isinstance(raw_plugins, (list, tuple, set)):
            candidates.extend(raw_plugins)

    for candidate in candidates:
        export_fn = getattr(candidate, "export_asyncapi_schema", None)
        if callable(export_fn):
            spec = export_fn()
            if isinstance(spec, Mapping):
                return dict(spec)
        builder = getattr(candidate, "builder", candidate)
        build_fn = getattr(builder, "build", None)
        if callable(build_fn) and hasattr(builder, "channels"):
            spec = build_fn()
            if isinstance(spec, Mapping):
                return dict(spec)
    return None


def _extract_sse_stream_item(route: RouteMetadata) -> TypeNode | None:
    """Return the streamed item ``TypeNode`` when ``route`` represents an SSE streaming endpoint."""
    cursor = route.return_type
    while isinstance(cursor, AnnotatedType):
        cursor = cursor.base
    if isinstance(cursor, StreamType):
        return cursor.item
    handler = route.handler_fn
    if not callable(handler):
        return None
    try:
        hints = typing.get_type_hints(handler, include_extras=True)
    except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
        hints = getattr(handler, "__annotations__", {}) or {}
    raw_return = hints.get("return")
    if raw_return is None:
        try:
            raw_return = inspect.signature(handler).return_annotation
        except (TypeError, ValueError):
            return None
    while typing.get_origin(raw_return) is typing.Annotated:
        ann_args = typing.get_args(raw_return)
        raw_return = ann_args[0] if ann_args else None
    origin = typing.get_origin(raw_return)
    if origin in {AsyncIterator, typing.AsyncIterator}:
        args = typing.get_args(raw_return)
        item_ann = args[0] if args else Any
        return TypeExtractor().from_hint(item_ann)
    return None


def _normalize_address_template(path: str) -> str:
    """Normalize route path parameters into AsyncAPI ``{param}`` placeholder syntax."""

    def _replace(match: re.Match[str]) -> str:
        curly_name = match.group(2)
        colon_name = match.group(6)
        if curly_name:
            return f"{{{curly_name}}}"
        if colon_name:
            if match.start() > 0 and path[match.start() - 1] != "/":
                return match.group(0)
            return f"{{{colon_name}}}"
        angle_name = match.group(5)
        return f"{{{angle_name}}}"

    return _ADDRESS_PARAM_RE.sub(_replace, path)


def _build_route_parameters(route: RouteMetadata) -> dict[str, dict[str, Any]]:
    """Build AsyncAPI channel parameter specs from path placeholders and route param annotations."""
    params: dict[str, dict[str, Any]] = {}
    for param_name, ts_type in _extract_route_path_params(route.path):
        json_type = "number" if ts_type == "number" else ("boolean" if ts_type == "boolean" else "string")
        route_param_node = route.params.get(param_name)
        if isinstance(route_param_node, AnnotatedType):
            route_param_node = route_param_node.base
        if isinstance(route_param_node, PrimitiveType):
            if route_param_node.kind == "number" and route_param_node.format == "integer":
                json_type = "integer"
            elif route_param_node.kind == "number":
                json_type = "number"
            elif route_param_node.kind == "boolean":
                json_type = "boolean"
            elif route_param_node.kind == "string":
                json_type = "string"
        params[param_name] = {
            "description": f"Path parameter {param_name}",
            "schema": {"type": json_type},
        }
    return params


def _build_ws_messages(route: RouteMetadata, schema_gen: OpenAPIGenerator) -> dict[str, Any]:
    """Build AsyncAPI channel messages from a WebSocket route's receive/send IR schemas."""
    messages: dict[str, Any] = {}
    if route.receive_schema is not None and not isinstance(route.receive_schema, UnknownType):
        messages["receive"] = {"payload": _type_node_to_inline_json_schema(route.receive_schema, schema_gen)}
    if route.send_schema is not None and not isinstance(route.send_schema, UnknownType):
        messages["send"] = {"payload": _type_node_to_inline_json_schema(route.send_schema, schema_gen)}
    if not messages:
        messages["default"] = {"payload": {"type": "object"}}
    return messages


def _type_node_to_inline_json_schema(node: TypeNode, schema_gen: OpenAPIGenerator) -> dict[str, Any]:
    """Convert a ``TypeNode`` to a self-contained inline JSON Schema dictionary."""
    if isinstance(node, AnnotatedType):
        return _type_node_to_inline_json_schema(node.base, schema_gen)
    if isinstance(node, ObjectType):
        properties: dict[str, Any] = {}
        for field_name in sorted(node.fields):
            properties[field_name] = _type_node_to_inline_json_schema(node.fields[field_name], schema_gen)
        required = sorted(set(node.fields) - set(node.optional_fields))
        doc: dict[str, Any] = {"type": "object", "properties": properties}
        if required:
            doc["required"] = required
        return doc
    if isinstance(node, ArrayType):
        return {"type": "array", "items": _type_node_to_inline_json_schema(node.item, schema_gen)}
    if isinstance(node, TupleType):
        return {
            "type": "array",
            "prefixItems": [_type_node_to_inline_json_schema(item, schema_gen) for item in node.items],
            "minItems": len(node.items),
            "maxItems": len(node.items),
        }
    if isinstance(node, UnionType):
        return {"anyOf": [_type_node_to_inline_json_schema(v, schema_gen) for v in node.variants]}
    if isinstance(node, LiteralType):
        return {"const": node.value}
    if isinstance(node, GenericType) and node.name == "Record" and len(node.params) == 2:
        return {"type": "object", "additionalProperties": _type_node_to_inline_json_schema(node.params[1], schema_gen)}
    if isinstance(node, PrimitiveType):
        return schema_gen._primitive_schema(node)
    if isinstance(node, (NamedTypeRef, RawType, UnknownType)):
        return {}
    return {}


def _channel_protocol(channel: Mapping[str, Any]) -> str:
    """Return canonical channel protocol ``'http'`` or ``'ws'`` from normalized channel bindings."""
    bindings = channel.get("bindings")
    if isinstance(bindings, Mapping):
        if "ws" in bindings:
            return "ws"
        if "http" in bindings:
            return "http"
    return "ws"


def _render_channel_params_type(channel: Mapping[str, Any]) -> str:
    """Render the TypeScript parameter object type for an AsyncAPI channel."""
    address = str(channel.get("address", ""))
    path_params = _extract_route_path_params(address)
    raw_params = channel.get("parameters")
    params_meta: Mapping[str, Any] = raw_params if isinstance(raw_params, Mapping) else {}

    ordered_params: dict[str, str] = {}
    for name, fallback_ts in path_params:
        ordered_params[name] = _channel_param_ts_type(params_meta.get(name), fallback_ts)
    for name in sorted(params_meta):
        if name not in ordered_params:
            ordered_params[name] = _channel_param_ts_type(params_meta.get(name), "string")

    if not ordered_params:
        return "Record<string, never>"
    fields = "; ".join(
        f"readonly {name if name.isidentifier() else encode_json(name)}: {ts_type}"
        for name, ts_type in ordered_params.items()
    )
    return f"{{ {fields} }}"


def _channel_param_ts_type(param_spec: Any, fallback: str) -> str:
    """Map an AsyncAPI channel parameter spec to a TypeScript scalar type."""
    if not isinstance(param_spec, Mapping):
        return fallback
    schema = param_spec.get("schema")
    if not isinstance(schema, Mapping):
        return fallback
    schema_type = schema.get("type")
    if schema_type in {"integer", "number"}:
        return "number"
    if schema_type == "boolean":
        return "boolean"
    if schema_type == "string":
        return "string"
    return fallback


def _resolve_channel_message_types(
    ch_name: str,
    channel: Mapping[str, Any],
    *,
    operations: Mapping[str, Any],
    components: Mapping[str, Any],
) -> tuple[str, str]:
    """Resolve ``(receive_ts, send_ts)`` TypeScript payload types for an AsyncAPI channel."""
    raw_messages = channel.get("messages")
    messages_map: Mapping[str, Any] = raw_messages if isinstance(raw_messages, Mapping) else {}
    protocol = _channel_protocol(channel)

    op_receive_keys: list[str] = []
    op_send_keys: list[str] = []
    escaped_ch = _escape_json_pointer_token(ch_name)
    ch_ref = f"#/channels/{escaped_ch}"
    msg_prefix = f"{ch_ref}/messages/"

    for op in operations.values():
        if not isinstance(op, Mapping):
            continue
        op_channel = op.get("channel")
        if not isinstance(op_channel, Mapping) or op_channel.get("$ref") != ch_ref:
            continue
        action = str(op.get("action", "")).lower()
        op_msgs = op.get("messages")
        if not isinstance(op_msgs, list):
            continue
        for item in op_msgs:
            if not isinstance(item, Mapping):
                continue
            ref = item.get("$ref")
            if isinstance(ref, str) and ref.startswith(msg_prefix):
                msg_key = _unescape_json_pointer_token(ref[len(msg_prefix) :])
                if action == "receive" and msg_key not in op_receive_keys:
                    op_receive_keys.append(msg_key)
                elif action == "send" and msg_key not in op_send_keys:
                    op_send_keys.append(msg_key)

    receive_ts = _render_direction_messages(
        op_receive_keys,
        messages_map,
        fallback_key="receive",
        components=components,
        empty_type="never" if protocol == "http" else "unknown",
    )
    send_ts = _render_direction_messages(
        op_send_keys,
        messages_map,
        fallback_key="send",
        components=components,
        empty_type="unknown",
    )
    return receive_ts, send_ts


def _render_direction_messages(
    op_keys: Sequence[str],
    messages_map: Mapping[str, Any],
    *,
    fallback_key: str,
    components: Mapping[str, Any],
    empty_type: str,
) -> str:
    """Render a union of TypeScript payload types for one direction on a channel."""
    selected_keys: list[str] = [k for k in op_keys if k in messages_map]
    if not selected_keys:
        if fallback_key in messages_map:
            selected_keys = [fallback_key]
        elif empty_type != "never" and "default" in messages_map:
            selected_keys = ["default"]
    if not selected_keys:
        return empty_type

    rendered: list[str] = []
    for key in selected_keys:
        ts_expr = _message_obj_to_ts(messages_map[key], components=components)
        if ts_expr not in rendered:
            rendered.append(ts_expr)
    return " | ".join(rendered) if rendered else empty_type


def _message_obj_to_ts(message_obj: Any, *, components: Mapping[str, Any]) -> str:
    """Convert an AsyncAPI message object (or component ref) into an inline TypeScript type."""
    if not isinstance(message_obj, Mapping):
        return "unknown"
    resolved = message_obj
    ref = message_obj.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/components/messages/"):
        msg_name = ref.removeprefix("#/components/messages/")
        comp_msgs = components.get("messages")
        if isinstance(comp_msgs, Mapping) and isinstance(comp_msgs.get(msg_name), Mapping):
            resolved = comp_msgs[msg_name]
    payload = resolved.get("payload")
    if not isinstance(payload, Mapping) or not payload:
        return "unknown"
    local_defs: dict[str, Any] = {}
    comp_schemas = components.get("schemas")
    if isinstance(comp_schemas, Mapping):
        for k, v in comp_schemas.items():
            if isinstance(v, Mapping):
                local_defs[str(k)] = v
    for defs_key in ("$defs", "definitions"):
        raw_defs = payload.get(defs_key)
        if isinstance(raw_defs, Mapping):
            for k, v in raw_defs.items():
                if isinstance(v, Mapping):
                    local_defs[str(k)] = v
    return _json_schema_to_inline_ts(payload, defs=local_defs, seen_refs=frozenset())


def _json_schema_to_inline_ts(
    schema: Mapping[str, Any],
    *,
    defs: Mapping[str, Mapping[str, Any]],
    seen_refs: frozenset[str],
) -> str:
    """Render a JSON Schema mapping into a self-contained inline TypeScript type."""
    ref = schema.get("$ref")
    if isinstance(ref, str) and "/" in ref:
        ref_name = ref.rsplit("/", 1)[-1]
        if ref_name in defs and ref_name not in seen_refs:
            return _json_schema_to_inline_ts(defs[ref_name], defs=defs, seen_refs=seen_refs | {ref_name})
        return "unknown"

    if "const" in schema:
        return encode_json(schema["const"])

    enum_values = schema.get("enum")
    if isinstance(enum_values, list) and enum_values:
        return " | ".join(encode_json(v) for v in enum_values)

    for union_key in ("anyOf", "oneOf"):
        variants = schema.get(union_key)
        if isinstance(variants, list) and variants:
            parts = [
                _json_schema_to_inline_ts(v, defs=defs, seen_refs=seen_refs) for v in variants if isinstance(v, Mapping)
            ]
            return " | ".join(parts) if parts else "unknown"

    schema_type = schema.get("type")
    if isinstance(schema_type, list):
        parts = [_json_schema_to_inline_ts({**schema, "type": t}, defs=defs, seen_refs=seen_refs) for t in schema_type]
        return " | ".join(parts) if parts else "unknown"

    if schema_type == "string":
        return "Uint8Array" if schema.get("format") == "binary" else "string"
    if schema_type in {"integer", "number"}:
        return "number"
    if schema_type == "boolean":
        return "boolean"
    if schema_type == "null":
        return "null"
    if schema_type == "array":
        prefix_items = schema.get("prefixItems")
        if isinstance(prefix_items, list):
            items_ts = [
                _json_schema_to_inline_ts(item, defs=defs, seen_refs=seen_refs)
                for item in prefix_items
                if isinstance(item, Mapping)
            ]
            return f"[{', '.join(items_ts)}]"
        items = schema.get("items")
        item_ts = (
            _json_schema_to_inline_ts(items, defs=defs, seen_refs=seen_refs)
            if isinstance(items, Mapping)
            else "unknown"
        )
        return f"({item_ts})[]" if " | " in item_ts else f"{item_ts}[]"
    if schema_type == "object" or "properties" in schema:
        props = schema.get("properties")
        if isinstance(props, Mapping) and props:
            raw_req = schema.get("required")
            req_set = set(raw_req) if isinstance(raw_req, (list, tuple, set)) else set()
            fields: list[str] = []
            for prop_name in sorted(props, key=str):
                prop_schema = props[prop_name]
                prop_ts = (
                    _json_schema_to_inline_ts(prop_schema, defs=defs, seen_refs=seen_refs)
                    if isinstance(prop_schema, Mapping)
                    else "unknown"
                )
                key_str = str(prop_name)
                key_repr = key_str if key_str.isidentifier() else encode_json(key_str)
                opt_mark = "" if key_str in req_set else "?"
                fields.append(f"readonly {key_repr}{opt_mark}: {prop_ts};")
            return f"{{ {' '.join(fields)} }}"
        add_props = schema.get("additionalProperties")
        if isinstance(add_props, Mapping):
            val_ts = _json_schema_to_inline_ts(add_props, defs=defs, seen_refs=seen_refs)
            return f"Record<string, {val_ts}>"
        return "Record<string, unknown>"
    return "unknown"
