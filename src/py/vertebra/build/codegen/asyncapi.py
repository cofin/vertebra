"""AsyncAPI 3.1.0 normalization, specification generation, and typed ``channels.ts`` codegen."""

import copy
import inspect
import re
import typing
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Mapping, Sequence
from typing import Any
from urllib.parse import quote, unquote

from vertebra.build.codegen._emitter import allocate_safe_ts_identifier
from vertebra.build.codegen._extractor import TypeExtractor
from vertebra.build.codegen._ir import (
    AnnotatedType,
    PrimitiveType,
    StreamType,
    TypeNode,
    UnknownType,
)
from vertebra.build.codegen.metadata import ChannelKeyAllocator, RouteMetadata, visible_parameters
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
    """Generate normalized AsyncAPI 3.1.0 documents by merging plugin state with realtime routes."""

    __slots__ = ()

    def generate(
        self,
        routes: Sequence[RouteMetadata],
        *,
        app: Any = None,
        title: str = "Vertebra Realtime API",
        version: str = "1.0.0",
    ) -> dict[str, Any]:
        """Build a normalized AsyncAPI 3.1.0 document from ``app`` plugin state and realtime ``routes``."""
        plugin_doc = _extract_app_asyncapi_spec(app)
        if plugin_doc is not None:
            doc = copy.deepcopy(plugin_doc)
            info = doc.setdefault("info", {})
            if isinstance(info, dict):
                info.setdefault("title", title)
                info.setdefault("version", version)
        else:
            doc = {
                "asyncapi": "3.1.0",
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

        realtime_candidates: list[tuple[RouteMetadata, bool, TypeNode | None]] = []
        for route in routes:
            if not route.include_in_schema:
                continue
            is_ws = route.protocol == "websocket"
            sse_item = _extract_sse_stream_item(route) if not is_ws else None
            if not is_ws and sse_item is None:
                continue
            realtime_candidates.append((route, is_ws, sse_item))

        schema_gen = OpenAPIGenerator()
        normalized_routes = schema_gen._collect_route_objects([r for r, _, _ in realtime_candidates])
        normalized_candidates: list[tuple[RouteMetadata, bool, TypeNode | None]] = []
        for idx, route in enumerate(normalized_routes):
            _, is_ws, raw_sse_item = realtime_candidates[idx]
            sse_item = _extract_sse_stream_item(route) if not is_ws else None
            if sse_item is None:
                sse_item = raw_sse_item
            if sse_item is not None:
                schema_gen._collect_objects(sse_item)
            normalized_candidates.append((route, is_ws, sse_item))

        if schema_gen.declared:
            components_raw = doc.get("components")
            if not isinstance(components_raw, dict):
                components_raw = {}
                doc["components"] = components_raw
            schemas_raw = components_raw.get("schemas")
            if not isinstance(schemas_raw, dict):
                schemas_raw = {}
                components_raw["schemas"] = schemas_raw
            for schema_name in sorted(schema_gen.declared):
                rendered = schema_gen._type_to_schema(schema_gen.declared[schema_name], in_component=True)
                existing_schema = schemas_raw.get(schema_name)
                if existing_schema is not None and existing_schema != rendered:
                    msg = f"Incompatible duplicate AsyncAPI component schema {schema_name!r}"
                    raise ValueError(msg)
                schemas_raw[schema_name] = rendered

        channel_by_identity, covered_ops = _index_existing_asyncapi(doc)

        for route, is_ws, sse_item in normalized_candidates:
            normalized_addr = _normalize_address_template(route.path)
            protocol = "ws" if is_ws else "http"
            method = "WEBSOCKET" if is_ws else route.method.upper()
            identity = (normalized_addr, method, protocol)

            parameters = _build_route_parameters(route, schema_gen)
            if is_ws:
                messages, actions = _build_ws_messages_and_actions(route, schema_gen)
                bindings: dict[str, Any] = {"ws": {}}
            else:
                payload_schema = (
                    schema_gen._type_to_schema(sse_item)
                    if sse_item is not None and not isinstance(sse_item, UnknownType)
                    else {"type": "object"}
                )
                messages = {"send": {"payload": payload_schema}}
                bindings = {"http": {}} if method == "GET" else {"http": {"method": method}}
                actions = ("send",)

            new_actions: list[str] = []
            for action in actions:
                op_identity = (normalized_addr, method, protocol, action)
                msg_key = action if action in messages else next(iter(messages), "default")
                discovered_payload = messages[msg_key].get("payload") if msg_key in messages else None
                if op_identity in covered_ops:
                    existing_payload = covered_ops[op_identity][1]
                    if not _payloads_compatible(existing_payload, discovered_payload, doc):
                        msg = (
                            f"Incompatible duplicate AsyncAPI operation for {method} {normalized_addr!r} "
                            f"({protocol}, {action})"
                        )
                        raise ValueError(msg)
                    continue
                new_actions.append(action)

            if not new_actions:
                continue

            existing_ch_key = channel_by_identity.get(identity)
            if existing_ch_key is not None:
                ch_key = existing_ch_key
                ch_entry = channels[ch_key]
                ch_msgs = ch_entry.setdefault("messages", {})
                for action in new_actions:
                    msg_key = action if action in messages else next(iter(messages), "default")
                    if msg_key in ch_msgs and ch_msgs[msg_key] != messages[msg_key]:
                        msg = (
                            f"Incompatible duplicate AsyncAPI message {msg_key!r} on channel {ch_key!r} "
                            f"for {method} {normalized_addr!r}"
                        )
                        raise ValueError(msg)
                    ch_msgs[msg_key] = messages[msg_key]
                if parameters:
                    existing_params = ch_entry.setdefault("parameters", {})
                    for param_name, param_spec in parameters.items():
                        existing_params.setdefault(param_name, param_spec)
            else:
                base_key = route.channel_key or route.operation_id
                ch_key = base_key
                if ch_key in channels:
                    method_suffix = f"{base_key}_{method.lower()}"
                    if method_suffix not in channels:
                        ch_key = method_suffix
                    else:
                        suffix = 2
                        while f"{base_key}_{suffix}" in channels:
                            suffix += 1
                        ch_key = f"{base_key}_{suffix}"

                ch_entry = {
                    "address": normalized_addr,
                    "description": "",
                    "bindings": bindings,
                    "messages": {
                        (action if action in messages else next(iter(messages), "default")): messages[
                            action if action in messages else next(iter(messages), "default")
                        ]
                        for action in new_actions
                    },
                }
                if parameters:
                    ch_entry["parameters"] = parameters
                channels[ch_key] = ch_entry
                channel_by_identity[identity] = ch_key

            escaped_ch = _escape_json_pointer_fragment_token(ch_key)
            for action in new_actions:
                op_name = f"{action}_{ch_key}"
                if op_name in operations:
                    suffix = 2
                    while f"{op_name}_{suffix}" in operations:
                        suffix += 1
                    op_name = f"{op_name}_{suffix}"
                msg_key = action if action in messages else next(iter(messages), "default")
                operations[op_name] = {
                    "action": action,
                    "channel": {"$ref": f"#/channels/{escaped_ch}"},
                    "messages": [
                        {"$ref": f"#/channels/{escaped_ch}/messages/{_escape_json_pointer_fragment_token(msg_key)}"}
                    ],
                }
                covered_ops[(normalized_addr, method, protocol, action)] = (
                    ch_key,
                    messages[msg_key].get("payload") if msg_key in messages else None,
                )

        return normalize_asyncapi_document(doc)

    def generate_json(
        self,
        routes: Sequence[RouteMetadata],
        *,
        app: Any = None,
        title: str = "Vertebra Realtime API",
        version: str = "1.0.0",
    ) -> str:
        """Render the normalized AsyncAPI 3.1.0 document as formatted JSON."""
        return format_json(self.generate(routes, app=app, title=title, version=version), indent=2)


def normalize_asyncapi_document(document: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize AsyncAPI 3.1.0 channel keys, protocol bindings, and RFC 6901 ``$ref`` pointers."""
    doc: dict[str, Any] = copy.deepcopy(dict(document))
    doc.setdefault("asyncapi", "3.1.0")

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

        normalized_channels.update(sorted(allocated_entries, key=lambda item: item[0]))
    doc["channels"] = normalized_channels

    raw_operations = doc.get("operations")
    normalized_ops: dict[str, Any] = {}
    if isinstance(raw_operations, Mapping):
        for op_name in sorted(raw_operations):
            normalized_ops[str(op_name)] = _rewrite_refs_recursive(raw_operations[op_name], key_map)
    doc["operations"] = normalized_ops

    return doc


def extract_ws_server_url(asyncapi_schema: Mapping[str, Any] | None) -> str:
    """Extract the primary WebSocket base URL from an AsyncAPI 3.1.0 schema, or return ``""``."""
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
    """Render self-contained typed ``channels.ts`` helpers from an AsyncAPI 3.1.0 schema."""
    normalized = normalize_asyncapi_document(asyncapi_schema)
    ws_server_url = extract_ws_server_url(normalized)
    raw_channels = normalized.get("channels")
    channels_map: Mapping[str, Any] = raw_channels if isinstance(raw_channels, Mapping) else {}
    raw_operations = normalized.get("operations")
    operations_map: Mapping[str, Any] = raw_operations if isinstance(raw_operations, Mapping) else {}

    sorted_names = sorted(channels_map.keys())
    ts_ctx = _AsyncAPITsContext(normalized)
    resolved_messages: dict[str, tuple[str, str]] = {}
    for ch_name in sorted_names:
        ch = channels_map[ch_name] if isinstance(channels_map[ch_name], Mapping) else {}
        resolved_messages[ch_name] = _resolve_channel_message_types(
            ch_name,
            ch,
            operations=operations_map,
            ctx=ts_ctx,
        )

    lines: list[str] = [
        "// Auto-generated AsyncAPI typed channels",
        f"export const WS_SERVER_URL = {encode_json(ws_server_url)};",
        "",
    ]

    if ts_ctx.declarations:
        for decl in ts_ctx.declarations:
            lines.append(decl)
            lines.append("")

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
            recv_ts, send_ts = resolved_messages[ch_name]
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
    r"|\*([A-Za-z_][A-Za-z0-9_]*)(?=/|$)"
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
    "type ChannelArgs<K extends ChannelName> = keyof ChannelParams[K] extends never",
    "  ? [params?: ChannelParams[K], options?: ChannelUrlOptions]",
    "  : [params: ChannelParams[K], options?: ChannelUrlOptions];",
    "",
    "export type WsChannelName = {",
    '  [K in ChannelName]: (typeof channels)[K]["protocol"] extends "ws" ? K : never;',
    "}[ChannelName];",
    "",
    "export type SseChannelName = {",
    '  [K in ChannelName]: (typeof channels)[K]["protocol"] extends "http" ? K : never;',
    "}[ChannelName];",
    "",
    "export interface ConnectWsOptions extends ChannelUrlOptions {",
    "  readonly protocols?: string | string[];",
    "  readonly parse?: (raw: string) => unknown;",
    "}",
    "",
    "export interface TypedWebSocketHandle<K extends WsChannelName> {",
    "  readonly url: string;",
    "  readonly socket: WebSocket;",
    '  send(data: ChannelMessages[K]["send"]): void;',
    '  onMessage(listener: (message: ChannelMessages[K]["receive"], event: MessageEvent) => void): () => void;',
    "  close(code?: number, reason?: string): void;",
    "}",
    "",
    "export interface ConnectSseOptions extends ChannelUrlOptions {",
    "  readonly withCredentials?: boolean;",
    "  readonly event?: string;",
    "  readonly parse?: (raw: string) => unknown;",
    "}",
    "",
    "export interface TypedSseHandle<K extends SseChannelName> {",
    "  readonly url: string;",
    "  readonly source: EventSource;",
    '  onMessage(listener: (message: ChannelMessages[K]["receive"], event: MessageEvent) => void): () => void;',
    "  close(): void;",
    "}",
    "",
    "type WsChannelArgs<K extends WsChannelName> = keyof ChannelParams[K] extends never",
    "  ? [params?: ChannelParams[K], options?: ConnectWsOptions]",
    "  : [params: ChannelParams[K], options?: ConnectWsOptions];",
    "",
    "type SseChannelArgs<K extends SseChannelName> = keyof ChannelParams[K] extends never",
    "  ? [params?: ChannelParams[K], options?: ConnectSseOptions]",
    "  : [params: ChannelParams[K], options?: ConnectSseOptions];",
    "",
    "const CHANNEL_PARAM_PATTERN = /\\{(\\*?)([A-Za-z_][A-Za-z0-9_]*)(?::([A-Za-z0-9_]+))?\\}|<([A-Za-z0-9_]+:)?([A-Za-z_][A-Za-z0-9_]*)>|:([A-Za-z_][A-Za-z0-9_]*)(?=\\/|$)|\\*([A-Za-z_][A-Za-z0-9_]*)(?=\\/|$)/g;",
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
    "  return template.replace(",
    "    CHANNEL_PARAM_PATTERN,",
    "    (",
    "      match: string,",
    "      star: string | undefined,",
    "      curlyName: string | undefined,",
    "      curlyType: string | undefined,",
    "      angleType: string | undefined,",
    "      angleName: string | undefined,",
    "      colonName: string | undefined,",
    "      bareStarName: string | undefined,",
    "      offset: number,",
    "      full: string,",
    "    ): string => {",
    '      if ((colonName || bareStarName) && offset > 0 && full[offset - 1] !== "/") {',
    "        return match;",
    "      }",
    '      const paramName = curlyName ?? angleName ?? colonName ?? bareStarName ?? "";',
    "      if (!params || !Object.hasOwn(params, paramName)) {",
    '        throw new Error(`Missing required channel parameter "${paramName}" for "${template}"`);',
    "      }",
    "      const rawValue = params[paramName];",
    "      if (rawValue === undefined || rawValue === null) {",
    '        throw new Error(`Missing required channel parameter "${paramName}" for "${template}"`);',
    "      }",
    "      const raw = String(rawValue);",
    '      const isCatchAll = star === "*" || Boolean(bareStarName) || curlyType === "path" || angleType === "path:";',
    "      if (isCatchAll) {",
    "        if (raw.length === 0) {",
    '          throw new Error(`Invalid channel parameter "${paramName}": empty value is not allowed`);',
    "        }",
    "        const segments: string[] = [];",
    '        for (const segment of raw.split("/")) {',
    "          if (segment.length === 0) {",
    '            throw new Error(`Invalid channel parameter "${paramName}": empty segment is not allowed`);',
    "          }",
    "          const decoded = decodeChannelSegment(segment);",
    "          if (",
    '            segment === "." ||',
    '            segment === ".." ||',
    '            decoded === "." ||',
    '            decoded === ".." ||',
    '            decoded.includes("/") ||',
    '            segment.includes("\\\\") ||',
    '            segment.includes("\\0") ||',
    '            decoded.includes("\\\\") ||',
    '            decoded.includes("\\0")',
    "          ) {",
    '            throw new Error(`Invalid channel parameter "${paramName}": "${raw}"`);',
    "          }",
    "          segments.push(encodeURIComponent(segment));",
    "        }",
    '        return segments.join("/");',
    "      }",
    "      const decoded = decodeChannelSegment(raw);",
    "      if (",
    "        raw.length === 0 ||",
    '        raw === "." ||',
    '        raw === ".." ||',
    '        decoded === "." ||',
    '        decoded === ".." ||',
    '        raw.includes("/") ||',
    '        decoded.includes("/") ||',
    '        raw.includes("\\\\") ||',
    '        raw.includes("\\0") ||',
    '        decoded.includes("\\\\") ||',
    '        decoded.includes("\\0")',
    "      ) {",
    '        throw new Error(`Invalid channel parameter "${paramName}": "${raw}"`);',
    "      }",
    "      return encodeURIComponent(raw);",
    "    },",
    "  );",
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
    "function defaultParseMessage(raw: string): unknown {",
    "  try {",
    "    return JSON.parse(raw);",
    "  } catch {",
    "    return raw;",
    "  }",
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
    "export function connectWs<K extends WsChannelName>(name: K, ...args: WsChannelArgs<K>): TypedWebSocketHandle<K> {",
    "  const [params, options] = args;",
    "  const url = resolveChannelUrl(",
    "    name,",
    "    params as Readonly<Record<string, string | number | boolean>> | undefined,",
    "    options,",
    "  );",
    "  const socket = options?.protocols !== undefined ? new WebSocket(url, options.protocols) : new WebSocket(url);",
    "  const parse = options?.parse ?? defaultParseMessage;",
    "  return {",
    "    url,",
    "    socket,",
    '    send(data: ChannelMessages[K]["send"]): void {',
    '      socket.send(typeof data === "string" ? data : JSON.stringify(data));',
    "    },",
    '    onMessage(listener: (message: ChannelMessages[K]["receive"], event: MessageEvent) => void): () => void {',
    "      const handler = (event: MessageEvent): void => {",
    '        const decoded = typeof event.data === "string" ? parse(event.data) : event.data;',
    '        listener(decoded as ChannelMessages[K]["receive"], event);',
    "      };",
    '      socket.addEventListener("message", handler);',
    '      return () => socket.removeEventListener("message", handler);',
    "    },",
    "    close(code?: number, reason?: string): void {",
    "      socket.close(code, reason);",
    "    },",
    "  };",
    "}",
    "",
    "export function connectSse<K extends SseChannelName>(name: K, ...args: SseChannelArgs<K>): TypedSseHandle<K> {",
    "  const [params, options] = args;",
    "  const url = resolveChannelUrl(",
    "    name,",
    "    params as Readonly<Record<string, string | number | boolean>> | undefined,",
    "    options,",
    "  );",
    "  const init: EventSourceInit | undefined =",
    "    options?.withCredentials !== undefined ? { withCredentials: options.withCredentials } : undefined;",
    "  const source = new EventSource(url, init);",
    "  const parse = options?.parse ?? defaultParseMessage;",
    '  const eventName = options?.event ?? "message";',
    "  return {",
    "    url,",
    "    source,",
    '    onMessage(listener: (message: ChannelMessages[K]["receive"], event: MessageEvent) => void): () => void {',
    "      const handler = (event: Event): void => {",
    "        const msgEvent = event as MessageEvent;",
    '        const decoded = typeof msgEvent.data === "string" ? parse(msgEvent.data) : msgEvent.data;',
    '        listener(decoded as ChannelMessages[K]["receive"], msgEvent);',
    "      };",
    "      source.addEventListener(eventName, handler);",
    "      return () => source.removeEventListener(eventName, handler);",
    "    },",
    "    close(): void {",
    "      source.close();",
    "    },",
    "  };",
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
    "    connectWs<K extends WsChannelName>(name: K, ...args: WsChannelArgs<K>): TypedWebSocketHandle<K> {",
    "      const [params, callOptions] = args;",
    "      const merged = mergeOptions(callOptions) as ConnectWsOptions | undefined;",
    "      return connectWs(name, ...([params, merged] as WsChannelArgs<K>));",
    "    },",
    "    connectSse<K extends SseChannelName>(name: K, ...args: SseChannelArgs<K>): TypedSseHandle<K> {",
    "      const [params, callOptions] = args;",
    "      const merged = mergeOptions(callOptions) as ConnectSseOptions | undefined;",
    "      return connectSse(name, ...([params, merged] as SseChannelArgs<K>));",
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


def _escape_json_pointer_fragment_token(token: str) -> str:
    """Escape an RFC 6901 JSON Pointer token and percent-encode URI fragment delimiters."""
    return quote(_escape_json_pointer_token(token), safe="-._~!$&'()*+,;=:@")


def _unescape_json_pointer_token(token: str) -> str:
    """Decode RFC 6901 JSON Pointer escape sequences ``~1`` and ``~0``."""
    return token.replace("~1", "/").replace("~0", "~")


def _is_json_schema_format(schema_format: str) -> bool:
    """Return True when a MultiFormatSchema ``schemaFormat`` carries a JSON Schema payload."""
    lowered = schema_format.strip().lower()
    return any(token in lowered for token in ("schema+json", "asyncapi", "openapi", "json-schema"))


def _unwrap_multi_format_payload(payload: Any) -> Any:
    """Unwrap an AsyncAPI ``MultiFormatSchema`` message payload when it uses a JSON Schema format."""
    if isinstance(payload, Mapping) and "schemaFormat" in payload and "schema" in payload:
        fmt = payload.get("schemaFormat")
        if not isinstance(fmt, str) or not _is_json_schema_format(fmt):
            return None
        return payload.get("schema")
    return payload


def _is_sse_media_type(media_type: str | None) -> bool:
    """Return True when ``media_type`` specifies ``text/event-stream`` (ignoring parameters)."""
    if not isinstance(media_type, str):
        return False
    return media_type.split(";", 1)[0].strip().lower() == "text/event-stream"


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
    """Rewrite a ``#/channels/...`` URI-fragment RFC 6901 JSON Pointer using ``key_map``."""
    prefix = "#/channels/"
    if not ref.startswith(prefix):
        return ref
    rest = ref[len(prefix) :]
    token, sep, suffix = rest.partition("/")
    unescaped = _unescape_json_pointer_token(unquote(token))
    if unescaped in key_map:
        new_token = _escape_json_pointer_fragment_token(key_map[unescaped])
        return f"{prefix}{new_token}{sep}{suffix}"
    unquoted_rest = unquote(rest)
    for old_key in sorted(key_map, key=len, reverse=True):
        for candidate in (rest, unquoted_rest):
            if candidate == old_key:
                return f"{prefix}{_escape_json_pointer_fragment_token(key_map[old_key])}"
            if candidate.startswith(f"{old_key}/"):
                tail = candidate[len(old_key) :]
                return f"{prefix}{_escape_json_pointer_fragment_token(key_map[old_key])}{tail}"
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
    """Extract an AsyncAPI 3.1.0 spec dictionary from ``AsyncAPIPlugin`` attached to ``app``."""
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


def _index_existing_asyncapi(
    doc: Mapping[str, Any],
) -> tuple[dict[tuple[str, str, str], str], dict[tuple[str, str, str, str], tuple[str, Any]]]:
    """Index existing AsyncAPI channels and operations by ``(address, method, protocol[, action])``."""
    channels = doc.get("channels")
    operations = doc.get("operations")
    channel_by_identity: dict[tuple[str, str, str], str] = {}
    covered_ops: dict[tuple[str, str, str, str], tuple[str, Any]] = {}
    channel_identities: dict[str, tuple[str, str, str]] = {}

    if not isinstance(channels, Mapping):
        return channel_by_identity, covered_ops

    for ch_key, ch_val in channels.items():
        if not isinstance(ch_val, Mapping):
            continue
        addr = ch_val.get("address")
        if not isinstance(addr, str) or not addr:
            continue
        norm_addr = _normalize_address_template(addr)
        norm_bindings = _normalize_bindings(ch_val.get("bindings"), ch_val.get("protocol"))
        proto = "ws" if "ws" in norm_bindings else ("http" if "http" in norm_bindings else "ws")
        method = _channel_http_method(norm_bindings, proto)
        identity = (norm_addr, method, proto)
        channel_by_identity[identity] = str(ch_key)
        channel_identities[str(ch_key)] = identity

    ops_seen_for_channel: set[str] = set()
    if isinstance(operations, Mapping):
        for op in operations.values():
            if not isinstance(op, Mapping):
                continue
            action = str(op.get("action", "")).strip().lower()
            if action not in {"send", "receive"}:
                continue
            ch_ref_obj = op.get("channel")
            if not isinstance(ch_ref_obj, Mapping):
                continue
            ch_ref = ch_ref_obj.get("$ref")
            if not isinstance(ch_ref, str) or not ch_ref.startswith("#/channels/"):
                continue
            ch_key = _resolve_channel_key_from_ref(ch_ref, channels)
            if ch_key is None or ch_key not in channel_identities:
                continue
            ops_seen_for_channel.add(ch_key)
            identity = channel_identities[ch_key]
            payload = _extract_operation_first_payload(op, doc, ch_key)
            covered_ops[(*identity, action)] = (ch_key, payload)

    for ch_key, identity in channel_identities.items():
        if ch_key in ops_seen_for_channel:
            continue
        ch_val = channels.get(ch_key)
        if not isinstance(ch_val, Mapping):
            continue
        msgs = ch_val.get("messages")
        if not isinstance(msgs, Mapping):
            continue
        for action in ("receive", "send"):
            if action in msgs:
                msg_entry = msgs[action]
                payload = msg_entry.get("payload") if isinstance(msg_entry, Mapping) else None
                covered_ops.setdefault((*identity, action), (ch_key, payload))

    return channel_by_identity, covered_ops


def _channel_http_method(normalized_bindings: Mapping[str, Any], protocol: str) -> str:
    """Resolve the canonical method name for an AsyncAPI channel."""
    if protocol == "ws":
        return "WEBSOCKET"
    http_binding = normalized_bindings.get("http")
    if isinstance(http_binding, Mapping):
        raw_method = http_binding.get("method")
        if isinstance(raw_method, str) and raw_method.strip():
            return raw_method.strip().upper()
    return "GET"


def _resolve_channel_key_from_ref(ref: str, channels: Mapping[str, Any]) -> str | None:
    """Resolve a ``#/channels/...`` pointer to an existing channel key."""
    prefix = "#/channels/"
    if not ref.startswith(prefix):
        return None
    rest = ref[len(prefix) :]
    token = rest.partition("/")[0]
    unescaped = _unescape_json_pointer_token(unquote(token))
    if unescaped in channels:
        return unescaped
    for key in sorted(channels, key=len, reverse=True):
        key_str = str(key)
        if rest == key_str or rest.startswith(f"{key_str}/"):
            return key_str
    return None


def _extract_operation_first_payload(op: Mapping[str, Any], doc: Mapping[str, Any], ch_key: str) -> Any:
    """Extract the first message payload referenced by an AsyncAPI operation."""
    op_msgs = op.get("messages")
    if not isinstance(op_msgs, list) or not op_msgs:
        return None
    first = op_msgs[0]
    if not isinstance(first, Mapping):
        return None
    ref = first.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/"):
        target = _try_resolve_local_pointer(doc, ref)
        if isinstance(target, Mapping):
            return _unwrap_multi_format_payload(target.get("payload"))
    channels = doc.get("channels")
    if isinstance(channels, Mapping) and isinstance(channels.get(ch_key), Mapping):
        msgs = channels[ch_key].get("messages")
        if isinstance(msgs, Mapping):
            action = str(op.get("action", "")).strip().lower()
            entry = msgs.get(action)
            if isinstance(entry, Mapping):
                return _unwrap_multi_format_payload(entry.get("payload"))
    return None


def _resolve_schema_for_compat(schema: Any, doc: Mapping[str, Any], seen: frozenset[str] = frozenset()) -> Any:
    """Resolve local ``$ref`` pointers in a JSON Schema for structural compatibility comparison."""
    if not isinstance(schema, Mapping):
        return schema
    ref = schema.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/") and ref not in seen:
        target = _try_resolve_local_pointer(doc, ref)
        if isinstance(target, Mapping):
            return _resolve_schema_for_compat(target, doc, seen | {ref})
    return {k: _resolve_schema_for_compat(v, doc, seen) for k, v in schema.items()}


def _payloads_compatible(existing: Any, discovered: Any, doc: Mapping[str, Any]) -> bool:
    """Return True when two AsyncAPI payload schemas are compatible for deduplication."""
    if existing is None or discovered is None:
        return True
    if existing == discovered:
        return True
    generic_schemas: tuple[dict[str, Any], ...] = ({}, {"type": "object"})
    if existing in generic_schemas or discovered in generic_schemas:
        return True
    resolved_existing = _resolve_schema_for_compat(existing, doc)
    resolved_discovered = _resolve_schema_for_compat(discovered, doc)
    if resolved_existing == resolved_discovered:
        return True
    if (
        isinstance(resolved_existing, Mapping)
        and isinstance(resolved_discovered, Mapping)
        and resolved_existing.get("type") == resolved_discovered.get("type") == "object"
    ):
        ex_props = resolved_existing.get("properties")
        di_props = resolved_discovered.get("properties")
        if isinstance(ex_props, Mapping) and isinstance(di_props, Mapping) and set(ex_props) == set(di_props):
            return all(
                _resolve_schema_for_compat(ex_props[k], doc).get("type")
                == _resolve_schema_for_compat(di_props[k], doc).get("type")
                for k in ex_props
            )
    return False


_SSE_RESPONSE_TYPE_NAMES: frozenset[str] = frozenset({"ServerSentEvent", "EventSourceResponse"})


def _extract_sse_stream_item(route: RouteMetadata) -> TypeNode | None:
    """Return the streamed item ``TypeNode`` when ``route`` represents an SSE streaming endpoint."""
    cursor = route.return_type
    while isinstance(cursor, AnnotatedType):
        cursor = cursor.base
    if isinstance(cursor, StreamType):
        return cursor.item
    handler = route.handler_fn
    if callable(handler):
        try:
            hints = typing.get_type_hints(handler, include_extras=True)
        except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
            hints = getattr(handler, "__annotations__", {}) or {}
        raw_return = hints.get("return")
        if raw_return is None:
            try:
                raw_return = inspect.signature(handler).return_annotation
            except (TypeError, ValueError):
                raw_return = None
        while typing.get_origin(raw_return) is typing.Annotated:
            ann_args = typing.get_args(raw_return)
            raw_return = ann_args[0] if ann_args else None
        origin = typing.get_origin(raw_return)
        if origin in {
            AsyncIterator,
            AsyncIterable,
            AsyncGenerator,
            typing.AsyncIterator,
            typing.AsyncIterable,
            typing.AsyncGenerator,
        }:
            args = typing.get_args(raw_return)
            item_ann = args[0] if args else Any
            return TypeExtractor().from_hint(item_ann)
        if (
            getattr(raw_return, "__name__", "") in _SSE_RESPONSE_TYPE_NAMES
            or getattr(origin, "__name__", "") in _SSE_RESPONSE_TYPE_NAMES
            or _is_sse_type_name_string(raw_return)
        ):
            args = typing.get_args(raw_return)
            if args:
                return TypeExtractor().from_hint(args[0])
            return UnknownType()
    if _is_sse_media_type(route.media_type):
        if isinstance(cursor, UnknownType) or (isinstance(cursor, PrimitiveType) and cursor.kind == "null"):
            return UnknownType()
        return cursor
    return None


def _is_sse_type_name_string(annotation: Any) -> bool:
    """Return True when a stringified return annotation names ``ServerSentEvent`` or ``EventSourceResponse``."""
    if not isinstance(annotation, str):
        return False
    base = annotation.strip().split("[", 1)[0].strip().rsplit(".", 1)[-1]
    return base in _SSE_RESPONSE_TYPE_NAMES


def _normalize_address_template(path: str) -> str:
    """Normalize route path parameters into AsyncAPI ``{param}`` or ``{*param}`` placeholder syntax."""

    def _replace(match: re.Match[str]) -> str:
        star = match.group(1)
        curly_name = match.group(2)
        curly_type = match.group(3)
        angle_type = match.group(4)
        angle_name = match.group(5)
        colon_name = match.group(6)
        bare_star_name = match.group(7)
        if curly_name:
            if star == "*" or curly_type == "path":
                return f"{{*{curly_name}}}"
            return f"{{{curly_name}}}"
        if colon_name:
            if match.start() > 0 and path[match.start() - 1] != "/":
                return match.group(0)
            return f"{{{colon_name}}}"
        if bare_star_name:
            if match.start() > 0 and path[match.start() - 1] != "/":
                return match.group(0)
            return f"{{*{bare_star_name}}}"
        if angle_name:
            if angle_type == "path:":
                return f"{{*{angle_name}}}"
            return f"{{{angle_name}}}"
        return match.group(0)

    return _ADDRESS_PARAM_RE.sub(_replace, path)


def _extract_channel_path_params(path: str) -> list[tuple[str, str]]:
    """Extract ordered ``(name, ts_type)`` pairs from brace, typed, colon, angle, and star path placeholders."""
    params: list[tuple[str, str]] = []
    seen: set[str] = set()
    for match in _ADDRESS_PARAM_RE.finditer(path):
        curly_name = match.group(2)
        curly_type = match.group(3)
        angle_type = match.group(4)
        angle_name = match.group(5)
        colon_name = match.group(6)
        bare_star_name = match.group(7)

        if colon_name and match.start() > 0 and path[match.start() - 1] != "/":
            continue
        if bare_star_name and match.start() > 0 and path[match.start() - 1] != "/":
            continue

        name = curly_name or angle_name or colon_name or bare_star_name
        if not name or name in seen:
            continue
        seen.add(name)

        raw_type = (curly_type or (angle_type[:-1] if angle_type else "") or "").lower()
        if raw_type in {"int", "integer", "float", "number", "decimal"}:
            ts_type = "number"
        elif raw_type in {"bool", "boolean"}:
            ts_type = "boolean"
        else:
            ts_type = "string"
        params.append((name, ts_type))
    return params


def _build_route_parameters(route: RouteMetadata, schema_gen: OpenAPIGenerator) -> dict[str, dict[str, Any]]:
    """Build AsyncAPI channel parameter specs reusing ``visible_parameters`` and path placeholders."""
    params: dict[str, dict[str, Any]] = {}
    visible_path_params = {res.external_name: res for res in visible_parameters(route) if res.location == "path"}

    for param_name, ts_type in _extract_channel_path_params(route.path):
        res = visible_path_params.get(param_name)
        if res is not None:
            schema = schema_gen._apply_constraints(schema_gen._type_to_schema(res.base_type), res.constraints)
        else:
            json_type = "number" if ts_type == "number" else ("boolean" if ts_type == "boolean" else "string")
            schema = {"type": json_type}
        params[param_name] = {
            "description": f"Path parameter {param_name}",
            "schema": schema,
        }
    return params


def _build_ws_messages_and_actions(
    route: RouteMetadata,
    schema_gen: OpenAPIGenerator,
) -> tuple[dict[str, Any], tuple[str, ...]]:
    """Build AsyncAPI WebSocket messages and server-perspective actions without inventing absent directions."""
    messages: dict[str, Any] = {}
    actions: list[str] = []
    if route.receive_schema is not None and not isinstance(route.receive_schema, UnknownType):
        messages["receive"] = {"payload": schema_gen._type_to_schema(route.receive_schema)}
        actions.append("receive")
    if route.send_schema is not None and not isinstance(route.send_schema, UnknownType):
        messages["send"] = {"payload": schema_gen._type_to_schema(route.send_schema)}
        actions.append("send")
    if not messages:
        messages["default"] = {"payload": {"type": "object"}}
        return messages, ("receive", "send")
    return messages, tuple(actions)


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
    path_params = _extract_channel_path_params(address)
    raw_params = channel.get("parameters")
    params_meta: Mapping[str, Any] = raw_params if isinstance(raw_params, Mapping) else {}

    ordered_params: dict[str, str] = {}
    for name, fallback_ts in path_params:
        ordered_params[name] = _channel_param_ts_type(params_meta.get(name), fallback_ts)
    for name in sorted(params_meta):
        if name not in ordered_params:
            ordered_params[name] = _channel_param_ts_type(params_meta.get(name), "string")

    if not ordered_params:
        return "Record<never, never>"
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


def _decode_json_pointer(ref: str) -> list[str]:
    """Decode an RFC 6901 local JSON Pointer string into unescaped path tokens."""
    if not ref.startswith("#/"):
        msg = f"Unsupported external or non-local AsyncAPI $ref: {ref!r}"
        raise ValueError(msg)
    raw_tokens = ref[2:].split("/")
    return [_unescape_json_pointer_token(unquote(tok)) for tok in raw_tokens]


def _resolve_local_pointer(root: Mapping[str, Any], ref: str) -> Any:
    """Resolve an RFC 6901 local JSON Pointer against ``root``, raising ``ValueError`` if missing or external."""
    tokens = _decode_json_pointer(ref)
    current: Any = root
    for token in tokens:
        if isinstance(current, Mapping) and token in current:
            current = current[token]
        elif isinstance(current, list) and token.isdigit() and int(token) < len(current):
            current = current[int(token)]
        else:
            msg = f"Unresolved local AsyncAPI $ref: {ref!r}"
            raise ValueError(msg)
    return current


def _try_resolve_local_pointer(root: Mapping[str, Any], ref: str) -> Any:
    """Resolve an RFC 6901 local JSON Pointer against ``root``, returning ``None`` when absent."""
    try:
        return _resolve_local_pointer(root, ref)
    except ValueError:
        return None


class _AsyncAPITsContext:
    """Tracks resolved local JSON Pointers and named TypeScript declarations during ``channels.ts`` rendering."""

    __slots__ = ("_declarations", "_declared_names", "_doc", "_ref_to_ts_name", "_reserved_names")

    def __init__(self, doc: Mapping[str, Any]) -> None:
        self._doc = doc
        self._ref_to_ts_name: dict[str, str] = {}
        self._declared_names: set[str] = set()
        self._reserved_names: set[str] = {
            "WS_SERVER_URL",
            "channels",
            "ChannelName",
            "WsChannelName",
            "SseChannelName",
            "ChannelParams",
            "ChannelMessages",
            "ChannelUrlOptions",
            "ConnectWsOptions",
            "ConnectSseOptions",
            "TypedWebSocketHandle",
            "TypedSseHandle",
            "ChannelArgs",
            "WsChannelArgs",
            "SseChannelArgs",
            "defaultParseMessage",
            "channelUrl",
            "connectWs",
            "connectSse",
            "createTypedChannels",
        }
        self._declarations: list[str] = []

    @property
    def declarations(self) -> list[str]:
        """Return emitted named TypeScript declarations in deterministic order."""
        return self._declarations

    def resolve_pointer(self, ref: str, *, local_root: Mapping[str, Any] | None = None) -> Any:
        """Resolve a local JSON Pointer against ``local_root`` (for ``$defs``) or the document root."""
        if not ref.startswith("#/"):
            msg = f"Unsupported external or non-local AsyncAPI $ref: {ref!r}"
            raise ValueError(msg)
        if local_root is not None and ref.startswith(("#/$defs/", "#/definitions/")):
            found = _try_resolve_local_pointer(local_root, ref)
            if found is not None:
                return found
        return _resolve_local_pointer(self._doc, ref)

    def render_named_ref(
        self,
        ref: str,
        *,
        local_root: Mapping[str, Any] | None = None,
    ) -> str:
        """Resolve a schema ``$ref`` and hoist named declarations to preserve recursive references."""
        tokens = _decode_json_pointer(ref)
        target = self.resolve_pointer(ref, local_root=local_root)
        if isinstance(target, bool):
            return "unknown" if target else "never"
        if not isinstance(target, Mapping):
            msg = f"AsyncAPI $ref {ref!r} does not point to a schema object"
            raise ValueError(msg)

        canonical_key = (
            f"local:{id(local_root)}:{ref}"
            if local_root is not None and ref.startswith(("#/$defs/", "#/definitions/"))
            else ref
        )
        if canonical_key in self._ref_to_ts_name:
            return self._ref_to_ts_name[canonical_key]

        raw_name = tokens[-1] if tokens else "Schema"
        ts_name = allocate_safe_ts_identifier(raw_name, self._reserved_names)
        self._ref_to_ts_name[canonical_key] = ts_name

        body_ts = self.schema_to_ts(target, local_root=local_root)
        if ts_name not in self._declared_names:
            self._declared_names.add(ts_name)
            self._declarations.append(f"export type {ts_name} = {body_ts};")
        return ts_name

    def schema_to_ts(
        self,
        schema: Mapping[str, Any] | bool,
        *,
        local_root: Mapping[str, Any] | None = None,
    ) -> str:
        """Render a JSON Schema mapping or boolean schema into a TypeScript type expression."""
        if isinstance(schema, bool):
            return "unknown" if schema else "never"

        ref = schema.get("$ref")
        if isinstance(ref, str):
            return self.render_named_ref(ref, local_root=local_root)

        all_of = schema.get("allOf")
        if isinstance(all_of, list) and all_of:
            parts: list[str] = []
            for branch in all_of:
                if not isinstance(branch, (Mapping, bool)):
                    continue
                rendered = self.schema_to_ts(branch, local_root=local_root)
                if " | " in rendered and not (rendered.startswith("(") and rendered.endswith(")")):
                    rendered = f"({rendered})"
                parts.append(rendered)
            rest = {k: v for k, v in schema.items() if k != "allOf"}
            if rest and ("properties" in rest or "additionalProperties" in rest or "type" in rest):
                rest_ts = self.schema_to_ts(rest, local_root=local_root)
                if rest_ts != "unknown":
                    parts.append(f"({rest_ts})" if " | " in rest_ts else rest_ts)
            return " & ".join(parts) if parts else "unknown"

        if "const" in schema:
            return encode_json(schema["const"])

        enum_values = schema.get("enum")
        if isinstance(enum_values, list) and enum_values:
            return " | ".join(encode_json(v) for v in enum_values)

        for union_key in ("anyOf", "oneOf"):
            variants = schema.get(union_key)
            if isinstance(variants, list) and variants:
                parts = [
                    self.schema_to_ts(v, local_root=local_root) for v in variants if isinstance(v, (Mapping, bool))
                ]
                return " | ".join(parts) if parts else "unknown"

        schema_type = schema.get("type")
        if isinstance(schema_type, list):
            parts = [self.schema_to_ts({**schema, "type": t}, local_root=local_root) for t in schema_type]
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
                    self.schema_to_ts(item, local_root=local_root)
                    for item in prefix_items
                    if isinstance(item, (Mapping, bool))
                ]
                return f"[{', '.join(items_ts)}]"
            items = schema.get("items")
            if isinstance(items, list):
                items_ts = [
                    self.schema_to_ts(item, local_root=local_root)
                    for item in items
                    if isinstance(item, (Mapping, bool))
                ]
                return f"[{', '.join(items_ts)}]"
            item_ts = (
                self.schema_to_ts(items, local_root=local_root) if isinstance(items, (Mapping, bool)) else "unknown"
            )
            return f"({item_ts})[]" if " | " in item_ts or " & " in item_ts else f"{item_ts}[]"
        if schema_type == "object" or "properties" in schema:
            props = schema.get("properties")
            if isinstance(props, Mapping) and props:
                raw_req = schema.get("required")
                req_set = set(raw_req) if isinstance(raw_req, (list, tuple, set)) else set()
                fields: list[str] = []
                for prop_name in sorted(props, key=str):
                    prop_schema = props[prop_name]
                    prop_ts = (
                        self.schema_to_ts(prop_schema, local_root=local_root)
                        if isinstance(prop_schema, (Mapping, bool))
                        else "unknown"
                    )
                    key_str = str(prop_name)
                    key_repr = key_str if key_str.isidentifier() else encode_json(key_str)
                    opt_mark = "" if key_str in req_set else "?"
                    fields.append(f"readonly {key_repr}{opt_mark}: {prop_ts};")
                return f"{{ {' '.join(fields)} }}"
            add_props = schema.get("additionalProperties")
            if isinstance(add_props, Mapping):
                val_ts = self.schema_to_ts(add_props, local_root=local_root)
                return f"Record<string, {val_ts}>"
            if add_props is False:
                return "Record<never, never>"
            return "Record<string, unknown>"
        return "unknown"


def _ref_matches_channel(ref: str, ch_name: str, exact_ref: str) -> bool:
    """Return True when an AsyncAPI channel ``$ref`` resolves to ``ch_name``."""
    if ref == exact_ref:
        return True
    if not ref.startswith("#/"):
        return False
    tokens = _decode_json_pointer(ref)
    return len(tokens) == 2 and tokens[0] == "channels" and tokens[1] == ch_name


def _resolve_op_messages(raw_messages: Any, ctx: _AsyncAPITsContext) -> list[Any]:
    """Resolve message references or inline message objects declared on an operation or reply."""
    if not isinstance(raw_messages, list):
        return []
    resolved: list[Any] = []
    for item in raw_messages:
        if not isinstance(item, Mapping):
            continue
        ref = item.get("$ref")
        resolved.append(ctx.resolve_pointer(ref) if isinstance(ref, str) else item)
    return resolved


def _resolve_channel_message_types(
    ch_name: str,
    channel: Mapping[str, Any],
    *,
    operations: Mapping[str, Any],
    ctx: _AsyncAPITsContext,
) -> tuple[str, str]:
    """Resolve client-perspective ``(receive_ts, send_ts)`` TypeScript payload types for an AsyncAPI channel."""
    raw_messages = channel.get("messages")
    messages_map: Mapping[str, Any] = raw_messages if isinstance(raw_messages, Mapping) else {}
    protocol = _channel_protocol(channel)

    server_send_msgs: list[Any] = []
    server_receive_msgs: list[Any] = []
    has_channel_ops = False
    ch_ref = f"#/channels/{_escape_json_pointer_fragment_token(ch_name)}"

    for op in operations.values():
        if not isinstance(op, Mapping):
            continue
        action = str(op.get("action", "")).lower()
        op_channel = op.get("channel")
        op_ch_ref = op_channel.get("$ref") if isinstance(op_channel, Mapping) else None
        if isinstance(op_ch_ref, str) and _ref_matches_channel(op_ch_ref, ch_name, ch_ref):
            has_channel_ops = True
            msgs = _resolve_op_messages(op.get("messages"), ctx)
            if action == "send":
                server_send_msgs.extend(msgs)
            elif action == "receive":
                server_receive_msgs.extend(msgs)

        reply = op.get("reply")
        if isinstance(reply, Mapping) and action in {"send", "receive"}:
            reply_channel = reply.get("channel")
            reply_ch_ref = reply_channel.get("$ref") if isinstance(reply_channel, Mapping) else op_ch_ref
            if isinstance(reply_ch_ref, str) and _ref_matches_channel(reply_ch_ref, ch_name, ch_ref):
                has_channel_ops = True
                reply_msgs = _resolve_op_messages(reply.get("messages"), ctx)
                if action == "send":
                    server_receive_msgs.extend(reply_msgs)
                else:
                    server_send_msgs.extend(reply_msgs)

    if not has_channel_ops:
        if "send" in messages_map:
            server_send_msgs.append(messages_map["send"])
        if "receive" in messages_map and protocol != "http":
            server_receive_msgs.append(messages_map["receive"])
        if not server_send_msgs and not server_receive_msgs and "default" in messages_map:
            server_send_msgs.append(messages_map["default"])
            if protocol != "http":
                server_receive_msgs.append(messages_map["default"])

    client_receive_ts = _render_message_list(server_send_msgs, ctx=ctx)
    client_send_ts = _render_message_list(server_receive_msgs, ctx=ctx)
    return client_receive_ts, client_send_ts


def _render_message_list(messages: Sequence[Any], *, ctx: _AsyncAPITsContext) -> str:
    """Render a union of TypeScript payload types for one client direction, or ``never`` when absent."""
    if not messages:
        return "never"
    rendered: list[str] = []
    for msg_obj in messages:
        ts_expr = _message_obj_to_ts(msg_obj, ctx=ctx)
        if ts_expr not in rendered:
            rendered.append(ts_expr)
    return " | ".join(rendered) if rendered else "never"


def _message_obj_to_ts(message_obj: Any, *, ctx: _AsyncAPITsContext) -> str:
    """Convert an AsyncAPI message object (or component ref) into a TypeScript type expression."""
    if not isinstance(message_obj, Mapping):
        return "unknown"
    resolved = message_obj
    seen: set[str] = set()
    while isinstance(resolved.get("$ref"), str):
        ref = resolved["$ref"]
        if ref in seen:
            msg = f"Cyclic AsyncAPI message $ref: {ref!r}"
            raise ValueError(msg)
        seen.add(ref)
        target = ctx.resolve_pointer(ref)
        if not isinstance(target, Mapping):
            msg = f"AsyncAPI message $ref {ref!r} does not point to a message object"
            raise ValueError(msg)
        resolved = target
    payload = _unwrap_multi_format_payload(resolved.get("payload"))
    if isinstance(payload, bool):
        return "unknown" if payload else "never"
    if not isinstance(payload, Mapping) or not payload:
        return "unknown"
    return ctx.schema_to_ts(payload, local_root=payload)
