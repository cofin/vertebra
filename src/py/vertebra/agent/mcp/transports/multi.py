"""Multi-server MCP transport aggregating ``mcpServers`` configurations with fail-closed security policies."""

import asyncio
import logging
import re
import secrets
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from typing import Any, Final, Self

from vertebra.agent.core.cursor import decode_cursor, paginate_sequence
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCException
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.agent.mcp.client import (
    MCPClientError,
    MCPMode,
    MCPStreamableHttpClient,
    MCPTransport,
    RootsSpec,
    _build_listen_notifications,
    _InputHandler,
    _Observer,
    validate_mcp_server_url,
)
from vertebra.agent.mcp.client.models import sanitize_tools_list_result
from vertebra.agent.mcp.models import MCP_SESSION_PROTOCOL_VERSION
from vertebra.agent.mcp.transports._mixin import validate_mcp_log_level
from vertebra.agent.mcp.transports.memory import InMemoryMCPTransport, is_in_memory_target
from vertebra.agent.mcp.transports.stdio import StdioMCPTransport, StdioServerConfig
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.http_client import AsyncHttpClient

__all__ = (
    "MultiServerMCPTransport",
    "parse_mcp_servers_config",
)

_SERVER_NAME_RE: Final = re.compile(r"^[A-Za-z0-9._-]+$")
_HTTP_TRANSPORT_NAMES: Final[frozenset[str]] = frozenset({"http", "streamable-http", "streamable_http"})
_MAX_AGGREGATION_PAGES: Final = 1000
_MAX_PAGE_SNAPSHOTS: Final = 32
_SNAPSHOT_TOKEN_RE: Final = re.compile(r"^[0-9a-f]{16}$")

logger = logging.getLogger(__name__)


def parse_mcp_servers_config(
    config: Mapping[str, Any] | Sequence[tuple[str, Any]],
    *,
    allow_stdio: bool = False,
    allowed_hosts: Sequence[str] | None = None,
    allow_private_addresses: bool = False,
    headers: Mapping[str, str] | None = None,
    token_provider: Callable[[], str | Awaitable[str | None] | None] | None = None,
    sampling_handler: _InputHandler | None = None,
    elicitation_handler: _InputHandler | None = None,
    roots: RootsSpec | None = None,
    log_handler: _Observer | None = None,
    progress_handler: _Observer | None = None,
    on_notification: _Observer | None = None,
    max_message_bytes: int = 4_194_304,
    timeout_s: float = 30.0,
    http_client: AsyncHttpClient | None = None,
    http_transport: Callable[..., Any] | Mapping[str, Callable[..., Any]] | None = None,
) -> dict[str, MCPTransport]:
    """Parse and validate an ``{"mcpServers": {...}}`` configuration into named ``MCPTransport`` instances.

    Fail-closed policy defaults:
    - ``allow_stdio=False`` blocks any ``command``/``StdioServerConfig`` entry unless explicitly enabled.
    - ``allow_private_addresses=False`` blocks ``localhost``, ``.local``, and non-global IP URLs.
    - ``allowed_hosts`` enforces exact or wildcard-port host patterns when provided.
    - Blank, malformed, and duplicate (including whitespace/case-colliding) server names are rejected.
    """
    validated_timeout = require_positive_finite(timeout_s, "timeout_s")
    validated_max_bytes = require_positive_int(max_message_bytes, "max_message_bytes")
    entries = _extract_server_entries(config)

    resolved: dict[str, MCPTransport] = {}
    seen_lower: set[str] = set()
    for raw_name, raw_entry in entries:
        server_name = _validate_server_name(raw_name, seen_lower)
        resolved[server_name] = _build_server_transport(
            server_name,
            raw_entry,
            allow_stdio=allow_stdio,
            allowed_hosts=allowed_hosts,
            allow_private_addresses=allow_private_addresses,
            headers=headers,
            token_provider=token_provider,
            sampling_handler=sampling_handler,
            elicitation_handler=elicitation_handler,
            roots=roots,
            log_handler=log_handler,
            progress_handler=progress_handler,
            on_notification=on_notification,
            max_message_bytes=validated_max_bytes,
            timeout_s=validated_timeout,
            http_client=http_client,
            http_transport=http_transport,
        )
    return resolved


class MultiServerMCPTransport:
    """Aggregating ``MCPTransport`` routing namespaced tools, resources, and prompts across multiple MCP servers."""

    def __init__(
        self,
        config: Mapping[str, Any] | Sequence[tuple[str, Any]],
        *,
        allow_stdio: bool = False,
        allowed_hosts: Sequence[str] | None = None,
        allow_private_addresses: bool = False,
        headers: Mapping[str, str] | None = None,
        token_provider: Callable[[], str | Awaitable[str | None] | None] | None = None,
        sampling_handler: _InputHandler | None = None,
        elicitation_handler: _InputHandler | None = None,
        roots: RootsSpec | None = None,
        log_handler: _Observer | None = None,
        progress_handler: _Observer | None = None,
        on_notification: _Observer | None = None,
        max_message_bytes: int = 4_194_304,
        timeout_s: float = 30.0,
        http_client: AsyncHttpClient | None = None,
        http_transport: Callable[..., Any] | Mapping[str, Callable[..., Any]] | None = None,
        page_size: int | None = None,
    ) -> None:
        self._servers: dict[str, MCPTransport] = parse_mcp_servers_config(
            config,
            allow_stdio=allow_stdio,
            allowed_hosts=allowed_hosts,
            allow_private_addresses=allow_private_addresses,
            headers=headers,
            token_provider=token_provider,
            sampling_handler=sampling_handler,
            elicitation_handler=elicitation_handler,
            roots=roots,
            log_handler=log_handler,
            progress_handler=progress_handler,
            on_notification=on_notification,
            max_message_bytes=max_message_bytes,
            timeout_s=timeout_s,
            http_client=http_client,
            http_transport=http_transport,
        )
        self._tool_routes: dict[str, tuple[str, str]] = {}
        self._prompt_routes: dict[str, tuple[str, str]] = {}
        self._resource_routes: dict[str, tuple[str, str]] = {}
        self._raw_resource_owners: dict[str, set[str]] = {}
        self._page_size: int | None = None if page_size is None else require_positive_int(page_size, "page_size")
        self._page_snapshots: OrderedDict[tuple[str, str], tuple[int, list[dict[str, Any]]]] = OrderedDict()
        self._entered_servers: list[str] = []
        self._closed = False

    @property
    def server_names(self) -> tuple[str, ...]:
        """Return the ordered tuple of configured MCP server names."""
        return tuple(self._servers.keys())

    @property
    def servers(self) -> dict[str, MCPTransport]:
        """Return a shallow copy of the named child transport map."""
        return dict(self._servers)

    async def __aenter__(self) -> Self:
        if self._closed:
            raise MCPClientError("MultiServerMCPTransport is closed")
        try:
            for name, transport in self._servers.items():
                await transport.__aenter__()
                self._entered_servers.append(name)
        except BaseException:
            await self.aclose()
            raise
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    async def initialize(self) -> dict[str, Any]:
        """Initialize every configured child server concurrently and return aggregated capabilities."""
        self._ensure_open()
        results = await self._fan_out(lambda _name, transport: transport.initialize())
        return {
            "protocolVersion": MCP_SESSION_PROTOCOL_VERSION,
            "capabilities": {
                "tools": {"listChanged": True},
                "resources": {"subscribe": True, "listChanged": True},
                "prompts": {"listChanged": True},
            },
            "servers": results,
        }

    async def list_tools(
        self,
        cursor: str | None = None,
        *,
        include_output_schema: bool | None = None,
        page_size: int | None = None,
    ) -> dict[str, Any]:
        """Aggregate tools from all servers with ``<server_name>_<tool_name>`` namespacing."""

        async def _fetch() -> list[dict[str, Any]]:
            per_server = await self._fan_out(
                lambda _name, transport: self._collect_all_pages(transport.list_tools, "tools")
            )
            aggregated: list[dict[str, Any]] = []
            new_routes: dict[str, tuple[str, str]] = {}
            for server_name, tools in per_server.items():
                for raw_tool in tools:
                    if not isinstance(raw_tool, Mapping):
                        continue
                    orig_name = raw_tool.get("name")
                    if not isinstance(orig_name, str) or not orig_name:
                        continue
                    namespaced = f"{server_name}_{orig_name}"
                    tool_entry = dict(raw_tool)
                    tool_entry["name"] = namespaced
                    new_routes[namespaced] = (server_name, orig_name)
                    aggregated.append(tool_entry)
            self._tool_routes = new_routes
            return aggregated

        result = await self._list_aggregated("tools", cursor, page_size, _fetch)
        if include_output_schema is None:
            return result
        return sanitize_tools_list_result(result, include_output_schema=include_output_schema)

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        _meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Dispatch a namespaced ``<server_name>_<tool_name>`` call to its owning server."""
        self._ensure_open()
        server_name, original_name = self._resolve_namespaced_symbol(name, self._tool_routes, kind="tool")
        return await self._servers[server_name].call_tool(original_name, arguments, _meta)

    async def list_resources(
        self,
        cursor: str | None = None,
        *,
        page_size: int | None = None,
    ) -> dict[str, Any]:
        """Aggregate resources from all servers with lossless URI namespacing."""

        async def _fetch() -> list[dict[str, Any]]:
            per_server = await self._fan_out(
                lambda _name, transport: self._collect_all_pages(transport.list_resources, "resources")
            )
            aggregated: list[dict[str, Any]] = []
            new_routes: dict[str, tuple[str, str]] = {}
            raw_owners: dict[str, set[str]] = {}
            for server_name, resources in per_server.items():
                for raw_resource in resources:
                    if not isinstance(raw_resource, Mapping):
                        continue
                    orig_uri = raw_resource.get("uri")
                    if not isinstance(orig_uri, str) or not orig_uri:
                        continue
                    namespaced_uri = _namespace_uri(server_name, orig_uri)
                    entry = dict(raw_resource)
                    entry["uri"] = namespaced_uri
                    new_routes[namespaced_uri] = (server_name, orig_uri)
                    raw_owners.setdefault(orig_uri, set()).add(server_name)
                    aggregated.append(entry)
            self._resource_routes = new_routes
            self._raw_resource_owners = raw_owners
            return aggregated

        return await self._list_aggregated("resources", cursor, page_size, _fetch)

    async def read_resource(self, uri: str) -> dict[str, Any]:
        """Dispatch a namespaced or unambiguous resource URI read to its owning server."""
        self._ensure_open()
        server_name, original_uri = self._resolve_uri(uri)
        return await self._servers[server_name].read_resource(original_uri)

    async def list_resource_templates(
        self,
        cursor: str | None = None,
        *,
        page_size: int | None = None,
    ) -> dict[str, Any]:
        """Aggregate resource URI templates from all servers with lossless URI namespacing."""

        async def _fetch() -> list[dict[str, Any]]:
            per_server = await self._fan_out(
                lambda _name, transport: self._collect_all_pages(transport.list_resource_templates, "resourceTemplates")
            )
            aggregated: list[dict[str, Any]] = []
            for server_name, templates in per_server.items():
                for raw_template in templates:
                    if not isinstance(raw_template, Mapping):
                        continue
                    orig_template = raw_template.get("uriTemplate")
                    if not isinstance(orig_template, str) or not orig_template:
                        continue
                    entry = dict(raw_template)
                    entry["uriTemplate"] = _namespace_uri(server_name, orig_template)
                    aggregated.append(entry)
            return aggregated

        return await self._list_aggregated("resourceTemplates", cursor, page_size, _fetch)

    async def subscribe_resource(self, uri: str) -> dict[str, Any]:
        """Subscribe to updates for a namespaced resource URI on its owning server."""
        self._ensure_open()
        server_name, original_uri = self._resolve_uri(uri)
        return await self._servers[server_name].subscribe_resource(original_uri)

    async def unsubscribe_resource(self, uri: str) -> dict[str, Any]:
        """Unsubscribe from updates for a namespaced resource URI on its owning server."""
        self._ensure_open()
        server_name, original_uri = self._resolve_uri(uri)
        return await self._servers[server_name].unsubscribe_resource(original_uri)

    async def list_prompts(
        self,
        cursor: str | None = None,
        *,
        page_size: int | None = None,
    ) -> dict[str, Any]:
        """Aggregate prompt templates from all servers with ``<server_name>_<prompt_name>`` namespacing."""

        async def _fetch() -> list[dict[str, Any]]:
            per_server = await self._fan_out(
                lambda _name, transport: self._collect_all_pages(transport.list_prompts, "prompts")
            )
            aggregated: list[dict[str, Any]] = []
            new_routes: dict[str, tuple[str, str]] = {}
            for server_name, prompts in per_server.items():
                for raw_prompt in prompts:
                    if not isinstance(raw_prompt, Mapping):
                        continue
                    orig_name = raw_prompt.get("name")
                    if not isinstance(orig_name, str) or not orig_name:
                        continue
                    namespaced = f"{server_name}_{orig_name}"
                    entry = dict(raw_prompt)
                    entry["name"] = namespaced
                    new_routes[namespaced] = (server_name, orig_name)
                    aggregated.append(entry)
            self._prompt_routes = new_routes
            return aggregated

        return await self._list_aggregated("prompts", cursor, page_size, _fetch)

    async def get_prompt(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        """Dispatch a namespaced ``<server_name>_<prompt_name>`` request to its owning server."""
        self._ensure_open()
        server_name, original_name = self._resolve_namespaced_symbol(name, self._prompt_routes, kind="prompt")
        return await self._servers[server_name].get_prompt(original_name, arguments)

    async def complete(self, ref: Mapping[str, Any], argument: Mapping[str, Any]) -> dict[str, Any]:
        """Dispatch a namespaced prompt or resource completion request to its owning server."""
        self._ensure_open()
        ref_dict = dict(ref)
        ref_type = ref_dict.get("type")
        if ref_type == "ref/prompt" or ("name" in ref_dict and "uri" not in ref_dict):
            raw_name = ref_dict.get("name")
            if not isinstance(raw_name, str) or not raw_name:
                raise MCPClientError("Completion prompt reference requires 'name'", code=-32602)
            server_name, original_name = self._resolve_namespaced_symbol(raw_name, self._prompt_routes, kind="prompt")
            ref_dict["name"] = original_name
            return await self._servers[server_name].complete(ref_dict, argument)
        if ref_type == "ref/resource" or "uri" in ref_dict:
            raw_uri = ref_dict.get("uri")
            if not isinstance(raw_uri, str) or not raw_uri:
                raise MCPClientError("Completion resource reference requires 'uri'", code=-32602)
            server_name, original_uri = self._resolve_uri(raw_uri)
            ref_dict["uri"] = original_uri
            return await self._servers[server_name].complete(ref_dict, argument)
        raise MCPClientError("Completion reference must specify 'name' or 'uri'", code=-32602)

    async def ping(self) -> dict[str, Any]:
        """Ping all configured child servers concurrently and return per-server responses."""
        self._ensure_open()
        return {"servers": await self._fan_out(lambda _name, transport: transport.ping())}

    async def set_logging_level(self, level: str) -> dict[str, Any]:
        """Set the minimum MCP log severity across all child servers that support logging control."""
        self._ensure_open()
        validate_mcp_log_level(level)

        async def _set_level(_name: str, transport: MCPTransport) -> dict[str, Any] | None:
            setter: Callable[[str], Awaitable[dict[str, Any]]] | None = getattr(transport, "set_logging_level", None)
            if callable(setter):
                return await setter(level)
            return None

        raw_results = await self._fan_out(_set_level)
        return {"servers": {name: result for name, result in raw_results.items() if result is not None}}

    async def subscriptions_listen(
        self,
        notifications: Mapping[str, Any] | None = None,
        *,
        resource_subscriptions: Sequence[str] | None = None,
        tools_list_changed: bool | None = None,
        resources_list_changed: bool | None = None,
        prompts_list_changed: bool | None = None,
        task_ids: Sequence[str] | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Multiplex ``subscriptions/listen`` streams across targeted child servers with namespaced URIs."""
        self._ensure_open()
        filter_payload = _build_listen_notifications(
            notifications,
            resource_subscriptions=resource_subscriptions,
            tools_list_changed=tools_list_changed,
            resources_list_changed=resources_list_changed,
            prompts_list_changed=prompts_list_changed,
            task_ids=task_ids,
        )
        per_server_uris: dict[str, list[str]] = {}
        for raw_uri in filter_payload.get("resourceSubscriptions", ()):
            if isinstance(raw_uri, str) and raw_uri:
                server_name, original_uri = self._resolve_uri(raw_uri)
                per_server_uris.setdefault(server_name, []).append(original_uri)

        has_global_filters = any(
            bool(filter_payload.get(flag))
            for flag in ("toolsListChanged", "resourcesListChanged", "promptsListChanged")
        )
        target_servers = (
            list(self._servers.keys()) if (has_global_filters or not per_server_uris) else list(per_server_uris.keys())
        )
        if not target_servers:
            return

        queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue(maxsize=256)
        remaining = len(target_servers)

        async def _pump_server(server_name: str) -> None:
            nonlocal remaining
            child_filter = {key: value for key, value in filter_payload.items() if key != "resourceSubscriptions"}
            if server_name in per_server_uris:
                child_filter["resourceSubscriptions"] = per_server_uris[server_name]
            try:
                async for frame in self._servers[server_name].subscriptions_listen(child_filter):
                    await queue.put(("event", _rewrite_server_notification(server_name, frame)))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.debug("MCP multi-server subscription pump failed for %s", server_name, exc_info=True)
                await queue.put(("error", exc))
            finally:
                remaining -= 1
                if remaining == 0:
                    await queue.put(("done", None))

        tasks = [asyncio.create_task(_pump_server(name)) for name in target_servers]
        try:
            while True:
                kind, item = await queue.get()
                if kind == "done":
                    break
                if kind == "error":
                    raise item
                yield item
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await shield_cleanup(asyncio.gather(*tasks, return_exceptions=True))

    async def aclose(self) -> None:
        """Close every child transport, ensuring all transports are released even if one fails."""
        if self._closed:
            return
        self._closed = True
        self._page_snapshots.clear()
        first_error: Exception | None = None
        for transport in self._servers.values():
            try:
                await transport.aclose()
            except Exception as exc:
                logger.debug("MCP child transport close failed", exc_info=True)
                if first_error is None:
                    first_error = exc
        self._entered_servers.clear()
        if first_error is not None:
            raise first_error

    def _ensure_open(self) -> None:
        if self._closed:
            raise MCPClientError("MultiServerMCPTransport is closed")

    async def _fan_out[T](
        self,
        operation: Callable[[str, MCPTransport], Awaitable[T]],
    ) -> dict[str, T]:
        if not self._servers:
            return {}
        tasks: dict[str, asyncio.Task[T]] = {}

        async def _invoke(server_name: str, transport: MCPTransport) -> T:
            return await operation(server_name, transport)

        try:
            async with asyncio.TaskGroup() as tg:
                for server_name, transport in self._servers.items():
                    tasks[server_name] = tg.create_task(_invoke(server_name, transport))
        except ExceptionGroup as eg:
            if len(eg.exceptions) == 1:
                raise eg.exceptions[0] from None
            raise
        return {server_name: task.result() for server_name, task in tasks.items()}

    async def _list_aggregated(
        self,
        field: str,
        cursor: str | None,
        page_size: int | None,
        fetcher: Callable[[], Awaitable[list[dict[str, Any]]]],
    ) -> dict[str, Any]:
        self._ensure_open()
        effective_page_size = self._page_size if page_size is None else require_positive_int(page_size, "page_size")
        offset_cursor: str | None = None
        if cursor is not None:
            snapshot_token, offset_cursor = self._split_snapshot_cursor(cursor)
            cached = self._page_snapshots.get((field, snapshot_token))
            if cached is not None:
                cached_page_size, cached_items = cached
                resolved_size = effective_page_size if effective_page_size is not None else cached_page_size
                return self._paginate_aggregated(field, cached_items, offset_cursor, resolved_size, snapshot_token)
        items = await fetcher()
        if effective_page_size is None and cursor is None:
            return {field: items}
        resolved_size = effective_page_size if effective_page_size is not None else max(1, len(items))
        return self._paginate_aggregated(field, items, offset_cursor, resolved_size)

    def _paginate_aggregated(
        self,
        field: str,
        items: list[dict[str, Any]],
        offset_cursor: str | None,
        page_size: int,
        snapshot_token: str | None = None,
    ) -> dict[str, Any]:
        try:
            page = paginate_sequence(items, cursor=offset_cursor, page_size=page_size)
        except JSONRPCException as exc:
            raise MCPClientError(exc.error.message, code=exc.error.code, data=exc.error.data) from exc
        result: dict[str, Any] = {field: [dict(item) for item in page.items]}
        if page.next_cursor is not None:
            token = snapshot_token if snapshot_token is not None else secrets.token_hex(8)
            if not self._closed:
                key = (field, token)
                self._page_snapshots[key] = (page_size, items)
                self._page_snapshots.move_to_end(key)
                while len(self._page_snapshots) > _MAX_PAGE_SNAPSHOTS:
                    self._page_snapshots.popitem(last=False)
            result["nextCursor"] = f"{token}.{page.next_cursor}"
        elif snapshot_token is not None:
            self._page_snapshots.pop((field, snapshot_token), None)
        return result

    @staticmethod
    def _split_snapshot_cursor(cursor: object) -> tuple[str, str]:
        if not isinstance(cursor, str) or "." not in cursor:
            raise MCPClientError("Invalid cursor", code=INVALID_PARAMS)
        token, offset_cursor = cursor.split(".", 1)
        if not _SNAPSHOT_TOKEN_RE.fullmatch(token):
            raise MCPClientError("Invalid cursor", code=INVALID_PARAMS)
        try:
            decode_cursor(offset_cursor)
        except JSONRPCException as exc:
            raise MCPClientError(exc.error.message, code=exc.error.code, data=exc.error.data) from exc
        return token, offset_cursor

    async def _collect_all_pages(
        self,
        lister: Callable[[str | None], Awaitable[dict[str, Any]]],
        field: str,
    ) -> list[Any]:
        collected: list[Any] = []
        cursor: str | None = None
        seen_cursors: set[str] = set()
        for _ in range(_MAX_AGGREGATION_PAGES):
            page = await lister(cursor)
            items = page.get(field)
            if isinstance(items, list):
                collected.extend(items)
            next_cursor = page.get("nextCursor")
            if not isinstance(next_cursor, str) or not next_cursor:
                return collected
            if next_cursor in seen_cursors:
                raise MCPClientError("Cyclic pagination cursor detected during multi-server aggregation")
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        raise MCPClientError(f"Multi-server pagination exceeded {_MAX_AGGREGATION_PAGES} pages")

    def _resolve_namespaced_symbol(
        self,
        namespaced: str,
        routes: Mapping[str, tuple[str, str]],
        *,
        kind: str,
    ) -> tuple[str, str]:
        if namespaced in routes:
            return routes[namespaced]
        for server_name in sorted(self._servers.keys(), key=len, reverse=True):
            prefix = f"{server_name}_"
            if namespaced.startswith(prefix) and len(namespaced) > len(prefix):
                return server_name, namespaced[len(prefix) :]
        raise MCPClientError(f"Unknown {kind} or MCP server namespace: {namespaced!r}", code=-32602)

    def _resolve_uri(self, uri: str) -> tuple[str, str]:
        if uri in self._resource_routes:
            return self._resource_routes[uri]
        unnamespaced = _unnamespace_uri(uri, self._servers)
        if unnamespaced is not None:
            return unnamespaced
        owners = self._raw_resource_owners.get(uri)
        if owners is not None and len(owners) == 1:
            return next(iter(owners)), uri
        raise MCPClientError(f"Unknown or ambiguous resource URI namespace: {uri!r}", code=-32602)


def _extract_server_entries(config: Mapping[str, Any] | Sequence[tuple[str, Any]]) -> list[tuple[Any, Any]]:
    if isinstance(config, Mapping):
        if "mcpServers" not in config:
            msg = "Multi-server config mapping must contain an 'mcpServers' key"
            raise ValueError(msg)
        raw_servers = config["mcpServers"]
        if isinstance(raw_servers, Mapping):
            return list(raw_servers.items())
        if isinstance(raw_servers, Sequence) and not isinstance(raw_servers, (str, bytes)):
            return _coerce_pair_sequence(raw_servers)
        msg = "'mcpServers' must be a mapping or sequence of (name, config) pairs"
        raise ValueError(msg)
    return _coerce_pair_sequence(config)


def _coerce_pair_sequence(items: Sequence[Any]) -> list[tuple[Any, Any]]:
    pairs: list[tuple[Any, Any]] = []
    for item in items:
        if not isinstance(item, tuple) or len(item) != 2:
            msg = "Multi-server sequence entries must be (server_name, server_config) tuples"
            raise ValueError(msg)
        pairs.append((item[0], item[1]))
    return pairs


def _validate_server_name(raw_name: Any, seen_lower: set[str]) -> str:
    if not isinstance(raw_name, str) or not raw_name.strip():
        msg = "MCP server name must be a non-empty string"
        raise ValueError(msg)
    normalized = raw_name.strip()
    lowered = normalized.lower()
    if lowered in seen_lower:
        msg = f"Duplicate MCP server name: {normalized!r}"
        raise ValueError(msg)
    if raw_name != normalized or not _SERVER_NAME_RE.fullmatch(normalized):
        msg = f"Invalid MCP server name {raw_name!r}; expected ASCII letters, digits, '.', '_', or '-'"
        raise ValueError(msg)
    seen_lower.add(lowered)
    return normalized


def _build_server_transport(
    server_name: str,
    raw_entry: Any,
    *,
    allow_stdio: bool,
    allowed_hosts: Sequence[str] | None,
    allow_private_addresses: bool,
    headers: Mapping[str, str] | None,
    token_provider: Callable[[], str | Awaitable[str | None] | None] | None,
    sampling_handler: _InputHandler | None,
    elicitation_handler: _InputHandler | None,
    roots: RootsSpec | None,
    log_handler: _Observer | None,
    progress_handler: _Observer | None,
    on_notification: _Observer | None,
    max_message_bytes: int,
    timeout_s: float,
    http_client: AsyncHttpClient | None,
    http_transport: Callable[..., Any] | Mapping[str, Callable[..., Any]] | None,
) -> MCPTransport:
    if isinstance(raw_entry, MCPTransport):
        return raw_entry
    if isinstance(raw_entry, StdioServerConfig):
        if not allow_stdio:
            msg = f"Stdio MCP server {server_name!r} is disabled; pass allow_stdio=True to enable subprocess execution"
            raise ValueError(msg)
        return StdioMCPTransport(
            raw_entry,
            timeout_s=timeout_s,
            sampling_handler=sampling_handler,
            elicitation_handler=elicitation_handler,
            roots=roots,
            log_handler=log_handler,
            progress_handler=progress_handler,
            on_notification=on_notification,
        )
    if is_in_memory_target(raw_entry):
        return InMemoryMCPTransport(
            raw_entry,
            sampling_handler=sampling_handler,
            elicitation_handler=elicitation_handler,
            roots=roots,
            log_handler=log_handler,
            progress_handler=progress_handler,
            on_notification=on_notification,
            timeout_s=timeout_s,
        )
    if not isinstance(raw_entry, Mapping):
        msg = f"Unsupported config entry for MCP server {server_name!r}: {type(raw_entry).__name__}"
        raise TypeError(msg)

    has_url = "url" in raw_entry and raw_entry["url"] is not None
    has_command = "command" in raw_entry and raw_entry["command"] is not None
    if has_url and has_command:
        msg = f"MCP server {server_name!r} cannot configure both 'url' and 'command'"
        raise ValueError(msg)
    if not has_url and not has_command:
        msg = f"MCP server {server_name!r} must configure either 'url' or 'command'"
        raise ValueError(msg)

    raw_transport = raw_entry.get("transport")
    if raw_transport is not None and not isinstance(raw_transport, str):
        msg = f"MCP server {server_name!r} 'transport' must be a string"
        raise ValueError(msg)

    if has_url:
        if raw_transport is not None and raw_transport.lower() not in _HTTP_TRANSPORT_NAMES:
            msg = f"MCP server {server_name!r} specifies incompatible transport {raw_transport!r} for 'url'"
            raise ValueError(msg)
        url = raw_entry["url"]
        if not isinstance(url, str):
            msg = f"MCP server {server_name!r} 'url' must be a string"
            raise ValueError(msg)
        validate_mcp_server_url(
            url,
            allowed_hosts=allowed_hosts,
            allow_private_addresses=allow_private_addresses,
        )
        entry_headers = raw_entry.get("headers")
        merged_headers: dict[str, str] = dict(headers or {})
        if entry_headers is not None:
            if not isinstance(entry_headers, Mapping):
                msg = f"MCP server {server_name!r} 'headers' must be a mapping of strings"
                raise ValueError(msg)
            for key, value in entry_headers.items():
                if not isinstance(key, str) or not isinstance(value, str):
                    msg = f"MCP server {server_name!r} 'headers' keys and values must be strings"
                    raise ValueError(msg)
                merged_headers[key] = value
        raw_mode = raw_entry.get("mode", "auto")
        if raw_mode not in ("stateless", "session", "auto"):
            msg = f"MCP server {server_name!r} has invalid mode {raw_mode!r}"
            raise ValueError(msg)
        mode: MCPMode = raw_mode
        resolved_http_transport = (
            http_transport.get(server_name) if isinstance(http_transport, Mapping) else http_transport
        )
        return MCPStreamableHttpClient(
            url,
            mode=mode,
            timeout_s=timeout_s,
            transport=resolved_http_transport,
            client=http_client,
            headers=merged_headers or None,
            token_provider=token_provider,
            sampling_handler=sampling_handler,
            elicitation_handler=elicitation_handler,
            roots=roots,
            log_handler=log_handler,
            progress_handler=progress_handler,
            on_notification=on_notification,
            allowed_hosts=allowed_hosts,
            allow_private_addresses=allow_private_addresses,
        )

    if raw_transport is not None and raw_transport.lower() != "stdio":
        msg = f"MCP server {server_name!r} specifies incompatible transport {raw_transport!r} for 'command'"
        raise ValueError(msg)
    if not allow_stdio:
        msg = f"Stdio MCP server {server_name!r} is disabled; pass allow_stdio=True to enable subprocess execution"
        raise ValueError(msg)

    command = raw_entry["command"]
    if not isinstance(command, str) or not command.strip():
        msg = f"MCP server {server_name!r} 'command' must be a non-empty string"
        raise ValueError(msg)
    raw_args = raw_entry.get("args", ())
    if isinstance(raw_args, (str, bytes)) or not isinstance(raw_args, Sequence):
        msg = f"MCP server {server_name!r} 'args' must be a sequence of strings"
        raise ValueError(msg)
    args_tuple: list[str] = []
    for arg in raw_args:
        if not isinstance(arg, str):
            msg = f"MCP server {server_name!r} 'args' entries must be strings"
            raise ValueError(msg)
        args_tuple.append(arg)
    raw_env = raw_entry.get("env")
    env_dict: dict[str, str] | None = None
    if raw_env is not None:
        if not isinstance(raw_env, Mapping):
            msg = f"MCP server {server_name!r} 'env' must be a mapping of strings"
            raise ValueError(msg)
        env_dict = {}
        for key, value in raw_env.items():
            if not isinstance(key, str) or not isinstance(value, str):
                msg = f"MCP server {server_name!r} 'env' keys and values must be strings"
                raise ValueError(msg)
            env_dict[key] = value
    raw_cwd = raw_entry.get("cwd")
    if raw_cwd is not None and not isinstance(raw_cwd, str):
        msg = f"MCP server {server_name!r} 'cwd' must be a string"
        raise ValueError(msg)
    stdio_cfg = StdioServerConfig(
        command=command,
        args=tuple(args_tuple),
        env=env_dict,
        cwd=raw_cwd,
        max_message_bytes=max_message_bytes,
    )
    return StdioMCPTransport(
        stdio_cfg,
        timeout_s=timeout_s,
        sampling_handler=sampling_handler,
        elicitation_handler=elicitation_handler,
        roots=roots,
        log_handler=log_handler,
        progress_handler=progress_handler,
        on_notification=on_notification,
    )


def _namespace_uri(server_name: str, uri: str) -> str:
    if "://" in uri:
        scheme, rest = uri.split("://", 1)
        return f"{scheme}://{server_name}/{rest}"
    return f"{server_name}:{uri}"


def _unnamespace_uri(uri: str, servers: Mapping[str, Any]) -> tuple[str, str] | None:
    if "://" in uri:
        scheme, rest = uri.split("://", 1)
        if "/" in rest:
            candidate, original_rest = rest.split("/", 1)
            if candidate in servers:
                return candidate, f"{scheme}://{original_rest}"
    if ":" in uri:
        candidate, original = uri.split(":", 1)
        if candidate in servers:
            return candidate, original
    return None


def _rewrite_server_notification(server_name: str, frame: Mapping[str, Any]) -> dict[str, Any]:
    copied = dict(frame)
    raw_params = copied.get("params")
    params: dict[str, Any] = dict(raw_params) if isinstance(raw_params, Mapping) else {}
    if copied.get("method") == "notifications/resources/updated" and isinstance(uri := params.get("uri"), str):
        params["uri"] = _namespace_uri(server_name, uri)
    raw_meta = params.get("_meta")
    meta = dict(raw_meta) if isinstance(raw_meta, Mapping) else {}
    meta["server"] = server_name
    params["_meta"] = meta
    copied["params"] = params
    return copied
