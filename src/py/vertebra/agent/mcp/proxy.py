"""Live forwarding MCP proxy server and multi-mount proxy dispatcher.

Provides ``MCPProxyServer``, ``create_proxy_server``, and ``install_proxy_mount`` for
forwarding ``tools/*``, ``resources/*``, ``prompts/*``, and ``completion/complete``
requests to an upstream ``MCPServer``, ``MCPCore``, ``MCPStreamableHttpClient``,
HTTP URL string, or any duck-typed client implementing ``list_tools`` / ``call_tool``.
"""

import asyncio
import base64
import inspect
import secrets
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Protocol, cast, runtime_checkable
from urllib.parse import urlsplit

import msgspec

from vertebra.agent.core.context import AgentContext, bind_agent_context, current_agent_context, reset_agent_context
from vertebra.agent.core.cursor import paginate_sequence
from vertebra.agent.core.jsonrpc import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    JSONRPCError,
    JSONRPCException,
    JSONRPCRequest,
)
from vertebra.agent.core.schema import Tool, ToolExposure, ToolSpec
from vertebra.agent.mcp.client import MCPClientError, MCPMode, MCPStreamableHttpClient
from vertebra.agent.mcp.controllers import coerce_prompt_messages
from vertebra.agent.mcp.models import (
    MCP_PROTOCOL_VERSION,
    MCPConfig,
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    ResourceTemplateEntry,
    ToolCallOutput,
)
from vertebra.agent.mcp.registry import ComponentKind
from vertebra.agent.mcp.server import MCPServer, _ComposableMCPCore
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.transforms import NamespaceTransform, coerce_tags, matches_tag_filter
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.agent.mcp.middleware import MCPMiddleware
    from vertebra.agent.mcp.routes import MCPBindingsConfig
    from vertebra.utils.http_client import AsyncHttpClient

__all__ = (
    "MCPProxyClient",
    "MCPProxyServer",
    "ProxyDispatcher",
    "ProxyMount",
    "create_proxy_server",
    "install_proxy_mount",
)

_MAX_PROXY_PAGES: int = 200


@runtime_checkable
class MCPProxyClient(Protocol):
    """Minimal async client protocol accepted by ``MCPServer.as_proxy``."""

    async def list_tools(self, cursor: str | None = None) -> Any:
        """List tools advertised by the upstream MCP peer."""
        ...

    async def call_tool(self, name: str, arguments: dict[str, Any] | None = None) -> Any:
        """Invoke a named tool on the upstream MCP peer."""
        ...


class _ProxyBackend(Protocol):
    """Internal normalized async forwarding interface for upstream MCP targets."""

    async def list_tools(self, context: AgentContext | None) -> list[dict[str, Any]]: ...

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any],
        context: AgentContext | None,
    ) -> Any: ...

    async def list_resources(self, context: AgentContext | None) -> list[dict[str, Any]]: ...

    async def list_resource_templates(self, context: AgentContext | None) -> list[dict[str, Any]]: ...

    async def read_resource(self, uri: str, context: AgentContext | None) -> Any: ...

    async def list_prompts(self, context: AgentContext | None) -> list[dict[str, Any]]: ...

    async def get_prompt(
        self,
        name: str,
        arguments: dict[str, Any],
        context: AgentContext | None,
    ) -> Any: ...

    async def complete(
        self,
        ref: Mapping[str, Any],
        argument: Mapping[str, Any],
        context: AgentContext | None,
    ) -> dict[str, Any] | None: ...

    def get_item_tags(self, kind: ComponentKind, key: str, item: Mapping[str, Any] | None = None) -> frozenset[str]: ...

    async def aclose(self) -> None: ...


class _CoreProxyBackend:
    """In-process proxy backend forwarding JSON-RPC frames directly to an ``MCPCore``."""

    __slots__ = ("_core", "_server")

    def __init__(self, core: MCPCore, *, server: MCPServer | None = None) -> None:
        self._core = core
        self._server = server

    async def list_tools(self, context: AgentContext | None) -> list[dict[str, Any]]:
        return await self._collect_pages("tools/list", "tools", context)

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any],
        context: AgentContext | None,
    ) -> Any:
        return await self._rpc("tools/call", {"name": name, "arguments": arguments}, context, run_inline=True)

    async def list_resources(self, context: AgentContext | None) -> list[dict[str, Any]]:
        if not self._core.config.resources_enabled:
            return []
        return await self._collect_pages("resources/list", "resources", context)

    async def list_resource_templates(self, context: AgentContext | None) -> list[dict[str, Any]]:
        if not self._core.config.resources_enabled:
            return []
        return await self._collect_pages("resources/templates/list", "resourceTemplates", context)

    async def read_resource(self, uri: str, context: AgentContext | None) -> Any:
        return await self._rpc("resources/read", {"uri": uri}, context)

    async def list_prompts(self, context: AgentContext | None) -> list[dict[str, Any]]:
        if not self._core.config.prompts_enabled:
            return []
        return await self._collect_pages("prompts/list", "prompts", context)

    async def get_prompt(
        self,
        name: str,
        arguments: dict[str, Any],
        context: AgentContext | None,
    ) -> Any:
        return await self._rpc("prompts/get", {"name": name, "arguments": arguments}, context)

    async def complete(
        self,
        ref: Mapping[str, Any],
        argument: Mapping[str, Any],
        context: AgentContext | None,
    ) -> dict[str, Any] | None:
        return await self._rpc("completion/complete", {"ref": dict(ref), "argument": dict(argument)}, context)

    def get_item_tags(self, kind: ComponentKind, key: str, item: Mapping[str, Any] | None = None) -> frozenset[str]:
        tags = self._core.registry.get_tags(kind, key)
        if tags:
            return tags
        return _extract_wire_tags(item)

    async def aclose(self) -> None:
        return None

    async def _collect_pages(
        self,
        method: str,
        field: str,
        context: AgentContext | None,
    ) -> list[dict[str, Any]]:
        collected: list[dict[str, Any]] = []
        cursor: str | None = None
        seen_cursors: set[str] = set()
        for _ in range(_MAX_PROXY_PAGES):
            params: dict[str, Any] = {"cursor": cursor} if cursor is not None else {}
            result = await self._rpc(method, params, context)
            items = result.get(field)
            if isinstance(items, Sequence) and not isinstance(items, (str, bytes)):
                collected.extend(dict(entry) for entry in items if isinstance(entry, Mapping))
            next_cursor = result.get("nextCursor")
            if not isinstance(next_cursor, str) or not next_cursor or next_cursor in seen_cursors:
                break
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        return collected

    async def _rpc(
        self,
        method: str,
        params: dict[str, Any],
        context: AgentContext | None,
        *,
        run_inline: bool = False,
    ) -> dict[str, Any]:
        req_id = f"px-{secrets.token_hex(6)}"
        fwd_ctx = _fork_upstream_context(context)
        if run_inline:
            fwd_ctx.metadata["_mcp_run_inline"] = True
        isolated_params = self._normalize_json(params)
        req = JSONRPCRequest(id=req_id, method=method, params=isolated_params, has_id=True)
        token = bind_agent_context(fwd_ctx)
        try:
            decoded: Any = await self._core._dispatch_request(req, fwd_ctx, stateless=False)
        finally:
            reset_agent_context(token)
        if decoded is None:
            return {}
        if not isinstance(decoded, Mapping):
            raise JSONRPCException(JSONRPCError(code=INTERNAL_ERROR, message="Invalid upstream MCP JSON-RPC response"))
        if "error" in decoded:
            err = decoded["error"]
            if isinstance(err, Mapping):
                code = err.get("code")
                raw_data = err.get("data")
                raise JSONRPCException(
                    JSONRPCError(
                        code=code if isinstance(code, int) and not isinstance(code, bool) else INTERNAL_ERROR,
                        message=str(err.get("message", "Upstream MCP error")),
                        data=None if raw_data is None else self._normalize_json(raw_data),
                    )
                )
            raise JSONRPCException(JSONRPCError(code=INTERNAL_ERROR, message=str(err)))
        result = self._normalize_json(decoded.get("result"))
        return dict(result) if isinstance(result, Mapping) else {}

    @classmethod
    def _normalize_json(cls, value: Any) -> Any:
        val_type = type(value)
        if val_type in (str, int, float, bool, type(None)):
            return value
        if val_type is dict:
            return {key if type(key) is str else str(key): cls._normalize_json(item) for key, item in value.items()}
        if val_type is list or val_type is tuple:
            return [cls._normalize_json(item) for item in value]
        if isinstance(value, msgspec.Raw):
            return decode_json(bytes(value))
        if isinstance(value, Mapping):
            return {key if type(key) is str else str(key): cls._normalize_json(item) for key, item in value.items()}
        return decode_json(encode_json_bytes(value))


class _ClientProxyBackend:
    """Async client proxy backend supporting ``MCPStreamableHttpClient`` and duck-typed clients."""

    __slots__ = ("_client", "_loaded_kinds", "_owns_client", "_tag_cache")

    def __init__(self, client: Any, *, owns_client: bool = False) -> None:
        self._client = client
        self._owns_client = owns_client
        self._tag_cache: dict[tuple[ComponentKind, str], frozenset[str]] = {}
        self._loaded_kinds: set[ComponentKind] = set()

    async def list_tools(self, context: AgentContext | None) -> list[dict[str, Any]]:
        items = await self._collect_client_pages("list_tools", "tools", _normalize_tool_item)
        self._record_tags("tool", "name", items)
        return items

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any],
        context: AgentContext | None,
    ) -> Any:
        try:
            res = self._client.call_tool(name, arguments)
            return await res if inspect.isawaitable(res) else res
        except MCPClientError as exc:
            raise _client_error_to_jsonrpc(exc) from exc

    async def list_resources(self, context: AgentContext | None) -> list[dict[str, Any]]:
        if not callable(getattr(self._client, "list_resources", None)):
            self._loaded_kinds.add("resource")
            return []
        items = await self._collect_client_pages("list_resources", "resources", _normalize_resource_item)
        self._record_tags("resource", "uri", items)
        return items

    async def list_resource_templates(self, context: AgentContext | None) -> list[dict[str, Any]]:
        if not callable(getattr(self._client, "list_resource_templates", None)):
            self._loaded_kinds.add("resource_template")
            return []
        items = await self._collect_client_pages(
            "list_resource_templates", "resourceTemplates", _normalize_template_item
        )
        self._record_tags("resource_template", "uriTemplate", items)
        return items

    async def read_resource(self, uri: str, context: AgentContext | None) -> Any:
        reader = getattr(self._client, "read_resource", None)
        if not callable(reader):
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message=f"Upstream proxy client does not support reading {uri!r}")
            )
        try:
            res = reader(uri)
            return await res if inspect.isawaitable(res) else res
        except MCPClientError as exc:
            raise _client_error_to_jsonrpc(exc) from exc

    async def list_prompts(self, context: AgentContext | None) -> list[dict[str, Any]]:
        if not callable(getattr(self._client, "list_prompts", None)):
            self._loaded_kinds.add("prompt")
            return []
        items = await self._collect_client_pages("list_prompts", "prompts", _normalize_prompt_item)
        self._record_tags("prompt", "name", items)
        return items

    async def get_prompt(
        self,
        name: str,
        arguments: dict[str, Any],
        context: AgentContext | None,
    ) -> Any:
        getter = getattr(self._client, "get_prompt", None)
        if not callable(getter):
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message=f"Upstream proxy client does not support prompt {name!r}")
            )
        try:
            res = getter(name, arguments)
            return await res if inspect.isawaitable(res) else res
        except MCPClientError as exc:
            raise _client_error_to_jsonrpc(exc) from exc

    async def complete(
        self,
        ref: Mapping[str, Any],
        argument: Mapping[str, Any],
        context: AgentContext | None,
    ) -> dict[str, Any] | None:
        completer = getattr(self._client, "complete", None)
        if not callable(completer):
            return None
        try:
            res = completer(dict(ref), dict(argument))
            resolved = await res if inspect.isawaitable(res) else res
            return dict(resolved) if isinstance(resolved, Mapping) else None
        except MCPClientError as exc:
            raise _client_error_to_jsonrpc(exc) from exc

    def get_item_tags(self, kind: ComponentKind, key: str, item: Mapping[str, Any] | None = None) -> frozenset[str]:
        if item is not None:
            tags = _extract_wire_tags(item)
            self._tag_cache[(kind, key)] = tags
            return tags
        return self._tag_cache.get((kind, key), frozenset())

    async def ensure_item_tags(self, kind: ComponentKind, key: str, context: AgentContext | None) -> None:
        if (kind, key) in self._tag_cache or kind in self._loaded_kinds:
            return
        if kind == "tool":
            await self.list_tools(context)
        elif kind == "resource":
            await self.list_resources(context)
        elif kind == "resource_template":
            await self.list_resource_templates(context)
        elif kind == "prompt":
            await self.list_prompts(context)

    async def aclose(self) -> None:
        if not self._owns_client:
            return
        closer = getattr(self._client, "aclose", None)
        if callable(closer):
            res = closer()
            if inspect.isawaitable(res):
                await res

    def _record_tags(self, kind: ComponentKind, key_field: str, items: list[dict[str, Any]]) -> None:
        self._loaded_kinds.add(kind)
        for item in items:
            raw_key = item.get(key_field)
            if isinstance(raw_key, str) and raw_key:
                self._tag_cache[(kind, raw_key)] = _extract_wire_tags(item)

    async def _collect_client_pages(
        self,
        method_name: str,
        field: str,
        normalizer: Callable[[Any], dict[str, Any] | None],
    ) -> list[dict[str, Any]]:
        method = getattr(self._client, method_name)
        accepts_cursor = _accepts_cursor_arg(method)
        collected: list[dict[str, Any]] = []
        cursor: str | None = None
        seen_cursors: set[str] = set()

        for _ in range(_MAX_PROXY_PAGES):
            try:
                raw = method(cursor) if (cursor is not None and accepts_cursor) else method()
                page = await raw if inspect.isawaitable(raw) else raw
            except MCPClientError as exc:
                raise _client_error_to_jsonrpc(exc) from exc

            raw_items, next_cursor = _extract_page_items(page, field)
            for raw_item in raw_items:
                normalized = normalizer(raw_item)
                if normalized is not None:
                    collected.append(normalized)

            if not next_cursor or not accepts_cursor or next_cursor in seen_cursors:
                break
            seen_cursors.add(next_cursor)
            cursor = next_cursor

        return collected


class ProxyMount:
    """Single mounted upstream proxy backend with optional namespace and tag filters."""

    __slots__ = ("backend", "exclude_tags", "include_tags", "namespace_transform", "upstream_server")

    def __init__(
        self,
        backend: _ProxyBackend,
        *,
        namespace: str | None = None,
        separator: str = "_",
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
        upstream_server: MCPServer | None = None,
    ) -> None:
        self.backend: _ProxyBackend = backend
        self.namespace_transform: NamespaceTransform | None = (
            NamespaceTransform(namespace, separator=separator) if namespace is not None else None
        )
        self.include_tags: frozenset[str] | None = coerce_tags(include_tags) if include_tags is not None else None
        self.exclude_tags: frozenset[str] = coerce_tags(exclude_tags)
        self.upstream_server: MCPServer | None = upstream_server

    @property
    def namespace(self) -> str | None:
        """Return the configured namespace segment, or ``None`` when un-namespaced."""
        return self.namespace_transform.namespace if self.namespace_transform is not None else None

    @property
    def separator(self) -> str:
        """Return the configured name separator."""
        return self.namespace_transform.separator if self.namespace_transform is not None else "_"

    def allows(self, kind: ComponentKind, key: str, item: Mapping[str, Any] | None = None) -> bool:
        """Return True when the upstream component satisfies this mount's tag filters."""
        if self.include_tags is None and not self.exclude_tags:
            return True
        tags = self.backend.get_item_tags(kind, key, item)
        return matches_tag_filter(tags, include_tags=self.include_tags, exclude_tags=self.exclude_tags)

    async def allows_async(
        self,
        kind: ComponentKind,
        key: str,
        context: AgentContext | None,
        item: Mapping[str, Any] | None = None,
    ) -> bool:
        """Populate cached upstream tag metadata when needed and evaluate tag filters."""
        if self.include_tags is None and not self.exclude_tags:
            return True
        if item is None and isinstance(self.backend, _ClientProxyBackend):
            await self.backend.ensure_item_tags(kind, key, context)
        tags = self.backend.get_item_tags(kind, key, item)
        return matches_tag_filter(tags, include_tags=self.include_tags, exclude_tags=self.exclude_tags)

    def external_name(self, name: str) -> str:
        """Return the externally exposed tool or prompt name after optional namespace prefixing."""
        if self.namespace_transform is None:
            return name
        return self.namespace_transform.prefix_name(name)

    def upstream_name(self, name: str) -> str | None:
        """Strip this mount's namespace prefix from ``name``, returning ``None`` on mismatch."""
        if self.namespace_transform is None:
            return name
        return self.namespace_transform.strip_name(name)

    def external_uri(self, uri: str) -> str:
        """Return the externally exposed resource URI or template after optional namespacing."""
        if self.namespace_transform is None:
            return uri
        return NamespaceTransform.namespace_uri(uri, self.namespace_transform.namespace)

    def upstream_uri(self, uri: str) -> str | None:
        """Strip this mount's namespace from a resource URI, returning ``None`` on mismatch."""
        if self.namespace_transform is None:
            return uri
        return NamespaceTransform.strip_namespace_uri(uri, self.namespace_transform.namespace)


class ProxyDispatcher:
    """Merges local ``MCPCore`` catalogs with one or more live ``ProxyMount`` backends."""

    def __init__(self, mounts: Sequence[ProxyMount] = ()) -> None:
        self._mounts: list[ProxyMount] = list(mounts)

    @property
    def mounts(self) -> tuple[ProxyMount, ...]:
        """Return mounted proxy backends in registration order."""
        return tuple(self._mounts)

    def add_mount(self, mount: ProxyMount) -> None:
        """Append a ``ProxyMount`` to this dispatcher."""
        self._mounts.append(mount)

    async def aclose(self) -> None:
        """Close all owned upstream backends."""
        for mount in reversed(tuple(self._mounts)):
            await mount.backend.aclose()

    async def list_tools(
        self,
        core: _ComposableMCPCore,
        params: dict[str, Any] | None,
        context: AgentContext,
    ) -> dict[str, Any]:
        """Merge local tools and live upstream tools with deterministic sorting and cursor pagination."""
        return await self._merge_catalog(
            core,
            params,
            context,
            method="tools/list",
            field="tools",
            key_field="name",
            kind="tool",
            local_lister=core._local_tools_list,
            upstream_lister=lambda backend, ctx: backend.list_tools(ctx),
        )

    async def call_tool(
        self,
        core: _ComposableMCPCore,
        params: Any,
        context: Any,
        *,
        exposure: ToolExposure = "mcp",
        defer_stateless_meta: bool = False,
        _run_inline: bool = False,
    ) -> dict[str, Any]:
        """Dispatch ``tools/call`` locally when registered, otherwise forward to matching upstream proxy."""
        if not (type(params) is dict or isinstance(params, Mapping)) or "name" not in params:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Missing required 'name' in tools/call parameters")
            )
        tool_name = str(params["name"])
        if core.registry.get_tool(tool_name) is not None:
            return await core._local_tools_call(
                params,
                context=context,
                exposure=exposure,
                defer_stateless_meta=defer_stateless_meta,
                _run_inline=_run_inline,
            )

        raw_args = params.get("arguments", {})
        arguments = dict(raw_args) if isinstance(raw_args, Mapping) else {}
        caller = context if isinstance(context, AgentContext) else current_agent_context()
        stateless = caller is not None and bool(caller.metadata.get("mcp_stateless_mode"))

        candidates = self._matching_mounts_for_name(tool_name)
        last_error: JSONRPCException | None = None
        for idx, (mount, upstream_name) in enumerate(candidates):
            if not await mount.allows_async("tool", upstream_name, caller):
                continue
            try:
                raw_result = await mount.backend.call_tool(upstream_name, arguments, caller)
            except JSONRPCException as exc:
                if exc.error.code == INVALID_PARAMS and idx + 1 < len(candidates):
                    last_error = exc
                    continue
                raise
            formatted = _normalize_tool_call_result(core, raw_result)
            if defer_stateless_meta and stateless:
                return formatted
            return core._with_meta("tools/call", formatted, context=caller)

        if last_error is not None:
            raise last_error
        raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=f"Unknown tool: {tool_name}"))

    async def list_resources(
        self,
        core: _ComposableMCPCore,
        params: dict[str, Any] | None,
        context: AgentContext,
    ) -> dict[str, Any]:
        """Merge local and upstream static resources with optional URI namespacing."""
        return await self._merge_catalog(
            core,
            params,
            context,
            method="resources/list",
            field="resources",
            key_field="uri",
            kind="resource",
            local_lister=core._local_resources_list,
            upstream_lister=lambda backend, ctx: backend.list_resources(ctx),
            is_uri=True,
        )

    async def list_resource_templates(
        self,
        core: _ComposableMCPCore,
        params: dict[str, Any] | None,
        context: AgentContext,
    ) -> dict[str, Any]:
        """Merge local and upstream resource URI templates with optional URI namespacing."""
        return await self._merge_catalog(
            core,
            params,
            context,
            method="resources/templates/list",
            field="resourceTemplates",
            key_field="uriTemplate",
            kind="resource_template",
            local_lister=core._local_resources_templates_list,
            upstream_lister=lambda backend, ctx: backend.list_resource_templates(ctx),
            is_uri=True,
        )

    async def read_resource(
        self,
        core: _ComposableMCPCore,
        params: dict[str, Any] | None,
        context: AgentContext,
    ) -> dict[str, Any]:
        """Serve local resources when registered, otherwise forward ``resources/read`` upstream."""
        if params is None or "uri" not in params:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Missing required 'uri' in resources/read parameters")
            )
        uri = str(params["uri"])
        if await core._ais_resolvable_resource_uri(uri, context):
            return await core._local_resources_read(params, context)

        candidates = self._matching_mounts_for_uri(uri)
        last_error: JSONRPCException | None = None
        for idx, (mount, upstream_uri) in enumerate(candidates):
            if not await mount.allows_async("resource", upstream_uri, context):
                continue
            try:
                raw_result = await mount.backend.read_resource(upstream_uri, context)
            except JSONRPCException as exc:
                if exc.error.code == INVALID_PARAMS and idx + 1 < len(candidates):
                    last_error = exc
                    continue
                raise
            normalized = _normalize_read_resource_result(raw_result, requested_uri=uri, mount=mount)
            return core._with_meta("resources/read", normalized, context=context)

        if last_error is not None:
            raise last_error
        raise JSONRPCException(
            JSONRPCError(code=INVALID_PARAMS, message=f"Resource not found: {uri}", data={"uri": uri})
        )

    async def list_prompts(
        self,
        core: _ComposableMCPCore,
        params: dict[str, Any] | None,
        context: AgentContext,
    ) -> dict[str, Any]:
        """Merge local and upstream prompts with optional namespace prefixing."""
        return await self._merge_catalog(
            core,
            params,
            context,
            method="prompts/list",
            field="prompts",
            key_field="name",
            kind="prompt",
            local_lister=core._local_prompts_list,
            upstream_lister=lambda backend, ctx: backend.list_prompts(ctx),
        )

    async def get_prompt(
        self,
        core: _ComposableMCPCore,
        params: dict[str, Any] | None,
        context: AgentContext,
    ) -> dict[str, Any]:
        """Serve local prompts when registered, otherwise forward ``prompts/get`` upstream."""
        if params is None or "name" not in params:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Missing required 'name' in prompts/get parameters")
            )
        prompt_name = str(params["name"])
        if prompt_name in await core._acombined_prompts_map(context):
            return await core._local_prompts_get(params, context)

        raw_args = params.get("arguments", {})
        arguments = dict(raw_args) if isinstance(raw_args, Mapping) else {}
        candidates = self._matching_mounts_for_name(prompt_name)
        last_error: JSONRPCException | None = None
        for idx, (mount, upstream_name) in enumerate(candidates):
            if not await mount.allows_async("prompt", upstream_name, context):
                continue
            try:
                raw_result = await mount.backend.get_prompt(upstream_name, arguments, context)
            except JSONRPCException as exc:
                if exc.error.code == INVALID_PARAMS and idx + 1 < len(candidates):
                    last_error = exc
                    continue
                raise
            normalized = _normalize_get_prompt_result(core, raw_result)
            return core._with_meta("prompts/get", normalized, context=context)

        if last_error is not None:
            raise last_error
        raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=f"Prompt not found: {prompt_name}"))

    async def complete(
        self,
        core: _ComposableMCPCore,
        params: dict[str, Any] | None,
        context: AgentContext,
    ) -> dict[str, Any]:
        """Serve local completion handlers when registered, otherwise forward upstream."""
        if params is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Invalid completion params"))
        ref = params.get("ref")
        argument = params.get("argument")
        if not isinstance(ref, Mapping) or not isinstance(argument, Mapping):
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Missing 'ref' or 'argument' in completion/complete")
            )
        ref_type = ref.get("type")
        ref_key = (
            ref.get("name")
            if ref_type == "ref/prompt"
            else (ref.get("uri") if ref_type == "ref/resource" else ref.get("name") or ref.get("uri"))
        )
        if isinstance(ref_key, str) and core.registry.get_completion_shape(ref_key) is not None:
            return await core._local_completion(params, context)

        if not isinstance(ref_key, str) or not ref_key:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Missing completion reference 'name' or 'uri'")
            )

        is_uri_ref = ref_type == "ref/resource" or ("uri" in ref and "name" not in ref)
        candidates = self._matching_mounts_for_uri(ref_key) if is_uri_ref else self._matching_mounts_for_name(ref_key)
        for mount, upstream_ref_key in candidates:
            rewritten_ref = dict(ref)
            if is_uri_ref:
                rewritten_ref["uri"] = upstream_ref_key
            else:
                rewritten_ref["name"] = upstream_ref_key
            try:
                reply = await mount.backend.complete(rewritten_ref, argument, context)
            except JSONRPCException as exc:
                if exc.error.code == INVALID_PARAMS:
                    continue
                raise
            if reply is not None:
                return core._with_meta("completion/complete", reply, context=context)

        raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=f"Unknown completion reference: {ref_key}"))

    async def _merge_catalog(
        self,
        core: _ComposableMCPCore,
        params: dict[str, Any] | None,
        context: AgentContext,
        *,
        method: str,
        field: str,
        key_field: str,
        kind: ComponentKind,
        local_lister: Callable[[dict[str, Any], AgentContext], Awaitable[dict[str, Any]]],
        upstream_lister: Callable[[_ProxyBackend, AgentContext], Awaitable[list[dict[str, Any]]]],
        is_uri: bool = False,
    ) -> dict[str, Any]:
        cursor = params.get("cursor") if params is not None else None

        async def _collect_local() -> list[dict[str, Any]]:
            collected: list[dict[str, Any]] = []
            local_cursor: str | None = None
            seen_cursors: set[str] = set()
            for _ in range(_MAX_PROXY_PAGES):
                local_params: dict[str, Any] = {"cursor": local_cursor} if local_cursor is not None else {}
                page_result = await local_lister(local_params, context)
                raw_items = page_result.get(field, ())
                if isinstance(raw_items, Sequence) and not isinstance(raw_items, (str, bytes)):
                    collected.extend(
                        dict(item)
                        for item in raw_items
                        if isinstance(item, Mapping) and isinstance(item.get(key_field), str)
                    )
                next_cursor = page_result.get("nextCursor")
                if not isinstance(next_cursor, str) or not next_cursor or next_cursor in seen_cursors:
                    break
                seen_cursors.add(next_cursor)
                local_cursor = next_cursor
            return collected

        async def _collect_mount(backend: _ProxyBackend) -> list[dict[str, Any]]:
            return await upstream_lister(backend, context)

        mounts = tuple(self._mounts)
        mount_tasks: list[asyncio.Task[list[dict[str, Any]]]]
        try:
            async with asyncio.TaskGroup() as tg:
                local_task = tg.create_task(_collect_local())
                mount_tasks = [tg.create_task(_collect_mount(mount.backend)) for mount in mounts]
        except ExceptionGroup as eg:
            if len(eg.exceptions) == 1:
                raise eg.exceptions[0] from None
            raise

        merged: dict[str, dict[str, Any]] = {}
        for item in local_task.result():
            merged[item[key_field]] = item

        for mount, task in zip(mounts, mount_tasks, strict=True):
            for item in task.result():
                raw_key = item.get(key_field)
                if not isinstance(raw_key, str) or not raw_key:
                    continue
                if not mount.allows(kind, raw_key, item):
                    continue
                exposed_key = mount.external_uri(raw_key) if is_uri else mount.external_name(raw_key)
                if exposed_key in merged:
                    continue
                projected = dict(item)
                projected[key_field] = exposed_key
                if is_uri and isinstance(projected.get("name"), str) and projected["name"]:
                    projected["name"] = mount.external_name(projected["name"])
                merged[exposed_key] = projected

        ordered = [merged[key] for key in sorted(merged)]
        page = paginate_sequence(ordered, cursor=cursor, page_size=50)
        res: dict[str, Any] = {field: list(page.items)}
        if page.next_cursor is not None:
            res["nextCursor"] = page.next_cursor
        return core._with_meta(method, res, cacheable=True, context=context)

    def _matching_mounts_for_name(self, name: str) -> list[tuple[ProxyMount, str]]:
        matched: list[tuple[ProxyMount, str]] = []
        for mount in self._mounts:
            upstream = mount.upstream_name(name)
            if upstream is not None:
                matched.append((mount, upstream))
        return matched

    def _matching_mounts_for_uri(self, uri: str) -> list[tuple[ProxyMount, str]]:
        matched: list[tuple[ProxyMount, str]] = []
        for mount in self._mounts:
            upstream = mount.upstream_uri(uri)
            if upstream is not None:
                matched.append((mount, upstream))
        return matched


class MCPProxyServer(MCPServer):
    """``MCPServer`` subclass dynamically forwarding MCP protocol requests to an upstream server or client."""

    def __init__(
        self,
        target: Any,
        *,
        name: str | None = None,
        version: str = "0.1.0",
        instructions: str | None = None,
        namespace: str | None = None,
        separator: str = "_",
        config: MCPConfig | None = None,
        bindings: "MCPBindingsConfig | None" = None,
        middleware: "Sequence[MCPMiddleware]" = (),
        bearer_token: str | None = None,
        headers: Mapping[str, str] | None = None,
        timeout_s: float = 30.0,
        transport: Callable[..., Any] | None = None,
        http_client: "AsyncHttpClient | None" = None,
        protocol_version: str = MCP_PROTOCOL_VERSION,
        mode: MCPMode | None = None,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
    ) -> None:
        backend, default_name, upstream_server = _resolve_proxy_target(
            target,
            bearer_token=bearer_token,
            headers=headers,
            timeout_s=timeout_s,
            transport=transport,
            http_client=http_client,
            protocol_version=protocol_version,
            mode=mode,
        )
        super().__init__(
            name or default_name,
            version=version,
            instructions=instructions,
            config=config,
            bindings=bindings,
            middleware=middleware,
        )
        mount = ProxyMount(
            backend,
            namespace=namespace,
            separator=separator,
            include_tags=include_tags,
            exclude_tags=exclude_tags,
            upstream_server=upstream_server,
        )
        dispatcher = ProxyDispatcher((mount,))
        self._composable_core.attach_proxy_dispatcher(dispatcher)
        self._proxy_target: Any = target
        self._primary_mount: ProxyMount = mount
        if upstream_server is not None and upstream_server not in self._mounted_servers:
            self._mounted_servers.append(upstream_server)

    @property
    def upstream_target(self) -> Any:
        """Return the original upstream target passed when creating this proxy."""
        return self._proxy_target

    @property
    def namespace(self) -> str | None:
        """Return the optional namespace applied to proxied upstream components."""
        return self._primary_mount.namespace

    @property
    def separator(self) -> str:
        """Return the separator used between namespace and proxied names."""
        return self._primary_mount.separator


def create_proxy_server(
    target: Any,
    *,
    name: str | None = None,
    version: str = "0.1.0",
    instructions: str | None = None,
    namespace: str | None = None,
    separator: str = "_",
    config: MCPConfig | None = None,
    bindings: "MCPBindingsConfig | None" = None,
    middleware: "Sequence[MCPMiddleware]" = (),
    bearer_token: str | None = None,
    headers: Mapping[str, str] | None = None,
    timeout_s: float = 30.0,
    transport: Callable[..., Any] | None = None,
    http_client: "AsyncHttpClient | None" = None,
    protocol_version: str = MCP_PROTOCOL_VERSION,
    mode: MCPMode | None = None,
    include_tags: Collection[str] | None = None,
    exclude_tags: Collection[str] | None = None,
) -> MCPProxyServer:
    """Create an ``MCPProxyServer`` forwarding MCP operations to ``target``."""
    return MCPProxyServer(
        target,
        name=name,
        version=version,
        instructions=instructions,
        namespace=namespace,
        separator=separator,
        config=config,
        bindings=bindings,
        middleware=middleware,
        bearer_token=bearer_token,
        headers=headers,
        timeout_s=timeout_s,
        transport=transport,
        http_client=http_client,
        protocol_version=protocol_version,
        mode=mode,
        include_tags=include_tags,
        exclude_tags=exclude_tags,
    )


def install_proxy_mount(
    host: MCPServer,
    target: Any,
    *,
    namespace: str | None = None,
    separator: str = "_",
    include_tags: Collection[str] | None = None,
    exclude_tags: Collection[str] | None = None,
) -> ProxyMount:
    """Attach a live ``ProxyMount`` onto ``host`` and emit ``list_changed`` + ETag invalidation."""
    backend, default_name, upstream_server = _resolve_proxy_target(target)
    mount = ProxyMount(
        backend,
        namespace=namespace,
        separator=separator,
        include_tags=include_tags,
        exclude_tags=exclude_tags,
        upstream_server=upstream_server,
    )
    dispatcher = cast("ProxyDispatcher | None", host._composable_core._proxy_dispatcher)
    if dispatcher is None:
        dispatcher = ProxyDispatcher((mount,))
        host._composable_core.attach_proxy_dispatcher(dispatcher)
    else:
        dispatcher.add_mount(mount)
        host._composable_core._pages.clear()
    token = f"proxy:{default_name}:{namespace or ''}:{len(dispatcher.mounts)}"
    host.registry.notify_external_change(token)
    return mount


def _resolve_proxy_target(
    target: Any,
    *,
    bearer_token: str | None = None,
    headers: Mapping[str, str] | None = None,
    timeout_s: float = 30.0,
    transport: Callable[..., Any] | None = None,
    http_client: "AsyncHttpClient | None" = None,
    protocol_version: str = MCP_PROTOCOL_VERSION,
    mode: MCPMode | None = None,
) -> tuple[_ProxyBackend, str, MCPServer | None]:
    if isinstance(target, MCPServer):
        return _CoreProxyBackend(target.core, server=target), f"{target.name}-proxy", target
    if isinstance(target, MCPCore):
        return _CoreProxyBackend(target), f"{target.config.server_name}-proxy", None
    if isinstance(target, str):
        parsed = urlsplit(target.strip())
        if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname:
            msg = f"Invalid upstream MCP proxy URL {target!r}; expected an http:// or https:// URL"
            raise ValueError(msg)
        client = MCPStreamableHttpClient(
            target.strip(),
            protocol_version=protocol_version,
            bearer_token=bearer_token,
            timeout_s=timeout_s,
            transport=transport,
            mode=mode,
            client=http_client,
            headers=headers,
        )
        return _ClientProxyBackend(client, owns_client=True), f"{parsed.hostname}-proxy", None
    if isinstance(target, MCPStreamableHttpClient) or (
        callable(getattr(target, "list_tools", None)) and callable(getattr(target, "call_tool", None))
    ):
        return _ClientProxyBackend(target, owns_client=False), "mcp-proxy", None
    msg = (
        f"Unsupported MCP proxy target {type(target).__name__!r}; expected MCPServer, MCPCore, "
        "MCPStreamableHttpClient, http(s) URL string, or a client implementing list_tools/call_tool"
    )
    raise TypeError(msg)


def _fork_upstream_context(context: AgentContext | None) -> AgentContext:
    if context is None:
        return AgentContext()
    filtered_meta = {
        k: v
        for k, v in context.metadata.items()
        if k not in {"mcp_session_id", "mcp_stateless_mode", "mcp_http_transport", "mcp_response_etag"}
    }
    return AgentContext(
        identity=context.identity,
        turn_id=context.turn_id,
        progress_reporter=context.progress_reporter,
        cancellation_token=context.cancellation_token,
        trace_context=context.trace_context,
        metadata=filtered_meta,
        meta=context.meta,
    )


def _extract_wire_tags(item: Mapping[str, Any] | None) -> frozenset[str]:
    if not isinstance(item, Mapping):
        return frozenset()
    raw_tags = item.get("tags")
    if isinstance(raw_tags, Collection) and not isinstance(raw_tags, (str, bytes)):
        return coerce_tags(raw_tags)
    meta = item.get("_meta")
    if isinstance(meta, Mapping):
        meta_tags = meta.get("tags")
        if isinstance(meta_tags, Collection) and not isinstance(meta_tags, (str, bytes)):
            return coerce_tags(meta_tags)
    return frozenset()


def _client_error_to_jsonrpc(exc: MCPClientError) -> JSONRPCException:
    code = exc.code if isinstance(exc.code, int) and not isinstance(exc.code, bool) else INTERNAL_ERROR
    return JSONRPCException(JSONRPCError(code=code, message=str(exc), data=exc.data))


def _accepts_cursor_arg(fn: Callable[..., Any]) -> bool:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    return any(
        param.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
        or (
            param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
            and param.name != "self"
        )
        for param in sig.parameters.values()
    )


def _extract_page_items(page: Any, field: str) -> tuple[Sequence[Any], str | None]:
    if isinstance(page, Mapping):
        raw_items = page.get(field)
        items = raw_items if isinstance(raw_items, Sequence) and not isinstance(raw_items, (str, bytes)) else ()
        raw_next = page.get("nextCursor")
        next_cursor = raw_next if isinstance(raw_next, str) and raw_next else None
        return items, next_cursor
    if isinstance(page, Sequence) and not isinstance(page, (str, bytes)):
        return page, None
    attr_items = getattr(page, field, None)
    if isinstance(attr_items, Sequence) and not isinstance(attr_items, (str, bytes)):
        raw_next = getattr(page, "next_cursor", getattr(page, "nextCursor", None))
        return attr_items, raw_next if isinstance(raw_next, str) and raw_next else None
    return (), None


def _normalize_tool_item(raw: Any) -> dict[str, Any] | None:
    if isinstance(raw, Mapping):
        name = raw.get("name")
        if not isinstance(name, str) or not name:
            return None
        item = dict(raw)
        if "inputSchema" not in item:
            item["inputSchema"] = dict(item.pop("input_schema", {"type": "object", "properties": {}}))
        return item
    if isinstance(raw, Tool):
        raw = raw.spec
    if isinstance(raw, ToolSpec):
        item = {
            "name": raw.name,
            "title": raw.title,
            "description": raw.description,
            "inputSchema": dict(raw.input_schema),
        }
        if raw.output_schema is not None:
            item["outputSchema"] = dict(raw.output_schema)
        annotations = raw.annotations.to_mcp_dict()
        if annotations:
            item["annotations"] = annotations
        if raw.icons:
            item["icons"] = [icon.to_mcp_dict() for icon in raw.icons]
        if raw.meta:
            item["_meta"] = dict(raw.meta)
        return item
    name = getattr(raw, "name", None)
    if isinstance(name, str) and name:
        schema = getattr(raw, "input_schema", getattr(raw, "inputSchema", {"type": "object", "properties": {}}))
        return {
            "name": name,
            "description": str(getattr(raw, "description", "") or ""),
            "inputSchema": dict(schema) if isinstance(schema, Mapping) else {"type": "object", "properties": {}},
        }
    return None


def _normalize_resource_item(raw: Any) -> dict[str, Any] | None:
    if isinstance(raw, Mapping):
        uri = raw.get("uri")
        if not isinstance(uri, str) or not uri:
            return None
        return dict(raw)
    if isinstance(raw, ResourceEntry):
        item: dict[str, Any] = {
            "uri": raw.uri,
            "name": raw.name,
            "description": raw.description,
            "mimeType": raw.mimeType,
        }
        if raw.title:
            item["title"] = raw.title
        if raw.icons:
            item["icons"] = [icon.to_mcp_dict() for icon in raw.icons]
        if raw.meta:
            item["_meta"] = dict(raw.meta)
        return item
    uri = getattr(raw, "uri", None)
    if isinstance(uri, str) and uri:
        return {
            "uri": uri,
            "name": str(getattr(raw, "name", uri)),
            "description": str(getattr(raw, "description", "") or ""),
            "mimeType": str(getattr(raw, "mime_type", getattr(raw, "mimeType", "text/plain"))),
        }
    return None


def _normalize_template_item(raw: Any) -> dict[str, Any] | None:
    if isinstance(raw, Mapping):
        uri_t = raw.get("uriTemplate") or raw.get("uri_template")
        if not isinstance(uri_t, str) or not uri_t:
            return None
        item = dict(raw)
        item["uriTemplate"] = uri_t
        return item
    if isinstance(raw, ResourceTemplateEntry):
        entry_dict: dict[str, Any] = {
            "uriTemplate": raw.uriTemplate,
            "name": raw.name,
            "description": raw.description,
            "mimeType": raw.mimeType,
        }
        if raw.title:
            entry_dict["title"] = raw.title
        if raw.icons:
            entry_dict["icons"] = [icon.to_mcp_dict() for icon in raw.icons]
        if raw.meta:
            entry_dict["_meta"] = dict(raw.meta)
        return entry_dict
    uri_t = getattr(raw, "uri_template", getattr(raw, "uriTemplate", None))
    if isinstance(uri_t, str) and uri_t:
        return {
            "uriTemplate": uri_t,
            "name": str(getattr(raw, "name", uri_t)),
            "description": str(getattr(raw, "description", "") or ""),
            "mimeType": str(getattr(raw, "mime_type", getattr(raw, "mimeType", "text/plain"))),
        }
    return None


def _normalize_prompt_item(raw: Any) -> dict[str, Any] | None:
    if isinstance(raw, Mapping):
        name = raw.get("name")
        if not isinstance(name, str) or not name:
            return None
        return dict(raw)
    if isinstance(raw, PromptEntry):
        item: dict[str, Any] = {
            "name": raw.name,
            "description": raw.description,
            "arguments": [
                {"name": arg.name, "description": arg.description, "required": arg.required} for arg in raw.arguments
            ],
        }
        if raw.title:
            item["title"] = raw.title
        if raw.icons:
            item["icons"] = [icon.to_mcp_dict() for icon in raw.icons]
        if raw.meta:
            item["_meta"] = dict(raw.meta)
        return item
    name = getattr(raw, "name", None)
    if isinstance(name, str) and name:
        return {
            "name": name,
            "description": str(getattr(raw, "description", "") or ""),
            "arguments": list(getattr(raw, "arguments", ())),
        }
    return None


def _normalize_tool_call_result(core: MCPCore, raw: Any) -> dict[str, Any]:
    if isinstance(raw, Mapping) and "content" in raw:
        out: dict[str, Any] = {
            "content": list(raw["content"]) if isinstance(raw["content"], Sequence) else [],
            "isError": bool(raw.get("isError", False)),
        }
        if "structuredContent" in raw and raw["structuredContent"] is not None:
            out["structuredContent"] = raw["structuredContent"]
        return out
    if isinstance(raw, ToolCallOutput):
        return core._format_tool_output(raw, is_error=raw.isError)
    if hasattr(raw, "content") and (hasattr(raw, "is_error") or hasattr(raw, "isError")):
        raw_content = getattr(raw, "content", ())
        blocks: list[dict[str, Any]] = []
        for entry in raw_content:
            if isinstance(entry, Mapping):
                blocks.append(dict(entry))
            else:
                blocks.append(core._format_content(entry))
        is_err = bool(getattr(raw, "is_error", getattr(raw, "isError", False)))
        structured = getattr(raw, "structured_content", getattr(raw, "structuredContent", None))
        out = {"content": blocks, "isError": is_err}
        if structured is not None:
            out["structuredContent"] = structured
        return out
    return core._format_tool_output(raw, is_error=False)


def _normalize_read_resource_result(
    raw: Any,
    *,
    requested_uri: str,
    mount: ProxyMount,
) -> dict[str, Any]:
    if isinstance(raw, Mapping) and isinstance(raw.get("contents"), Sequence):
        contents: list[dict[str, Any]] = []
        for item in raw["contents"]:
            if not isinstance(item, Mapping):
                continue
            copied = dict(item)
            item_uri = copied.get("uri")
            if isinstance(item_uri, str) and item_uri:
                copied["uri"] = mount.external_uri(item_uri)
            else:
                copied["uri"] = requested_uri
            contents.append(copied)
        return {"contents": contents}
    if isinstance(raw, (bytes, bytearray, memoryview)):
        raw_bytes = raw.tobytes() if isinstance(raw, memoryview) else bytes(raw)
        return {
            "contents": [
                {
                    "uri": requested_uri,
                    "mimeType": "application/octet-stream",
                    "blob": base64.b64encode(raw_bytes).decode("ascii"),
                }
            ]
        }
    return {
        "contents": [
            {
                "uri": requested_uri,
                "mimeType": "text/plain",
                "text": raw if isinstance(raw, str) else str(raw),
            }
        ]
    }


def _normalize_get_prompt_result(core: MCPCore, raw: Any) -> dict[str, Any]:
    if isinstance(raw, Mapping) and isinstance(raw.get("messages"), Sequence):
        messages: list[dict[str, Any]] = []
        for msg_item in raw["messages"]:
            if isinstance(msg_item, PromptMessage):
                messages.append({"role": msg_item.role, "content": core._format_content(msg_item.content)})
            elif isinstance(msg_item, Mapping):
                messages.append(dict(msg_item))
        return {
            "description": str(raw.get("description") or ""),
            "messages": messages,
        }
    coerced = coerce_prompt_messages(raw)
    formatted_msgs: list[dict[str, Any]] = []
    for item in coerced:
        if isinstance(item, PromptMessage):
            formatted_msgs.append({"role": item.role, "content": core._format_content(item.content)})
        else:
            formatted_msgs.append(dict(item))
    return {"description": "", "messages": formatted_msgs}
