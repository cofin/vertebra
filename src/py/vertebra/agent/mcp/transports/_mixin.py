"""Shared MCP client transport method mixin and pagination helpers."""

from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from vertebra.agent.mcp.client.models import (
    _MAX_PAGINATION_PAGES,
    MAX_OUTPUT_SCHEMA_CHARS,
    MCPClientError,
    sanitize_tools_list_result,
)
from vertebra.agent.mcp.models import MCP_LOG_LEVELS

__all__ = (
    "_MCPTransportMethodsMixin",
    "collect_paginated_items",
    "validate_mcp_log_level",
)


def validate_mcp_log_level(level: str) -> None:
    """Validate that ``level`` is a recognized MCP logging severity."""
    if level not in MCP_LOG_LEVELS:
        msg = f"Invalid MCP log level {level!r}; expected one of {', '.join(MCP_LOG_LEVELS)}"
        raise ValueError(msg)


async def collect_paginated_items(
    lister: Callable[[str | None], Awaitable[dict[str, Any]]],
    field: str,
    *,
    max_pages: int = _MAX_PAGINATION_PAGES,
    cycle_error: str = "Cyclic pagination cursor detected",
    limit_error: str | None = None,
) -> list[Any]:
    """Exhaust cursor-paginated MCP catalog pages into a single list."""
    collected: list[Any] = []
    cursor: str | None = None
    seen_cursors: set[str] = set()
    for _ in range(max_pages):
        page = await lister(cursor)
        items = page.get(field)
        if isinstance(items, list):
            collected.extend(items)
        next_cursor = page.get("nextCursor")
        if not isinstance(next_cursor, str) or not next_cursor:
            return collected
        if next_cursor in seen_cursors:
            raise MCPClientError(cycle_error)
        seen_cursors.add(next_cursor)
        cursor = next_cursor
    raise MCPClientError(limit_error or f"Pagination exceeded maximum of {max_pages} pages")


class _MCPTransportMethodsMixin:
    """Shared typed MCP RPC methods implemented over a transport's ``_transport_rpc`` hook."""

    __slots__ = ()

    async def _transport_rpc(
        self,
        method: str,
        params: dict[str, Any],
        *,
        enable_progress: bool = False,
    ) -> dict[str, Any]:
        raise NotImplementedError

    def _default_include_output_schema(self) -> bool | None:
        return None

    def _max_output_schema_chars_limit(self) -> int:
        return MAX_OUTPUT_SCHEMA_CHARS

    def _prepare_tool_call_meta(self, _meta: dict[str, Any] | None) -> dict[str, Any] | None:
        return dict(_meta) if _meta else None

    async def _after_subscribe_resource(self) -> None:
        return None

    async def list_tools(
        self,
        cursor: str | None = None,
        *,
        include_output_schema: bool | None = None,
    ) -> dict[str, Any]:
        """List available tools from the connected MCP server."""
        result = await self._transport_rpc("tools/list", {"cursor": cursor} if cursor else {})
        effective_include = (
            self._default_include_output_schema() if include_output_schema is None else bool(include_output_schema)
        )
        if effective_include is None:
            return result
        return sanitize_tools_list_result(
            result,
            include_output_schema=effective_include,
            max_chars=self._max_output_schema_chars_limit(),
        )

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        _meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Invoke a named tool and return the raw MCP result mapping."""
        params: dict[str, Any] = {"name": name, "arguments": arguments or {}}
        prepared_meta = self._prepare_tool_call_meta(_meta)
        if prepared_meta:
            params["_meta"] = prepared_meta
        return await self._transport_rpc("tools/call", params, enable_progress=True)

    async def list_resources(self, cursor: str | None = None) -> dict[str, Any]:
        """List available static resources."""
        return await self._transport_rpc("resources/list", {"cursor": cursor} if cursor else {})

    async def read_resource(self, uri: str) -> dict[str, Any]:
        """Read a resource by URI."""
        return await self._transport_rpc("resources/read", {"uri": uri}, enable_progress=True)

    async def list_resource_templates(self, cursor: str | None = None) -> dict[str, Any]:
        """List available resource URI templates."""
        return await self._transport_rpc("resources/templates/list", {"cursor": cursor} if cursor else {})

    async def subscribe_resource(self, uri: str) -> dict[str, Any]:
        """Subscribe to resource updates for ``uri``."""
        result = await self._transport_rpc("resources/subscribe", {"uri": uri})
        await self._after_subscribe_resource()
        return result

    async def unsubscribe_resource(self, uri: str) -> dict[str, Any]:
        """Unsubscribe from resource updates for ``uri``."""
        return await self._transport_rpc("resources/unsubscribe", {"uri": uri})

    async def list_prompts(self, cursor: str | None = None) -> dict[str, Any]:
        """List available prompt templates."""
        return await self._transport_rpc("prompts/list", {"cursor": cursor} if cursor else {})

    async def get_prompt(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        """Render a named prompt template."""
        return await self._transport_rpc(
            "prompts/get", {"name": name, "arguments": arguments or {}}, enable_progress=True
        )

    async def complete(self, ref: Mapping[str, Any], argument: Mapping[str, Any]) -> dict[str, Any]:
        """Request argument completion suggestions via ``completion/complete``."""
        return await self._transport_rpc("completion/complete", {"ref": dict(ref), "argument": dict(argument)})

    async def ping(self) -> dict[str, Any]:
        """Probe liveness of the connected MCP server via ``ping``."""
        return await self._transport_rpc("ping", {})

    async def set_logging_level(self, level: str) -> dict[str, Any]:
        """Set the minimum MCP log severity emitted by the connected server via ``logging/setLevel``."""
        validate_mcp_log_level(level)
        return await self._transport_rpc("logging/setLevel", {"level": level})
