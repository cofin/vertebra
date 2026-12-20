"""Shared MCP client transport method mixin and notification worker helpers."""

import asyncio
import logging
from collections.abc import Mapping
from typing import Any, Final

from vertebra.agent.mcp.client.models import (
    MAX_OUTPUT_SCHEMA_CHARS,
    _dispatch_client_notification,
    _Observer,
    sanitize_tools_list_result,
)
from vertebra.agent.mcp.models import MCP_LOG_LEVELS

__all__ = (
    "MAX_SERVER_REQUEST_TASKS",
    "_MCPTransportMethodsMixin",
    "_NotificationQueue",
    "validate_mcp_log_level",
)

MAX_SERVER_REQUEST_TASKS: Final = 64


def validate_mcp_log_level(level: str) -> None:
    """Validate that ``level`` is a recognized MCP logging severity."""
    if level not in MCP_LOG_LEVELS:
        msg = f"Invalid MCP log level {level!r}; expected one of {', '.join(MCP_LOG_LEVELS)}"
        raise ValueError(msg)


class _NotificationQueue:
    """Bounded FIFO queue and lazy background worker for MCP client notification callbacks."""

    __slots__ = (
        "_closed",
        "_label",
        "_log_handler",
        "_logger",
        "_on_notification",
        "_progress_handler",
        "_queue",
        "_task",
    )

    def __init__(
        self,
        *,
        maxsize: int,
        label: str,
        logger: logging.Logger,
        log_handler: _Observer | None,
        progress_handler: _Observer | None,
        on_notification: _Observer | None,
    ) -> None:
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=maxsize)
        self._label = label
        self._logger = logger
        self._log_handler = log_handler
        self._progress_handler = progress_handler
        self._on_notification = on_notification
        self._task: asyncio.Task[None] | None = None
        self._closed = False

    def enqueue(self, frame: dict[str, Any]) -> None:
        """Enqueue ``frame`` for ordered callback delivery unless closed or unsubscribed."""
        if self._closed:
            return
        if self._log_handler is None and self._progress_handler is None and self._on_notification is None:
            return
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run())
        try:
            self._queue.put_nowait(frame)
        except asyncio.QueueFull:
            self._logger.warning(
                "%s notification queue full; dropping notification %s",
                self._label,
                frame.get("method"),
            )

    def close_and_take_task(self) -> asyncio.Task[None] | None:
        """Mark the queue closed so no new worker spawns and return the active task, if any."""
        self._closed = True
        task, self._task = self._task, None
        return task

    async def _run(self) -> None:
        while not self._closed:
            frame = await self._queue.get()
            try:
                await _dispatch_client_notification(
                    frame,
                    log_handler=self._log_handler,
                    progress_handler=self._progress_handler,
                    on_notification=self._on_notification,
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                self._logger.warning("%s notification callback failed", self._label, exc_info=True)


class _MCPTransportMethodsMixin:
    """Shared typed MCP RPC methods implemented over a transport's ``_transport_rpc`` hook."""

    __slots__ = ()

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
