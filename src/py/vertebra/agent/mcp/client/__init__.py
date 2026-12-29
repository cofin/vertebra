"""Model Context Protocol clients, multi-transport facade, typed results, and routing header helpers."""

from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from typing import Any, Self, cast

from vertebra.agent.core.validation import require_positive_finite, require_positive_int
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
from vertebra.utils.http_client import AsyncHttpClient
from vertebra.utils.module_loader import import_module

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


class MCPClient:
    """Unified multi-transport Model Context Protocol client facade.

    Automatically resolves the appropriate ``MCPTransport`` from ``target``:

    - ``MCPServer``, ``MCPCore``, or ``MCPHttpHandler`` -> ``InMemoryMCPTransport``
    - ``StdioServerConfig`` or explicit command sequence -> ``StdioMCPTransport``
    - ``http://`` or ``https://`` URL string -> ``MCPStreamableHttpClient``
    - ``{"mcpServers": {...}}`` config mapping -> ``MultiServerMCPTransport``
    - Any explicit ``MCPTransport`` instance directly
    """

    __slots__ = ("_include_output_schema", "_max_output_schema_chars", "_transport")

    def __init__(
        self,
        target: Any,
        *,
        sampling_handler: _InputHandler | None = None,
        elicitation_handler: _InputHandler | None = None,
        roots: RootsSpec | None = None,
        log_handler: _Observer | None = None,
        progress_handler: _Observer | None = None,
        event_handler: _Observer | None = None,
        headers: Mapping[str, str] | None = None,
        token_provider: Callable[[], str | Awaitable[str | None] | None] | None = None,
        allowed_hosts: Sequence[str] | None = None,
        allow_private_addresses: bool = False,
        max_message_bytes: int = 4_194_304,
        timeout_s: float = 30.0,
        allow_stdio: bool = False,
        mode: MCPMode | None = None,
        http_client: AsyncHttpClient | None = None,
        http_transport: Callable[..., Any] | Mapping[str, Callable[..., Any]] | None = None,
        on_notification: _Observer | None = None,
        include_output_schema: bool = False,
        max_output_schema_chars: int = MAX_OUTPUT_SCHEMA_CHARS,
    ) -> None:
        validated_timeout = require_positive_finite(timeout_s, "timeout_s")
        validated_max_bytes = require_positive_int(max_message_bytes, "max_message_bytes")
        validated_max_output_schema_chars = require_positive_int(max_output_schema_chars, "max_output_schema_chars")
        self._include_output_schema = bool(include_output_schema)
        self._max_output_schema_chars = validated_max_output_schema_chars
        self._transport: MCPTransport = self._resolve_transport(
            target,
            sampling_handler=sampling_handler,
            elicitation_handler=elicitation_handler,
            roots=roots,
            log_handler=log_handler,
            progress_handler=progress_handler,
            event_handler=event_handler,
            headers=headers,
            token_provider=token_provider,
            allowed_hosts=allowed_hosts,
            allow_private_addresses=allow_private_addresses,
            max_message_bytes=validated_max_bytes,
            timeout_s=validated_timeout,
            allow_stdio=allow_stdio,
            mode=mode,
            http_client=http_client,
            http_transport=http_transport,
            on_notification=on_notification,
            include_output_schema=self._include_output_schema,
            max_output_schema_chars=validated_max_output_schema_chars,
        )

    @property
    def transport(self) -> MCPTransport:
        """Return the underlying resolved ``MCPTransport`` instance."""
        return self._transport

    async def __aenter__(self) -> Self:
        await self._transport.__aenter__()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self._transport.__aexit__(*exc_info)

    async def initialize(self) -> dict[str, Any]:
        """Initialize or discover the connected MCP server."""
        return await self._transport.initialize()

    async def list_tools(
        self,
        cursor: str | None = None,
        *,
        include_output_schema: bool | None = None,
    ) -> dict[str, Any]:
        """List available tools from the connected MCP server."""
        effective_include = (
            self._include_output_schema if include_output_schema is None else bool(include_output_schema)
        )
        if isinstance(self._transport, MCPStreamableHttpClient):
            return await self._transport.list_tools(cursor=cursor, include_output_schema=effective_include)
        result = await self._transport.list_tools(cursor=cursor)
        return sanitize_tools_list_result(
            result,
            include_output_schema=effective_include,
            max_chars=self._max_output_schema_chars,
        )

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        _meta: dict[str, Any] | None = None,
    ) -> CallToolResult:
        """Invoke a named tool and return a typed ``CallToolResult``."""
        raw = await self._transport.call_tool(name, arguments, _meta)
        if isinstance(raw, CallToolResult):
            return raw
        return CallToolResult.from_raw(raw)

    async def list_resources(self, cursor: str | None = None) -> dict[str, Any]:
        """List available static resources."""
        return await self._transport.list_resources(cursor=cursor)

    async def read_resource(self, uri: str) -> dict[str, Any]:
        """Read a resource by URI."""
        return await self._transport.read_resource(uri)

    async def list_resource_templates(self, cursor: str | None = None) -> dict[str, Any]:
        """List available resource URI templates."""
        return await self._transport.list_resource_templates(cursor=cursor)

    async def subscribe_resource(self, uri: str) -> dict[str, Any]:
        """Subscribe to updates for ``uri``."""
        return await self._transport.subscribe_resource(uri)

    async def unsubscribe_resource(self, uri: str) -> dict[str, Any]:
        """Unsubscribe from updates for ``uri``."""
        return await self._transport.unsubscribe_resource(uri)

    async def list_prompts(self, cursor: str | None = None) -> dict[str, Any]:
        """List available prompt templates."""
        return await self._transport.list_prompts(cursor=cursor)

    async def get_prompt(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        """Retrieve and render a named prompt template."""
        return await self._transport.get_prompt(name, arguments)

    async def complete(self, ref: Mapping[str, Any], argument: Mapping[str, Any]) -> dict[str, Any]:
        """Request argument completion suggestions."""
        return await self._transport.complete(ref, argument)

    async def ping(self) -> dict[str, Any]:
        """Probe liveness of the connected MCP server."""
        return await self._transport.ping()

    async def set_logging_level(self, level: str) -> dict[str, Any]:
        """Set the minimum MCP log severity emitted by the connected server."""
        return cast("dict[str, Any]", await self._require_transport_method("set_logging_level")(level))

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
        """Stream server notifications matching the requested subscription filter."""
        async for frame in self._transport.subscriptions_listen(
            notifications,
            resource_subscriptions=resource_subscriptions,
            tools_list_changed=tools_list_changed,
            resources_list_changed=resources_list_changed,
            prompts_list_changed=prompts_list_changed,
            task_ids=task_ids,
        ):
            yield frame

    async def list_events(self, cursor: str | None = None) -> dict[str, Any]:
        """List available MCP event types and their delivery modes."""
        return cast("dict[str, Any]", await self._require_transport_method("list_events")(cursor=cursor))

    async def poll_events(
        self,
        name: str,
        *,
        arguments: Mapping[str, Any] | None = None,
        cursor: str | None = None,
        max_events: int | None = None,
        max_age_ms: int | None = None,
    ) -> dict[str, Any]:
        """Poll for event occurrences after an optional signed cursor."""
        return cast(
            "dict[str, Any]",
            await self._require_transport_method("poll_events")(
                name,
                arguments=arguments,
                cursor=cursor,
                max_events=max_events,
                max_age_ms=max_age_ms,
            ),
        )

    async def subscribe_events(
        self,
        name: str,
        *,
        arguments: Mapping[str, Any] | None = None,
        cursor: str | None = None,
        max_age_ms: int | None = None,
    ) -> dict[str, Any]:
        """Subscribe to push delivery for ``name``."""
        return cast(
            "dict[str, Any]",
            await self._require_transport_method("subscribe_events")(
                name, arguments=arguments, cursor=cursor, max_age_ms=max_age_ms
            ),
        )

    async def unsubscribe_events(self, subscription_id: str) -> dict[str, Any]:
        """Unsubscribe from an active push event subscription."""
        return cast("dict[str, Any]", await self._require_transport_method("unsubscribe_events")(subscription_id))

    async def stream_events(
        self,
        name: str | None = None,
        *,
        subscription_id: str | None = None,
        arguments: Mapping[str, Any] | None = None,
        cursor: str | None = None,
        max_age_ms: int | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Stream pushed MCP event notifications from ``events/stream``."""
        caller = self._require_transport_method("stream_events")
        async for frame in caller(
            name,
            subscription_id=subscription_id,
            arguments=arguments,
            cursor=cursor,
            max_age_ms=max_age_ms,
        ):
            yield frame

    async def aclose(self) -> None:
        """Close the underlying transport and release all resources."""
        await self._transport.aclose()

    def _require_transport_method(self, name: str) -> Callable[..., Any]:
        method = getattr(self._transport, name, None)
        if not callable(method):
            msg = f"Transport {type(self._transport).__name__} does not support {name}"
            raise MCPClientError(msg)
        return cast("Callable[..., Any]", method)

    @staticmethod
    def _resolve_transport(
        target: Any,
        *,
        sampling_handler: _InputHandler | None,
        elicitation_handler: _InputHandler | None,
        roots: RootsSpec | None,
        log_handler: _Observer | None,
        progress_handler: _Observer | None,
        event_handler: _Observer | None,
        headers: Mapping[str, str] | None,
        token_provider: Callable[[], str | Awaitable[str | None] | None] | None,
        allowed_hosts: Sequence[str] | None,
        allow_private_addresses: bool,
        max_message_bytes: int,
        timeout_s: float,
        allow_stdio: bool,
        mode: MCPMode | None,
        http_client: AsyncHttpClient | None,
        http_transport: Callable[..., Any] | Mapping[str, Callable[..., Any]] | None,
        on_notification: _Observer | None,
        include_output_schema: bool,
        max_output_schema_chars: int,
    ) -> MCPTransport:
        if isinstance(target, MCPTransport):
            return target
        if isinstance(target, str):
            validate_mcp_server_url(
                target,
                allowed_hosts=allowed_hosts,
                allow_private_addresses=allow_private_addresses,
            )
            single_http_transport = http_transport if callable(http_transport) else None
            if http_transport is not None and single_http_transport is None:
                msg = "http_transport must be callable when connecting to a single HTTP URL"
                raise TypeError(msg)
            return MCPStreamableHttpClient(
                target,
                mode=mode or "auto",
                timeout_s=timeout_s,
                transport=single_http_transport,
                client=http_client,
                headers=headers,
                token_provider=token_provider,
                sampling_handler=sampling_handler,
                elicitation_handler=elicitation_handler,
                roots=roots,
                log_handler=log_handler,
                progress_handler=progress_handler,
                event_handler=event_handler,
                on_notification=on_notification,
                allowed_hosts=allowed_hosts,
                allow_private_addresses=allow_private_addresses,
                include_output_schema=include_output_schema,
                max_output_schema_chars=max_output_schema_chars,
            )
        if isinstance(target, Mapping):
            if "mcpServers" not in target:
                msg = "MCPClient mapping target must contain an 'mcpServers' configuration mapping"
                raise ValueError(msg)
            multi_mod = import_module("vertebra.agent.mcp.transports.multi")
            return cast(
                "MCPTransport",
                multi_mod.MultiServerMCPTransport(
                    target,
                    allow_stdio=allow_stdio,
                    sampling_handler=sampling_handler,
                    elicitation_handler=elicitation_handler,
                    roots=roots,
                    log_handler=log_handler,
                    progress_handler=progress_handler,
                    on_notification=on_notification,
                    headers=headers,
                    token_provider=token_provider,
                    allowed_hosts=allowed_hosts,
                    allow_private_addresses=allow_private_addresses,
                    max_message_bytes=max_message_bytes,
                    timeout_s=timeout_s,
                    http_client=http_client,
                    http_transport=http_transport,
                ),
            )
        stdio_mod = import_module("vertebra.agent.mcp.transports.stdio")
        if isinstance(target, (stdio_mod.StdioServerConfig, list, tuple)):
            return cast(
                "MCPTransport",
                stdio_mod.StdioMCPTransport(
                    target,
                    timeout_s=timeout_s,
                    max_message_bytes=max_message_bytes,
                    sampling_handler=sampling_handler,
                    elicitation_handler=elicitation_handler,
                    roots=roots,
                    log_handler=log_handler,
                    progress_handler=progress_handler,
                    on_notification=on_notification,
                ),
            )
        memory_mod = import_module("vertebra.agent.mcp.transports.memory")
        if memory_mod.is_in_memory_target(target):
            return cast(
                "MCPTransport",
                memory_mod.InMemoryMCPTransport(
                    target,
                    sampling_handler=sampling_handler,
                    elicitation_handler=elicitation_handler,
                    roots=roots,
                    log_handler=log_handler,
                    progress_handler=progress_handler,
                    on_notification=on_notification,
                    timeout_s=timeout_s,
                ),
            )
        msg = f"Unsupported MCPClient target type: {type(target).__name__}"
        raise TypeError(msg)
