"""Streamable HTTP transport for MCP requests, notifications, and subscriptions."""

import asyncio
import contextlib
import logging
import secrets
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Coroutine, Mapping, Sequence
from typing import Any, Self, cast

import msgspec

from vertebra import __version__
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.validation import require_non_negative_int, require_positive_finite, require_positive_int
from vertebra.agent.mcp.client.models import (
    _INPUT_METHODS,
    _MAX_PAGINATION_PAGES,
    _SKILLS,
    _STATELESS_ERRORS,
    _TASKS,
    MAX_OUTPUT_SCHEMA_CHARS,
    MCPClientError,
    MCPInputPending,
    MCPMode,
    MCPTask,
    RootsSpec,
    _build_handlers_and_capabilities,
    _build_listen_notifications,
    _dispatch_client_notification,
    _events,
    _header,
    _InputHandler,
    _invoke_server_request_handler,
    _Observer,
    _read_all_bytes,
    _response_envelope,
    _result,
    _transport_accepts_http_method,
    mcp_request_headers,
    validate_mcp_server_url,
)
from vertebra.agent.mcp.models import (
    MCP_PROTOCOL_VERSION,
    MCP_SESSION_PROTOCOL_VERSION,
    SESSION_PROTOCOL_VERSIONS,
)
from vertebra.agent.mcp.mrtr import MCPInputRequest, check_request, check_response
from vertebra.agent.mcp.protocol import (
    MCPParameterHeaders,
    compile_mcp_parameter_headers,
    mcp_parameter_headers,
    stateless_request_meta,
)
from vertebra.agent.mcp.transports._mixin import MAX_SERVER_REQUEST_TASKS, _MCPTransportMethodsMixin
from vertebra.utils.concurrency import fail_after, shield_cleanup
from vertebra.utils.http_client import AsyncHttpClient, HttpResponseStream
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = ("MCPStreamableHttpClient",)


logger = logging.getLogger(__name__)


class MCPStreamableHttpClient(_MCPTransportMethodsMixin):
    """Call stateless MCP by default and negotiate session revisions explicitly.

    Without ``transport`` or ``client`` the instance owns one native pooled HTTP client shared by
    every event loop. Call ``aclose`` or use the instance as an asynchronous context manager to
    release it.
    """

    __slots__ = (
        "_allow_private_addresses",
        "_allowed_hosts",
        "_capabilities",
        "_client",
        "_client_info",
        "_connected",
        "_enable_get_sse",
        "_event_handler",
        "_get_sse_callback_tasks",
        "_get_sse_ready",
        "_get_sse_task",
        "_handlers",
        "_headers",
        "_include_output_schema",
        "_initial_result",
        "_invalid_tools",
        "_last_event_id",
        "_log_handler",
        "_max_input_rounds",
        "_max_output_schema_chars",
        "_mode",
        "_on_notification",
        "_owned_client",
        "_owned_long_read_client",
        "_progress_handler",
        "_server_capabilities",
        "_session_mode",
        "_start_lock",
        "_token_provider",
        "_tool_headers",
        "_transport_accepts_method",
        "base_url",
        "bearer_token",
        "protocol_version",
        "session_id",
        "timeout_s",
        "transport",
    )

    def __init__(
        self,
        base_url: str,
        protocol_version: str = MCP_PROTOCOL_VERSION,
        bearer_token: str | None = None,
        timeout_s: float = 30.0,
        transport: Callable[..., Any] | None = None,
        *,
        mode: MCPMode | None = None,
        session_id: str | None = None,
        client: AsyncHttpClient | None = None,
        client_info: Mapping[str, Any] | None = None,
        client_capabilities: Mapping[str, Any] | None = None,
        input_handlers: Mapping[str, _InputHandler] | None = None,
        max_input_rounds: int = 10,
        on_notification: _Observer | None = None,
        token_provider: Callable[[], str | Awaitable[str | None] | None] | None = None,
        headers: Mapping[str, str] | None = None,
        sampling_handler: _InputHandler | None = None,
        elicitation_handler: _InputHandler | None = None,
        roots: RootsSpec | None = None,
        log_handler: _Observer | None = None,
        progress_handler: _Observer | None = None,
        event_handler: _Observer | None = None,
        enable_get_sse: bool | None = None,
        allowed_hosts: Sequence[str] | None = None,
        allow_private_addresses: bool = True,
        include_output_schema: bool = False,
        max_output_schema_chars: int = MAX_OUTPUT_SCHEMA_CHARS,
    ) -> None:
        if protocol_version not in (MCP_PROTOCOL_VERSION, *SESSION_PROTOCOL_VERSIONS):
            raise ValueError("Unsupported MCP client protocol version")
        if client is not None and client.follow_redirects:
            raise ValueError("MCP client requires an HTTP client that does not follow redirects")
        if allowed_hosts is not None or not allow_private_addresses:
            validate_mcp_server_url(
                base_url,
                allowed_hosts=allowed_hosts,
                allow_private_addresses=allow_private_addresses,
            )
        validated_timeout = require_positive_finite(timeout_s, "timeout_s")
        validated_rounds = require_non_negative_int(max_input_rounds, "max_input_rounds")
        validated_max_output_schema_chars = require_positive_int(max_output_schema_chars, "max_output_schema_chars")
        self.base_url = base_url
        mode = mode or ("session" if protocol_version in SESSION_PROTOCOL_VERSIONS or session_id else "stateless")
        if mode not in ("stateless", "session", "auto"):
            raise ValueError("Unknown MCP client mode")
        self._mode = mode
        self._session_mode = mode == "session"
        self.protocol_version = (
            MCP_SESSION_PROTOCOL_VERSION
            if self._session_mode and protocol_version == MCP_PROTOCOL_VERSION
            else protocol_version
        )
        if not self._session_mode and protocol_version != MCP_PROTOCOL_VERSION:
            raise ValueError("Use session mode with an MCP revision before 2026-07-28")
        self.bearer_token = bearer_token
        self.timeout_s = validated_timeout
        self.transport = transport
        self._transport_accepts_method = _transport_accepts_http_method(transport)
        self.session_id = session_id if self._session_mode else None
        self._client = client
        self._owned_client: AsyncHttpClient | None = None
        self._owned_long_read_client: AsyncHttpClient | None = None
        self._allowed_hosts = tuple(allowed_hosts) if allowed_hosts is not None else ()
        self._allow_private_addresses = bool(allow_private_addresses)
        self._client_info = (
            dict(client_info) if client_info is not None else {"name": "vertebra", "version": __version__}
        )
        self._handlers, self._capabilities = _build_handlers_and_capabilities(
            client_capabilities=client_capabilities,
            input_handlers=input_handlers,
            sampling_handler=sampling_handler,
            elicitation_handler=elicitation_handler,
            roots=roots,
            event_handler=event_handler,
        )
        self._max_input_rounds = validated_rounds
        self._include_output_schema = bool(include_output_schema)
        self._max_output_schema_chars = validated_max_output_schema_chars
        self._on_notification = on_notification
        self._log_handler = log_handler
        self._progress_handler = progress_handler
        self._event_handler = event_handler
        self._enable_get_sse = enable_get_sse
        self._token_provider = token_provider
        self._headers = dict(headers or {})
        self._initial_result: dict[str, Any] | None = {} if self.session_id else None
        self._connected = mode == "stateless" or self.session_id is not None
        self._start_lock = asyncio.Lock()
        self._tool_headers: dict[str, MCPParameterHeaders] = {}
        self._invalid_tools: set[str] = set()
        self._server_capabilities: dict[str, Any] | None = None
        self._get_sse_task: asyncio.Task[None] | None = None
        self._get_sse_ready: asyncio.Event | None = None
        self._get_sse_callback_tasks: set[asyncio.Task[None]] = set()
        self._last_event_id: str | None = None

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    async def call(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        req_id: str | int | None = None,
        *,
        drive_inputs: bool = True,
    ) -> dict[str, Any]:
        """Send a JSON-RPC request and drive its request-local input continuations."""
        async with fail_after(self.timeout_s):
            discovery = await self._prepare()
            if method == "server/discover" and (discovery is not None or self._session_mode):
                return discovery if discovery is not None else self._initial_result or {}
            return await self._call_ready(method, params or {}, req_id, drive_inputs)

    async def discover(self) -> dict[str, Any]:
        """Read the server's advertised protocol revisions and capabilities."""
        return await self.call("server/discover")

    async def initialize(self) -> dict[str, Any]:
        """Discover a stateless peer or initialize the selected session transport."""
        return await self.discover()

    async def aclose(self) -> None:
        """Stop the background GET SSE listener, terminate any session, and close owned HTTP clients.

        An injected client is never closed. A later call creates a new owned client, and a second
        ``aclose`` does nothing.
        """
        try:
            await self.stop_get_sse_listener()
            await self._end_session()
        finally:
            owned, self._owned_client = self._owned_client, None
            owned_long_read, self._owned_long_read_client = self._owned_long_read_client, None
            try:
                if owned is not None:
                    owned.close()
            finally:
                if owned_long_read is not None:
                    owned_long_read.close()

    async def start_get_sse_listener(self) -> None:
        """Open the background ``GET`` SSE notification and server-request listener for an active session."""
        await self._prepare()
        if not self._session_mode or self.session_id is None:
            return
        if self.transport is not None and not self._transport_accepts_method:
            return
        self._ensure_get_sse_task()
        if self._get_sse_ready is not None:
            async with fail_after(self.timeout_s):
                await self._get_sse_ready.wait()

    async def stop_get_sse_listener(self) -> None:
        """Cancel and await the background ``GET`` SSE listener task and callbacks cleanly."""
        task, self._get_sse_task = self._get_sse_task, None
        self._get_sse_ready = None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await shield_cleanup(task)
        callbacks = tuple(self._get_sse_callback_tasks)
        self._get_sse_callback_tasks.clear()
        for cb_task in callbacks:
            if not cb_task.done():
                cb_task.cancel()
        if callbacks:
            await shield_cleanup(asyncio.gather(*callbacks, return_exceptions=True))

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        _meta: dict[str, Any] | None = None,
        *,
        input_schema: Mapping[str, Any] | None = None,
        task: bool | Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Execute a named remote tool, optionally requesting asynchronous task creation."""
        if input_schema is not None:
            self._tool_headers[name] = compile_mcp_parameter_headers(input_schema)
        if task is None or task is False:
            return await super().call_tool(name, arguments, _meta)
        params: dict[str, Any] = {
            "name": name,
            "arguments": arguments or {},
            "task": {} if task is True else dict(task),
        }
        if _meta is not None:
            params["_meta"] = dict(_meta)
        return await self.call("tools/call", params)

    async def subscriptions_listen(
        self,
        notifications: Mapping[str, Any] | None = None,
        *,
        resource_subscriptions: Sequence[str] | None = None,
        tools_list_changed: bool | None = None,
        resources_list_changed: bool | None = None,
        prompts_list_changed: bool | None = None,
        task_ids: Sequence[str] | None = None,
        event_subscriptions: Sequence[str] | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Open a stateless ``subscriptions/listen`` SSE stream and yield decoded notification frames."""
        filter_payload = _build_listen_notifications(
            notifications,
            resource_subscriptions=resource_subscriptions,
            tools_list_changed=tools_list_changed,
            resources_list_changed=resources_list_changed,
            prompts_list_changed=prompts_list_changed,
            task_ids=task_ids,
            event_subscriptions=event_subscriptions,
        )
        async for frame in self._open_sse_stream("subscriptions/listen", {"notifications": filter_payload}):
            yield frame

    async def list_events(self, cursor: str | None = None) -> dict[str, Any]:
        """List available MCP event types and their delivery modes."""
        return await self.call("events/list", {"cursor": cursor} if cursor else {})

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
        params: dict[str, Any] = {"name": name, "arguments": dict(arguments or {})}
        if cursor is not None:
            params["cursor"] = cursor
        if max_events is not None:
            params["maxEvents"] = max_events
        if max_age_ms is not None:
            params["maxAgeMs"] = max_age_ms
        return await self.call("events/poll", params)

    async def subscribe_events(
        self,
        name: str,
        *,
        arguments: Mapping[str, Any] | None = None,
        cursor: str | None = None,
        max_age_ms: int | None = None,
    ) -> dict[str, Any]:
        """Subscribe to push delivery for ``name`` and start the session SSE listener if needed."""
        params: dict[str, Any] = {"name": name, "arguments": dict(arguments or {})}
        if cursor is not None:
            params["cursor"] = cursor
        if max_age_ms is not None:
            params["maxAgeMs"] = max_age_ms
        result = await self.call("events/subscribe", params)
        if (
            self._session_mode
            and self.session_id is not None
            and self._enable_get_sse is not False
            and (self.transport is None or self._transport_accepts_method)
        ):
            self._ensure_get_sse_task()
        return result

    async def unsubscribe_events(self, subscription_id: str) -> dict[str, Any]:
        """Unsubscribe from an active push event subscription."""
        return await self.call("events/unsubscribe", {"subscriptionId": subscription_id})

    async def stream_events(
        self,
        name: str | None = None,
        *,
        subscription_id: str | None = None,
        arguments: Mapping[str, Any] | None = None,
        cursor: str | None = None,
        max_age_ms: int | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Open an ``events/stream`` SSE stream and yield decoded event notification frames."""
        params: dict[str, Any] = {}
        if subscription_id is not None and name is None:
            params["subscriptionId"] = subscription_id
        else:
            if name is None:
                msg = "An event name or subscription_id is required"
                raise ValueError(msg)
            params["name"] = name
            params["arguments"] = dict(arguments or {})
        if cursor is not None:
            params["cursor"] = cursor
        if max_age_ms is not None:
            params["maxAgeMs"] = max_age_ms
        async for frame in self._open_sse_stream("events/stream", params):
            yield frame

    async def list_skills(self, cursor: str | None = None) -> dict[str, Any]:
        """List the peer's advertised skills."""
        await self._require_skills()
        return await self.call("skills/list", {"cursor": cursor} if cursor else {})

    async def get_skill(self, name: str) -> dict[str, Any]:
        """Get a skill by its SKILL.md URI, or by name on a session revision."""
        await self._require_skills()
        return await self.call("skills/get", {"name" if self._session_mode else "uri": name})

    async def read_skill_file(self, name_or_uri: str, path: str | None = None) -> dict[str, Any]:
        """Read a verified file inside an advertised skill package via ``skills/read_file``."""
        await self._require_skills()
        if path is not None:
            params: dict[str, Any] = {"name": name_or_uri, "path": path}
        elif name_or_uri.startswith("skill://"):
            params = {"uri": name_or_uri}
        else:
            params = {"name": name_or_uri}
        return await self.call("skills/read_file", params)

    async def get_task(self, task_id: str) -> MCPTask:
        """Get the structured state of an MCP task."""
        return self._task_record(await self.call("tasks/get", {"taskId": task_id}))

    async def get_task_result(self, task_id: str, *, timeout_s: float | None = None) -> dict[str, Any]:
        """Await the terminal result of an MCP task via ``tasks/result``."""
        validated_timeout = require_positive_finite(timeout_s, "timeout_s") if timeout_s is not None else None
        params = {"taskId": task_id}
        if validated_timeout is not None:
            async with fail_after(validated_timeout):
                async with fail_after(min(self.timeout_s, validated_timeout)):
                    await self._prepare()
                return await self._call_ready(
                    "tasks/result",
                    params,
                    None,
                    False,
                    use_long_read=validated_timeout > self.timeout_s,
                )
        async with fail_after(self.timeout_s):
            await self._prepare()
        return await self._call_ready("tasks/result", params, None, False, use_long_read=True)

    async def update_task(self, task_id: str, input_responses: dict[str, Any]) -> dict[str, Any]:
        """Submit task input and return the server acknowledgement."""
        if self._mode == "auto" and not self._connected:
            await self.discover()
        key = "inputs" if self._session_mode else "inputResponses"
        return await self.call("tasks/update", {"taskId": task_id, key: input_responses})

    async def cancel_task(self, task_id: str) -> dict[str, Any]:
        """Cancel a task and return the server acknowledgement."""
        return await self.call("tasks/cancel", {"taskId": task_id})

    async def poll_task(self, task_id: str, *, on_task: Callable[[MCPTask], Any] | None = None) -> MCPTask:
        """Poll to termination and answer each advertised input key at most once."""
        submitted: set[str] = set()
        async with fail_after(self.timeout_s):
            while True:
                task = await self.get_task(task_id)
                if on_task is not None:
                    await maybe_await(on_task(task))
                if task["status"] in {"completed", "failed", "cancelled"}:
                    return task
                requests = task.get("inputRequests") if task["status"] == "input_required" else None
                if isinstance(requests, dict):
                    outstanding = {key: request for key, request in requests.items() if key not in submitted}
                    if outstanding:
                        await self.update_task(task_id, await self._resolve_inputs(outstanding, dict(task)))
                        submitted.update(outstanding)
                raw_interval = task.get("pollIntervalMs")
                if raw_interval is None:
                    raw_interval = task.get("pollInterval")
                await asyncio.sleep(
                    max(0.001, raw_interval / 1000) if type(raw_interval) is int and raw_interval >= 0 else 0.25
                )

    async def _transport_rpc(
        self,
        method: str,
        params: dict[str, Any],
        *,
        enable_progress: bool = False,
    ) -> dict[str, Any]:
        return await self.call(method, params)

    def _default_include_output_schema(self) -> bool | None:
        return self._include_output_schema

    def _max_output_schema_chars_limit(self) -> int:
        return self._max_output_schema_chars

    async def _after_subscribe_resource(self) -> None:
        if (
            self._session_mode
            and self.session_id is not None
            and self._enable_get_sse is not False
            and (self.transport is None or self._transport_accepts_method)
        ):
            self._ensure_get_sse_task()

    async def _open_sse_stream(
        self,
        method: str,
        params: Mapping[str, Any],
    ) -> AsyncIterator[dict[str, Any]]:
        await self._prepare()
        req_id = secrets.token_hex(8)
        payload_params = dict(params)
        payload: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method, "params": payload_params}
        token = await self._current_bearer_token()
        headers = mcp_request_headers(
            payload,
            protocol_version=self.protocol_version,
            session_id=self.session_id,
            bearer_token=token,
        )
        if not self._session_mode:
            meta = stateless_request_meta(
                client_info=self._client_info or None,
                capabilities=self._capabilities,
                protocol_version=self.protocol_version,
            )
            payload_params = {**payload_params, "_meta": meta}
            if "traceparent" in headers:
                payload_params["_meta"]["traceparent"] = headers["traceparent"]
            payload["params"] = payload_params
        headers = self._wire_headers(headers)
        body = encode_json_bytes(payload)

        if self.transport is not None:
            raw = await self._invoke_transport("POST", headers, body)
            status, response_headers, content = raw if isinstance(raw, tuple) else (200, {}, raw)
            async for frame in self._consume_listen_response(content, status, response_headers, req_id):
                yield frame
            return

        async with await self._http_client().stream("POST", self.base_url, headers=headers, body=body) as response:
            response_headers = dict(response.headers)
            async for frame in self._consume_listen_response(response, response.status, response_headers, req_id):
                yield frame

    def _http_client(self) -> AsyncHttpClient:
        """Return the injected client or the one native client this instance owns."""
        if self._client is not None:
            return self._client
        if self._owned_client is None:
            self._owned_client = AsyncHttpClient(
                connect_timeout_s=self.timeout_s,
                read_timeout_s=self.timeout_s,
                follow_redirects=False,
                address_policy="any" if self._allow_private_addresses else "public",
            )
        return self._owned_client

    def _long_read_http_client(self) -> AsyncHttpClient:
        """Return the injected client or a lazily created owned client for long-read responses."""
        if self._client is not None:
            return self._client
        if self._owned_long_read_client is None:
            self._owned_long_read_client = AsyncHttpClient(
                connect_timeout_s=self.timeout_s,
                read_timeout_s=86_400.0,
                follow_redirects=False,
                address_policy="any" if self._allow_private_addresses else "public",
            )
        return self._owned_long_read_client

    async def _invoke_transport(self, method: str, headers: dict[str, str], body: bytes) -> Any:
        if self.transport is None:
            msg = "Custom MCP HTTP transport callable is not configured"
            raise RuntimeError(msg)
        if self._transport_accepts_method:
            return await maybe_await(self.transport(method, self.base_url, headers, body))
        return await maybe_await(self.transport(self.base_url, headers, body))

    async def _current_bearer_token(self) -> str | None:
        token = self._token_provider() if self._token_provider is not None else self.bearer_token
        return await maybe_await(token)

    async def _exchange(
        self,
        method: str,
        params: dict[str, Any],
        req_id: str | int | None,
        *,
        handshake: bool = False,
        use_long_read: bool = False,
    ) -> tuple[dict[str, Any], str | None]:
        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method, "params": params}
        if req_id is not None:
            payload["id"] = req_id
        version = None if handshake else self.protocol_version
        token = await self._current_bearer_token()
        headers = mcp_request_headers(payload, protocol_version=version, session_id=self.session_id, bearer_token=token)
        if not self._session_mode and not handshake and self.protocol_version == MCP_PROTOCOL_VERSION:
            if "_meta" in params and not isinstance(params["_meta"], dict):
                raise ValueError("MCP request metadata must be an object")
            meta = stateless_request_meta(
                client_info=self._client_info or None,
                capabilities=self._capabilities,
                protocol_version=self.protocol_version,
            )
            params = {**params, "_meta": {**params.get("_meta", {}), **meta}}
            if "traceparent" in headers:
                params["_meta"]["traceparent"] = headers["traceparent"]
            payload["params"] = params
            if method == "tools/call" and isinstance(name := params.get("name"), str):
                if name in self._invalid_tools:
                    raise MCPClientError("Cannot call a tool with invalid MCP tool header annotations")
                headers.update(mcp_parameter_headers(self._tool_headers.get(name, ()), params.get("arguments") or {}))
        headers = self._wire_headers(headers)
        body = encode_json_bytes(payload)
        if self.transport is not None:
            raw = await self._invoke_transport("POST", headers, body)
            status, response_headers, content = raw if isinstance(raw, tuple) else (200, {}, raw)
            result = await self._read(content, status, response_headers, req_id)
            return result, _header(response_headers, "mcp-session-id")
        http_client = self._long_read_http_client() if use_long_read else self._http_client()
        return await self._request_stream(http_client, headers, body, req_id)

    def _wire_headers(self, protocol_headers: dict[str, str]) -> dict[str, str]:
        names = {key.lower() for key in protocol_headers}
        return {
            **{
                key: value
                for key, value in self._headers.items()
                if key.lower() not in names
                and key.lower() not in {"mcp-session-id", "mcp-protocol-version", "mcp-name"}
                and not key.lower().startswith("mcp-param-")
            },
            **protocol_headers,
        }

    async def _request_stream(
        self,
        client: AsyncHttpClient,
        headers: dict[str, str],
        body: bytes,
        req_id: str | int | None,
    ) -> tuple[dict[str, Any], str | None]:
        async with await client.stream("POST", self.base_url, headers=headers, body=body) as response:
            response_headers = dict(response.headers)
            result = await self._read(response, response.status, response_headers, req_id)
            return result, _header(response_headers, "mcp-session-id")

    def _record_event_id(self, event_id: str | None) -> None:
        self._last_event_id = event_id

    async def _read(
        self,
        response: bytes | HttpResponseStream | AsyncIterable[bytes],
        status: int,
        headers: Mapping[str, str],
        req_id: str | int | None,
    ) -> dict[str, Any]:
        return await _result(
            response,
            status=status,
            headers=headers,
            req_id=req_id,
            observer=self._dispatch_notification,
            allow_requests=self._session_mode,
            on_server_request=self._handle_server_request if self._session_mode else None,
        )

    async def _dispatch_notification(self, frame: dict[str, Any]) -> None:
        await _dispatch_client_notification(
            frame,
            log_handler=self._log_handler,
            progress_handler=self._progress_handler,
            on_notification=self._on_notification,
            event_handler=self._event_handler,
        )

    async def _handle_server_request(self, frame: dict[str, Any]) -> None:
        response_envelope = await _invoke_server_request_handler(frame, self._handlers, self._capabilities)
        await self._post_client_response(response_envelope)

    async def _post_client_response(self, response_envelope: Mapping[str, Any]) -> None:
        token = await self._current_bearer_token()
        headers = self._wire_headers(
            mcp_request_headers(
                response_envelope,
                protocol_version=self.protocol_version,
                session_id=self.session_id,
                bearer_token=token,
            )
        )
        body = encode_json_bytes(response_envelope)
        if self.transport is not None:
            await self._invoke_transport("POST", headers, body)
            return
        response = await self._http_client().request("POST", self.base_url, headers=headers, body=body)
        if not 200 <= response.status < 300:
            raise MCPClientError(
                f"MCP client response reply failed with HTTP {response.status}", status=response.status
            )

    def _should_start_get_sse(self) -> bool:
        if not self._session_mode or self.session_id is None:
            return False
        if self.transport is not None and not self._transport_accepts_method:
            return False
        if self._enable_get_sse is not None:
            return self._enable_get_sse
        return bool(
            self._on_notification is not None
            or self._log_handler is not None
            or self._progress_handler is not None
            or self._event_handler is not None
            or self._handlers
        )

    def _ensure_get_sse_task(self) -> None:
        if self._get_sse_task is not None and not self._get_sse_task.done():
            return
        self._get_sse_ready = asyncio.Event()
        self._get_sse_task = asyncio.create_task(self._run_get_sse_listener())

    async def _run_get_sse_listener(self) -> None:
        ready = self._get_sse_ready
        try:
            session_id = self.session_id
            if not self._session_mode or session_id is None:
                return
            token = await self._current_bearer_token()
            headers: dict[str, str] = {
                "Accept": "text/event-stream",
                "MCP-Protocol-Version": self.protocol_version,
                "Mcp-Session-Id": session_id,
            }
            if token:
                headers["Authorization"] = f"Bearer {token}"
            if self._last_event_id:
                headers["Last-Event-ID"] = self._last_event_id
            headers = self._wire_headers(headers)

            if self.transport is not None:
                raw = await self._invoke_transport("GET", headers, b"")
                status, response_headers, content = raw if isinstance(raw, tuple) else (200, {}, raw)
                if ready is not None:
                    ready.set()
                if (
                    status != 200
                    or "text/event-stream" not in (_header(response_headers, "content-type") or "").lower()
                ):
                    return
                await self._drain_get_sse_events(content)
                return

            async with await self._http_client().stream("GET", self.base_url, headers=headers) as response:
                response_headers = dict(response.headers)
                if ready is not None:
                    ready.set()
                if (
                    response.status != 200
                    or "text/event-stream" not in (_header(response_headers, "content-type") or "").lower()
                ):
                    return
                await self._drain_get_sse_events(response)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("MCP GET SSE listener exited due to transport error", exc_info=True)
        finally:
            if ready is not None:
                ready.set()

    def _spawn_get_sse_callback(self, coro: Coroutine[Any, Any, None]) -> None:
        if len(self._get_sse_callback_tasks) >= MAX_SERVER_REQUEST_TASKS:
            coro.close()
            logger.warning(
                "MCP GET SSE server-request limit reached (max=%d); dropping incoming request",
                MAX_SERVER_REQUEST_TASKS,
            )
            return
        task = asyncio.create_task(coro)
        self._get_sse_callback_tasks.add(task)
        task.add_done_callback(self._get_sse_callback_tasks.discard)

    async def _handle_get_sse_server_request(self, frame: dict[str, Any]) -> None:
        try:
            await self._handle_server_request(frame)
            if self._on_notification is not None:
                await maybe_await(self._on_notification(frame))
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning("MCP GET SSE server-request callback failed", exc_info=True)

    async def _drain_get_sse_events(self, response: bytes | HttpResponseStream | AsyncIterable[bytes]) -> None:
        async for _, event in _events(response, on_event_id=self._record_event_id):
            if not event.strip():
                continue
            try:
                frame = decode_json(event)
            except (ValueError, msgspec.DecodeError):
                continue
            if not isinstance(frame, dict) or "method" not in frame:
                continue
            if "id" in frame:
                self._spawn_get_sse_callback(self._handle_get_sse_server_request(frame))
            else:
                await self._dispatch_notification(frame)

    async def _consume_listen_response(
        self,
        response: bytes | HttpResponseStream | AsyncIterable[bytes],
        status: int,
        headers: Mapping[str, str],
        req_id: str,
    ) -> AsyncIterator[dict[str, Any]]:
        content_type = (_header(headers, "content-type") or "").lower()
        if "text/event-stream" not in content_type:
            body = await _read_all_bytes(response)
            try:
                envelope = decode_json(body)
            except ValueError:
                raise MCPClientError(f"MCP subscriptions/listen failed with HTTP {status}", status=status) from None
            _response_envelope(envelope, status, req_id)
            return

        if not 200 <= status < 300:
            raise MCPClientError(f"MCP subscriptions/listen failed with HTTP {status}", status=status)

        async for _, event in _events(response):
            if not event.strip():
                continue
            frame = decode_json(event)
            if not isinstance(frame, dict):
                continue
            if "error" in frame:
                _response_envelope(frame, status, req_id)
                return
            if "method" in frame:
                yield frame
                continue
            if frame.get("id") == req_id and isinstance(frame.get("result"), dict):
                return

    def _is_connected(self) -> bool:
        return self._connected

    async def _prepare(self) -> dict[str, Any] | None:
        if self._is_connected():
            return None
        async with self._start_lock:
            if self._is_connected():
                return None
            if not self._session_mode:
                try:
                    discovery, _ = await self._exchange("server/discover", {}, secrets.token_hex(8))
                except MCPClientError as error:
                    supported = error.data.get("supported", ()) if isinstance(error.data, dict) else ()
                    session_version = (
                        next((v for v in SESSION_PROTOCOL_VERSIONS if v in supported), None)
                        if isinstance(supported, (list, tuple))
                        else None
                    )
                    if error.code == -32022 and session_version:
                        self.protocol_version = session_version
                    elif error.status == 400 and error.code not in _STATELESS_ERRORS:
                        self.protocol_version = MCP_SESSION_PROTOCOL_VERSION
                    else:
                        raise
                    self._session_mode = True
                else:
                    self._set_server_capabilities(discovery, discovery=True)
                    self._connected = True
                    return discovery
            return await self._initialize_session()

    async def _initialize_session(self) -> dict[str, Any]:
        result, session = await self._exchange(
            "initialize",
            {
                "protocolVersion": self.protocol_version,
                "capabilities": dict(self._capabilities),
                "clientInfo": self._client_info or {"name": "vertebra", "version": __version__},
            },
            secrets.token_hex(8),
            handshake=True,
        )
        negotiated = result.get("protocolVersion")
        if negotiated not in SESSION_PROTOCOL_VERSIONS:
            raise MCPClientError("Unsupported session MCP revision selected by server")
        self.protocol_version = negotiated
        self.session_id = session
        await self._exchange("notifications/initialized", {}, None)
        self._set_server_capabilities(result)
        self._initial_result = result
        self._connected = True
        if self._should_start_get_sse():
            self._ensure_get_sse_task()
        return result

    async def _reinitialize_session(self, failed_session_id: str | None) -> dict[str, Any] | None:
        if self._connected and self.session_id is not None and self.session_id != failed_session_id:
            return self._initial_result
        await self.stop_get_sse_listener()
        self.session_id = None
        self._last_event_id = None
        self._connected = False
        self._initial_result = None
        return await self._initialize_session()

    async def _call_ready(
        self,
        method: str,
        base: dict[str, Any],
        req_id: str | int | None,
        drive_inputs: bool,
        *,
        use_long_read: bool = False,
    ) -> dict[str, Any]:
        params = base
        refreshed_schema = False
        reinitialized_session = False
        for attempt in range(self._max_input_rounds + 1):
            sent_session_id = self.session_id
            try:
                result, _ = await self._exchange(
                    method,
                    params,
                    req_id if attempt == 0 and req_id is not None else secrets.token_hex(8),
                    use_long_read=use_long_read,
                )
            except MCPClientError as error:
                if (
                    self._session_mode
                    and sent_session_id is not None
                    and method != "initialize"
                    and error.status in (404, 410)
                    and not reinitialized_session
                ):
                    reinitialized_session = True
                    async with self._start_lock:
                        await self._reinitialize_session(sent_session_id)
                    result, _ = await self._exchange(method, params, secrets.token_hex(8), use_long_read=use_long_read)
                elif (
                    not self._session_mode and method == "tools/call" and error.code == -32020 and not refreshed_schema
                ):
                    refreshed_schema = True
                    await self._refresh_tool(base.get("name"))
                    result, _ = await self._exchange(method, params, secrets.token_hex(8), use_long_read=use_long_read)
                else:
                    raise
            kind = result.get("resultType", "complete")
            if kind == "complete":
                if method == "tools/list":
                    self._remember_tools(result)
                elif method == "server/discover":
                    self._set_server_capabilities(result, discovery=True)
                return result
            if kind == "task" and self._has_client_extension(_TASKS):
                self._task_record(result)
                return result
            if kind != "input_required" or method not in _INPUT_METHODS or self._session_mode:
                raise MCPClientError("Unexpected MCP result type")
            if not drive_inputs:
                return result
            if attempt == self._max_input_rounds:
                raise MCPClientError("MCP input round limit exceeded")
            if "requestState" in result and not isinstance(result["requestState"], str):
                raise MCPClientError("Invalid MCP requestState")
            if "requestState" not in result and not result.get("inputRequests"):
                raise MCPClientError("MCP input result is missing continuation data")
            params = {key: value for key, value in base.items() if key not in {"requestState", "inputResponses"}}
            if "inputRequests" in result:
                params["inputResponses"] = await self._resolve_inputs(result["inputRequests"], result)
            if "requestState" in result:
                params["requestState"] = result["requestState"]
        raise AssertionError("unreachable")

    async def _resolve_inputs(self, raw: Any, result: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(raw, dict):
            raise MCPClientError("Invalid MCP inputRequests")
        requests: dict[str, MCPInputRequest] = {}
        for key, value in raw.items():
            if not isinstance(key, str) or not isinstance(value, dict) or "id" in value or "jsonrpc" in value:
                raise MCPClientError("Invalid MCP input request")
            request = msgspec.convert(value, MCPInputRequest)
            if request.method not in self._handlers:
                raise MCPInputPending(result)
            check_request(request, self._capabilities)
            requests[key] = request
        responses = {}
        for key, request in requests.items():
            reply = await maybe_await(self._handlers[request.method](request.params or {}))
            responses[key] = check_response(request, dict(reply))
        return responses

    def _remember_tools(self, result: dict[str, Any]) -> None:
        if not isinstance(tools := result.get("tools"), list):
            raise MCPClientError("MCP tools/list did not return a tool array")
        if self._session_mode:
            return
        valid = []
        for tool in tools:
            if not isinstance(tool, dict) or not isinstance(name := tool.get("name"), str):
                continue
            try:
                self._tool_headers[name] = compile_mcp_parameter_headers(tool.get("inputSchema") or {})
            except (ValueError, AttributeError):
                self._tool_headers.pop(name, None)
                self._invalid_tools.add(name)
                continue
            self._invalid_tools.discard(name)
            valid.append(tool)
        result["tools"] = valid

    async def _refresh_tool(self, name: Any) -> None:
        if isinstance(name, str):
            self._tool_headers.pop(name, None)
        cursor: str | None = None
        seen: set[str] = set()
        for _ in range(_MAX_PAGINATION_PAGES):
            page, _ = await self._exchange("tools/list", {"cursor": cursor} if cursor else {}, secrets.token_hex(8))
            self._remember_tools(page)
            if name in self._tool_headers:
                return
            next_cursor = page.get("nextCursor")
            if not isinstance(next_cursor, str) or not next_cursor:
                return
            if next_cursor in seen:
                raise MCPClientError("Cyclic pagination cursor detected")
            seen.add(next_cursor)
            cursor = next_cursor
        raise MCPClientError(f"Pagination exceeded maximum of {_MAX_PAGINATION_PAGES} pages")

    def _set_server_capabilities(self, result: dict[str, Any], *, discovery: bool = False) -> None:
        versions = result.get("supportedVersions")
        value = result.get("capabilities")
        if discovery and (
            result.get("resultType", "complete") != "complete"
            or not isinstance(versions, list)
            or self.protocol_version not in versions
            or not isinstance(value, dict)
        ):
            raise MCPClientError("Invalid MCP server/discover result")
        if isinstance(value, dict):
            self._server_capabilities = value

    def _has_client_extension(self, extension: str) -> bool:
        extensions = self._capabilities.get("extensions")
        return isinstance(extensions, dict) and isinstance(extensions.get(extension), dict)

    async def _end_session(self) -> None:
        session = self.session_id if self._session_mode else None
        if session is None:
            return
        if self.transport is not None and self._transport_accepts_method and self._client is None:
            token = await self._current_bearer_token()
            headers = self._wire_headers(
                mcp_request_headers({}, protocol_version=self.protocol_version, session_id=session, bearer_token=token)
            )
            await self._invoke_transport("DELETE", headers, b"")
        else:
            client = None if self.transport is not None and self._client is None else self._http_client()
            token = await self._current_bearer_token() if client is not None else None
            headers = self._wire_headers(
                mcp_request_headers({}, protocol_version=self.protocol_version, session_id=session, bearer_token=token)
            )
            if client is not None:
                response = await client.request("DELETE", self.base_url, headers=headers)
                if response.status not in (404, 405):
                    response.raise_for_status()
        self.session_id = None
        self._last_event_id = None
        self._connected = False
        self._initial_result = None

    async def _require_skills(self) -> None:
        if self._mode == "auto" and not self._connected:
            await self.discover()
        if self._session_mode:
            return
        if self._server_capabilities is None:
            await self.discover()
        extensions = (self._server_capabilities or {}).get("extensions")
        if not isinstance(extensions, dict) or not isinstance(extensions.get(_SKILLS), dict):
            raise MCPClientError("The MCP peer did not advertise the Skills extension")

    @staticmethod
    def _task_record(value: dict[str, Any]) -> MCPTask:
        task = value.get("task", value)
        if (
            not isinstance(task, dict)
            or not isinstance(task.get("taskId"), str)
            or task.get("status")
            not in {
                "working",
                "input_required",
                "completed",
                "failed",
                "cancelled",
            }
        ):
            raise MCPClientError("Invalid MCP task result")
        return cast("MCPTask", task)
