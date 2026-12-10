"""Model Context Protocol clients, multi-transport facade, typed results, and routing header helpers."""

from __future__ import annotations

import asyncio
import codecs
import contextlib
import ipaddress
import logging
import secrets
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from typing import Any, Final, Literal, NotRequired, Protocol, Self, TypedDict, cast, runtime_checkable
from urllib.parse import urlsplit

import anyio
import msgspec

from vertebra import __version__
from vertebra.agent.core._async import aclose_quietly, maybe_await
from vertebra.agent.core._validation import (
    match_allowed_host,
    require_non_negative_int,
    require_positive_finite,
    require_positive_int,
    validate_allowed_host_patterns,
)
from vertebra.agent.core.context import current_agent_context
from vertebra.agent.core.jsonrpc import callable_shape
from vertebra.agent.mcp._sse_text import sse_events
from vertebra.agent.mcp.models import (
    MCP_LOG_LEVELS,
    MCP_PROTOCOL_VERSION,
    MCP_SESSION_PROTOCOL_VERSION,
    SESSION_PROTOCOL_VERSIONS,
)
from vertebra.agent.mcp.mrtr import MCPInputRequest, check_request, check_response
from vertebra.agent.mcp.protocol import (
    MCP_HTTP_ACCEPT,
    SESSION_NAME_FIELDS,
    MCPParameterHeaders,
    compile_mcp_parameter_headers,
    decode_mcp_header_value,
    encode_mcp_header_value,
    mcp_parameter_headers,
    stateless_request_meta,
)
from vertebra.agent.mcp.protocol import (
    MCP_NAME_FIELDS as CORE_NAME_FIELDS,
)
from vertebra.telemetry.genai import inject_w3c_trace_context
from vertebra.utils.http_client import AsyncHttpClient, HttpResponseStream
from vertebra.utils.module_loader import import_module
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.validation import contains_control_or_whitespace

__all__ = [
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
    "validate_mcp_server_url",
]

logger = logging.getLogger(__name__)

_TASK_METHODS = {f"tasks/{operation}": "taskId" for operation in ("get", "update", "cancel")}
MCP_NAME_FIELDS = {**CORE_NAME_FIELDS, **_TASK_METHODS}

_INPUT_METHODS: Final[frozenset[str]] = frozenset({"tools/call", "prompts/get", "resources/read"})
_INPUT_CAPABILITIES: Final[dict[str, str]] = {
    "roots/list": "roots",
    "sampling/createMessage": "sampling",
    "elicitation/create": "elicitation",
}
_STATELESS_ERRORS: Final[frozenset[int]] = frozenset({-32020, -32021, -32022})
_TASKS: Final = "io.modelcontextprotocol/tasks"
_SKILLS: Final = "io.modelcontextprotocol/skills"
_MAX_PAGINATION_PAGES: Final = 1000
_LOCAL_HOSTNAMES: Final[frozenset[str]] = frozenset({"localhost", "localhost.localdomain"})

type MCPMode = Literal["stateless", "session", "auto"]
type _InputHandler = Callable[[dict[str, Any]], Mapping[str, Any] | Awaitable[Mapping[str, Any]]]
type _Observer = Callable[[dict[str, Any]], Any]
type _RootEntry = str | Mapping[str, Any]
type RootsSpec = (
    Sequence[_RootEntry]
    | Callable[..., Sequence[_RootEntry] | Mapping[str, Any] | Awaitable[Sequence[_RootEntry] | Mapping[str, Any]]]
)


class MCPTask(TypedDict):
    """Validated wire snapshot returned by an MCP task poll."""

    taskId: str
    """Opaque identifier for the task."""
    status: Literal["working", "input_required", "completed", "failed", "cancelled"]
    """Current task lifecycle state."""
    pollIntervalMs: NotRequired[int]
    """Minimum time between poll requests in milliseconds."""
    inputRequests: NotRequired[dict[str, Any]]
    """Outstanding input requests keyed by server-assigned IDs."""
    result: NotRequired[dict[str, Any]]
    """Terminal operation result, when the task completes successfully."""


class MCPClientError(RuntimeError):
    """A transport, protocol, or JSON-RPC error received by the MCP client."""

    def __init__(self, message: str, *, code: int | None = None, status: int | None = None, data: Any = None) -> None:
        super().__init__(message)
        self.code = code
        self.status = status
        self.data = data


class MCPInputPending(MCPClientError):
    """A remote operation needs input the client has not been configured to supply."""

    def __init__(self, result: dict[str, Any]) -> None:
        super().__init__("MCP operation requires client input")
        self.result = result


class CallToolResult(msgspec.Struct, frozen=True, kw_only=True):
    """Typed result returned by ``MCPClient.call_tool``."""

    content: tuple[dict[str, Any], ...] = ()
    """Ordered MCP content blocks returned by the tool."""
    structured_content: Any = None
    """Optional structured payload returned in ``structuredContent``."""
    is_error: bool = False
    """True when the tool reported an application-level execution error."""
    meta: dict[str, Any] | None = None
    """Optional ``_meta`` metadata mapping returned with the tool output."""

    @property
    def text(self) -> str:
        """Return all text content blocks joined cleanly by newlines."""
        parts = [
            block["text"]
            for block in self.content
            if block.get("type") == "text" and isinstance(block.get("text"), str)
        ]
        return "\n".join(parts)

    @classmethod
    def from_raw(cls, payload: Mapping[str, Any]) -> CallToolResult:
        """Build a typed ``CallToolResult`` from a raw MCP ``tools/call`` dictionary."""
        raw_content = payload.get("content")
        content = (
            tuple(dict(item) for item in raw_content if isinstance(item, Mapping))
            if isinstance(raw_content, (list, tuple))
            else ()
        )
        structured = (
            payload.get("structuredContent") if "structuredContent" in payload else payload.get("structured_content")
        )
        is_error = bool(payload.get("isError", payload.get("is_error", False)))
        raw_meta = payload.get("_meta")
        meta = dict(raw_meta) if isinstance(raw_meta, Mapping) else None
        return cls(
            content=content,
            structured_content=structured,
            is_error=is_error,
            meta=meta,
        )

    def decode[T](self, target_type: type[T]) -> T:
        """Decode ``structured_content`` or JSON text content into ``target_type``.

        Prefers ``structured_content`` via ``msgspec.convert`` when present, and falls back
        to decoding ``.text`` via ``vertebra.utils.serializers.decode_json``.
        """
        if self.structured_content is not None:
            return msgspec.convert(self.structured_content, type=target_type)
        text = self.text
        if target_type is str:
            return cast("T", text)
        if not text.strip():
            msg = "CallToolResult contains neither structured_content nor text content to decode"
            raise ValueError(msg)
        return cast("T", decode_json(text, type=target_type))

    def to_dict(self) -> dict[str, Any]:
        """Serialize this result back into a standard MCP ``tools/call`` wire dictionary."""
        payload: dict[str, Any] = {
            "content": [dict(block) for block in self.content],
            "isError": self.is_error,
        }
        if self.structured_content is not None:
            payload["structuredContent"] = self.structured_content
        if self.meta is not None:
            payload["_meta"] = dict(self.meta)
        return payload


@runtime_checkable
class MCPTransport(Protocol):
    """Structural protocol implemented by every outbound MCP client transport."""

    async def __aenter__(self) -> Self:
        """Enter the transport lifecycle asynchronously."""
        ...

    async def __aexit__(self, *exc_info: object) -> None:
        """Exit the transport lifecycle and release resources."""
        ...

    async def initialize(self) -> dict[str, Any]:
        """Initialize or discover the remote MCP endpoint."""
        ...

    async def list_tools(self, cursor: str | None = None) -> dict[str, Any]:
        """List available tools."""
        ...

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        _meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Invoke a named tool and return the raw MCP result mapping."""
        ...

    async def list_resources(self, cursor: str | None = None) -> dict[str, Any]:
        """List available static resources."""
        ...

    async def read_resource(self, uri: str) -> dict[str, Any]:
        """Read resource contents for ``uri``."""
        ...

    async def list_resource_templates(self, cursor: str | None = None) -> dict[str, Any]:
        """List available resource URI templates."""
        ...

    async def subscribe_resource(self, uri: str) -> dict[str, Any]:
        """Subscribe to updates for ``uri``."""
        ...

    async def unsubscribe_resource(self, uri: str) -> dict[str, Any]:
        """Unsubscribe from updates for ``uri``."""
        ...

    async def list_prompts(self, cursor: str | None = None) -> dict[str, Any]:
        """List available prompt templates."""
        ...

    async def get_prompt(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        """Render a named prompt template."""
        ...

    async def complete(self, ref: Mapping[str, Any], argument: Mapping[str, Any]) -> dict[str, Any]:
        """Request argument completion suggestions."""
        ...

    async def ping(self) -> dict[str, Any]:
        """Probe liveness of the connected MCP server."""
        ...

    def subscriptions_listen(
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
        ...

    async def aclose(self) -> None:
        """Close the transport and release all underlying resources."""
        ...


def validate_mcp_server_url(
    url: str,
    *,
    allowed_hosts: Sequence[str] | None = None,
    allow_private_addresses: bool = False,
) -> str:
    """Validate an outbound MCP HTTP(S) server URL against scheme, host, and private-address policies.

    Raises:
        ValueError: When the URL uses an unsupported scheme, contains whitespace/control
            characters or embedded credentials, fails ``allowed_hosts``, or targets a local or
            non-global IP address while ``allow_private_addresses`` is False.
    """
    if not url or contains_control_or_whitespace(url):
        msg = f"Invalid MCP server URL: {url!r}"
        raise ValueError(msg)
    if allowed_hosts is not None and len(allowed_hosts) > 0:
        validate_allowed_host_patterns(allowed_hosts, "allowed_hosts")
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https") or not parsed.hostname:
        msg = f"MCP server URL must use http or https with a valid hostname: {url!r}"
        raise ValueError(msg)
    if parsed.username is not None or parsed.password is not None:
        msg = f"MCP server URL must not contain embedded credentials: {url!r}"
        raise ValueError(msg)
    try:
        _ = parsed.port
    except ValueError as exc:
        msg = f"Invalid MCP server URL port: {url!r}"
        raise ValueError(msg) from exc

    host = parsed.hostname.lower()
    if allowed_hosts and not match_allowed_host(parsed.netloc, allowed_hosts):
        msg = f"MCP server host {parsed.netloc!r} is not in allowed_hosts"
        raise ValueError(msg)
    if not allow_private_addresses:
        if host in _LOCAL_HOSTNAMES or host.endswith((".localhost", ".local")):
            msg = f"MCP server host {host!r} is blocked by private-address policy"
            raise ValueError(msg)
        ip_candidate = host.split("%", 1)[0]
        try:
            literal_addr = ipaddress.ip_address(ip_candidate)
        except ValueError:
            literal_addr = None
        if literal_addr is not None and _is_blocked_ip(literal_addr):
            msg = f"MCP server IP {host!r} is blocked by private-address policy"
            raise ValueError(msg)
    return url


def mcp_request_headers(
    payload: bytes | Mapping[str, Any],
    *,
    protocol_version: str | None = MCP_PROTOCOL_VERSION,
    session_id: str | None = None,
    bearer_token: str | None = None,
    trace_context: Any | None = None,
) -> dict[str, str]:
    """Derive Streamable HTTP headers from the request and selected protocol era."""
    headers = {"Content-Type": "application/json", "Accept": MCP_HTTP_ACCEPT}
    if protocol_version is not None:
        headers["MCP-Protocol-Version"] = protocol_version
    if session_id and protocol_version in SESSION_PROTOCOL_VERSIONS:
        headers["Mcp-Session-Id"] = session_id
    if bearer_token:
        headers["Authorization"] = f"Bearer {bearer_token}"

    data: Any = payload
    if isinstance(payload, bytes):
        try:
            data = decode_json(payload)
        except ValueError:
            data = None
    if isinstance(data, Mapping) and isinstance(method := data.get("method"), str) and method:
        headers["Mcp-Method"] = method
        fields = SESSION_NAME_FIELDS if protocol_version in SESSION_PROTOCOL_VERSIONS else MCP_NAME_FIELDS
        if (field := fields.get(method)) and isinstance(params := data.get("params"), Mapping):
            value = params.get(field, params.get("task_id") if field == "taskId" else None)
            if isinstance(value, str) and value:
                headers["Mcp-Name"] = encode_mcp_header_value(value)

    trace = trace_context
    if trace is None and (current := current_agent_context()) is not None:
        trace = current.trace_context
    if trace is not None and hasattr(trace, "format"):
        inject_w3c_trace_context(trace, headers=headers)
    return headers


class MCPStreamableHttpClient:
    """Call stateless MCP by default and negotiate session revisions explicitly.

    Without ``transport`` or ``client`` the instance owns one native pooled HTTP client shared by
    every event loop. Call ``aclose`` or use the instance as an asynchronous context manager to
    release it.
    """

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
        token_provider: Callable[[], str | None | Awaitable[str | None]] | None = None,
        headers: Mapping[str, str] | None = None,
        sampling_handler: _InputHandler | None = None,
        elicitation_handler: _InputHandler | None = None,
        roots: RootsSpec | None = None,
        log_handler: _Observer | None = None,
        progress_handler: _Observer | None = None,
        enable_get_sse: bool | None = None,
        allowed_hosts: Sequence[str] | None = None,
        allow_private_addresses: bool = True,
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
        )
        self._max_input_rounds = validated_rounds
        self._on_notification = on_notification
        self._log_handler = log_handler
        self._progress_handler = progress_handler
        self._enable_get_sse = enable_get_sse
        self._token_provider = token_provider
        self._headers = dict(headers or {})
        self._initial_result: dict[str, Any] | None = {} if self.session_id else None
        self._connected = mode == "stateless" or self.session_id is not None
        self._start_lock = anyio.Lock()
        self._tool_headers: dict[str, MCPParameterHeaders] = {}
        self._invalid_tools: set[str] = set()
        self._server_capabilities: dict[str, Any] | None = None
        self._get_sse_task: asyncio.Task[None] | None = None
        self._get_sse_ready: anyio.Event | None = None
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
        with anyio.fail_after(self.timeout_s):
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
            if owned is not None:
                owned.close()

    async def start_get_sse_listener(self) -> None:
        """Open the background ``GET`` SSE notification and server-request listener for an active session."""
        await self._prepare()
        if not self._session_mode or self.session_id is None:
            return
        if self.transport is not None and not self._transport_accepts_method:
            return
        self._ensure_get_sse_task()
        if self._get_sse_ready is not None:
            with anyio.fail_after(self.timeout_s):
                await self._get_sse_ready.wait()

    async def stop_get_sse_listener(self) -> None:
        """Cancel and await the background ``GET`` SSE listener task cleanly."""
        task, self._get_sse_task = self._get_sse_task, None
        self._get_sse_ready = None
        if task is not None and not task.done():
            task.cancel()
            with anyio.CancelScope(shield=True), contextlib.suppress(asyncio.CancelledError):
                await task

    async def list_tools(self, cursor: str | None = None) -> dict[str, Any]:
        """Retrieve registered tools and their routing annotations."""
        return await self.call("tools/list", {"cursor": cursor} if cursor else {})

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        _meta: dict[str, Any] | None = None,
        *,
        input_schema: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Execute a named remote tool."""
        if input_schema is not None:
            self._tool_headers[name] = compile_mcp_parameter_headers(input_schema)
        params: dict[str, Any] = {"name": name, "arguments": arguments or {}}
        if _meta:
            params["_meta"] = _meta
        return await self.call("tools/call", params)

    async def list_resources(self, cursor: str | None = None) -> dict[str, Any]:
        """Retrieve available resources."""
        return await self.call("resources/list", {"cursor": cursor} if cursor else {})

    async def read_resource(self, uri: str) -> dict[str, Any]:
        """Read a resource by URI."""
        return await self.call("resources/read", {"uri": uri})

    async def list_resource_templates(self, cursor: str | None = None) -> dict[str, Any]:
        """Retrieve available resource URI templates."""
        return await self.call("resources/templates/list", {"cursor": cursor} if cursor else {})

    async def subscribe_resource(self, uri: str) -> dict[str, Any]:
        """Subscribe the active session to updates for ``uri``."""
        result = await self.call("resources/subscribe", {"uri": uri})
        if (
            self._session_mode
            and self.session_id is not None
            and self._enable_get_sse is not False
            and (self.transport is None or self._transport_accepts_method)
        ):
            self._ensure_get_sse_task()
        return result

    async def unsubscribe_resource(self, uri: str) -> dict[str, Any]:
        """Unsubscribe the active session from updates for ``uri``."""
        return await self.call("resources/unsubscribe", {"uri": uri})

    async def list_prompts(self, cursor: str | None = None) -> dict[str, Any]:
        """Retrieve available prompts."""
        return await self.call("prompts/list", {"cursor": cursor} if cursor else {})

    async def get_prompt(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        """Get a prompt with optional arguments."""
        return await self.call("prompts/get", {"name": name, "arguments": arguments or {}})

    async def complete(self, ref: Mapping[str, Any], argument: Mapping[str, Any]) -> dict[str, Any]:
        """Request argument completion suggestions via ``completion/complete``."""
        return await self.call("completion/complete", {"ref": dict(ref), "argument": dict(argument)})

    async def ping(self) -> dict[str, Any]:
        """Probe remote peer liveness via ``ping``."""
        return await self.call("ping")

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
        """Open a stateless ``subscriptions/listen`` SSE stream and yield decoded notification frames."""
        await self._prepare()
        filter_payload = _build_listen_notifications(
            notifications,
            resource_subscriptions=resource_subscriptions,
            tools_list_changed=tools_list_changed,
            resources_list_changed=resources_list_changed,
            prompts_list_changed=prompts_list_changed,
            task_ids=task_ids,
        )
        req_id = secrets.token_hex(8)
        params: dict[str, Any] = {"notifications": filter_payload}
        payload: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": "subscriptions/listen", "params": params}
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
            params = {**params, "_meta": meta}
            if "traceparent" in headers:
                params["_meta"]["traceparent"] = headers["traceparent"]
            payload["params"] = params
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

    async def set_logging_level(self, level: str) -> dict[str, Any]:
        """Set the minimum MCP log severity emitted by the remote server via ``logging/setLevel``."""
        if level not in MCP_LOG_LEVELS:
            msg = f"Invalid MCP log level {level!r}; expected one of {', '.join(MCP_LOG_LEVELS)}"
            raise ValueError(msg)
        return await self.call("logging/setLevel", {"level": level})

    async def get_task(self, task_id: str) -> MCPTask:
        """Get the structured state of an MCP task."""
        return self._task_record(await self.call("tasks/get", {"taskId": task_id}))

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
        with anyio.fail_after(self.timeout_s):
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
                interval = task.get("pollIntervalMs")
                await anyio.sleep(max(0.001, interval / 1000) if type(interval) is int and interval >= 0 else 0.25)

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

    async def _invoke_transport(self, method: str, headers: dict[str, str], body: bytes) -> Any:
        assert self.transport is not None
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
    ) -> tuple[dict[str, Any], str | None]:
        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method, "params": params}
        if req_id is not None:
            payload["id"] = req_id
        version = None if handshake else self.protocol_version
        token = await self._current_bearer_token()
        headers = mcp_request_headers(payload, protocol_version=version, session_id=self.session_id, bearer_token=token)
        if not self._session_mode:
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
        return await self._request_stream(self._http_client(), headers, body, req_id)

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
            or self._handlers
        )

    def _ensure_get_sse_task(self) -> None:
        if self._get_sse_task is not None and not self._get_sse_task.done():
            return
        self._get_sse_ready = anyio.Event()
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

    async def _drain_get_sse_events(self, response: bytes | HttpResponseStream | AsyncIterable[bytes]) -> None:
        async for _, event in _events(response):
            if not event.strip():
                continue
            try:
                frame = decode_json(event)
            except (ValueError, msgspec.DecodeError):
                continue
            if not isinstance(frame, dict) or "method" not in frame:
                continue
            if "id" in frame:
                await self._handle_server_request(frame)
                if self._on_notification is not None:
                    await maybe_await(self._on_notification(frame))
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

    async def _call_ready(
        self,
        method: str,
        base: dict[str, Any],
        req_id: str | int | None,
        drive_inputs: bool,
    ) -> dict[str, Any]:
        params = base
        refreshed_schema = False
        for attempt in range(self._max_input_rounds + 1):
            try:
                result, _ = await self._exchange(
                    method, params, req_id if attempt == 0 and req_id is not None else secrets.token_hex(8)
                )
            except MCPClientError as error:
                if self._session_mode or method != "tools/call" or error.code != -32020 or refreshed_schema:
                    raise
                refreshed_schema = True
                await self._refresh_tool(base.get("name"))
                result, _ = await self._exchange(method, params, secrets.token_hex(8))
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


class MCPClient:
    """Unified multi-transport Model Context Protocol client facade.

    Automatically resolves the appropriate ``MCPTransport`` from ``target``:

    - ``MCPServer``, ``MCPCore``, or ``MCPHttpHandler`` -> ``InMemoryMCPTransport``
    - ``StdioServerConfig`` or explicit command sequence -> ``StdioMCPTransport``
    - ``http://`` or ``https://`` URL string -> ``MCPStreamableHttpClient``
    - ``{"mcpServers": {...}}`` config mapping -> ``MultiServerMCPTransport``
    - Any explicit ``MCPTransport`` instance directly
    """

    def __init__(
        self,
        target: Any,
        *,
        sampling_handler: _InputHandler | None = None,
        elicitation_handler: _InputHandler | None = None,
        roots: RootsSpec | None = None,
        log_handler: _Observer | None = None,
        progress_handler: _Observer | None = None,
        headers: Mapping[str, str] | None = None,
        token_provider: Callable[[], str | None | Awaitable[str | None]] | None = None,
        allowed_hosts: Sequence[str] | None = None,
        allow_private_addresses: bool = False,
        max_message_bytes: int = 4_194_304,
        timeout_s: float = 30.0,
        allow_stdio: bool = False,
        mode: MCPMode | None = None,
        http_client: AsyncHttpClient | None = None,
        http_transport: Callable[..., Any] | Mapping[str, Callable[..., Any]] | None = None,
        on_notification: _Observer | None = None,
    ) -> None:
        validated_timeout = require_positive_finite(timeout_s, "timeout_s")
        validated_max_bytes = require_positive_int(max_message_bytes, "max_message_bytes")
        self._transport: MCPTransport = self._resolve_transport(
            target,
            sampling_handler=sampling_handler,
            elicitation_handler=elicitation_handler,
            roots=roots,
            log_handler=log_handler,
            progress_handler=progress_handler,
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

    async def list_tools(self, cursor: str | None = None) -> dict[str, Any]:
        """List available tools from the connected MCP server."""
        return await self._transport.list_tools(cursor=cursor)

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
        setter: Callable[[str], Awaitable[dict[str, Any]]] | None = getattr(self._transport, "set_logging_level", None)
        if not callable(setter):
            msg = f"Transport {type(self._transport).__name__} does not support set_logging_level"
            raise MCPClientError(msg)
        return await setter(level)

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

    async def aclose(self) -> None:
        """Close the underlying transport and release all resources."""
        await self._transport.aclose()

    @staticmethod
    def _resolve_transport(
        target: Any,
        *,
        sampling_handler: _InputHandler | None,
        elicitation_handler: _InputHandler | None,
        roots: RootsSpec | None,
        log_handler: _Observer | None,
        progress_handler: _Observer | None,
        headers: Mapping[str, str] | None,
        token_provider: Callable[[], str | None | Awaitable[str | None]] | None,
        allowed_hosts: Sequence[str] | None,
        allow_private_addresses: bool,
        max_message_bytes: int,
        timeout_s: float,
        allow_stdio: bool,
        mode: MCPMode | None,
        http_client: AsyncHttpClient | None,
        http_transport: Callable[..., Any] | Mapping[str, Callable[..., Any]] | None,
        on_notification: _Observer | None,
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
                on_notification=on_notification,
                allowed_hosts=allowed_hosts,
                allow_private_addresses=allow_private_addresses,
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


def _is_blocked_ip(addr: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        return _is_blocked_ip(addr.ipv4_mapped)
    return (
        not addr.is_global
        or addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_reserved
        or addr.is_multicast
        or addr.is_unspecified
    )


def _transport_accepts_http_method(transport: Callable[..., Any] | None) -> bool:
    if transport is None:
        return False
    shape = callable_shape(transport)
    return len(shape.positional) >= 4


def _normalize_roots_entries(entries: Iterable[_RootEntry]) -> list[dict[str, Any]]:
    normalized: list[dict[str, Any]] = []
    for item in entries:
        if isinstance(item, str):
            normalized.append({"uri": item})
        else:
            normalized.append(dict(item))
    return normalized


def _make_roots_handler(roots: RootsSpec) -> _InputHandler:
    if callable(roots):
        shape = callable_shape(roots)
        takes_params = shape.has_varargs or len(shape.positional) >= 1

        async def _dynamic_roots(params: dict[str, Any]) -> dict[str, Any]:
            raw = await maybe_await(roots(params) if takes_params else roots())
            if isinstance(raw, Mapping):
                raw_list = raw.get("roots")
                if isinstance(raw_list, Sequence) and not isinstance(raw_list, (str, bytes)):
                    return {**raw, "roots": _normalize_roots_entries(raw_list)}
                return dict(raw)
            return {"roots": _normalize_roots_entries(raw)}

        return _dynamic_roots

    if isinstance(roots, (str, bytes)):
        msg = "roots must be a sequence of root URIs/mappings or a callable, not a bare string"
        raise TypeError(msg)
    static_roots = _normalize_roots_entries(roots)

    def _static_roots(_params: dict[str, Any]) -> dict[str, Any]:
        return {"roots": [dict(entry) for entry in static_roots]}

    return _static_roots


def _build_handlers_and_capabilities(
    *,
    client_capabilities: Mapping[str, Any] | None = None,
    input_handlers: Mapping[str, _InputHandler] | None = None,
    sampling_handler: _InputHandler | None = None,
    elicitation_handler: _InputHandler | None = None,
    roots: RootsSpec | None = None,
) -> tuple[dict[str, _InputHandler], dict[str, Any]]:
    capabilities = dict(client_capabilities or {})
    handlers = dict(input_handlers or {})
    if sampling_handler is not None:
        handlers["sampling/createMessage"] = sampling_handler
        capabilities.setdefault("sampling", {"tools": {}})
    if elicitation_handler is not None:
        handlers["elicitation/create"] = elicitation_handler
        capabilities.setdefault("elicitation", {"form": {}, "url": {}})
    if roots is not None:
        handlers["roots/list"] = _make_roots_handler(roots)
        capabilities.setdefault("roots", {})
    for method, capability in _INPUT_CAPABILITIES.items():
        if method in handlers:
            capabilities.setdefault(capability, {"form": {}} if capability == "elicitation" else {})
    return handlers, capabilities


async def _invoke_server_request_handler(
    frame: Mapping[str, Any],
    handlers: Mapping[str, _InputHandler],
    capabilities: Mapping[str, Any],
) -> dict[str, Any]:
    req_id = frame.get("id")
    method = frame.get("method")
    raw_params = frame.get("params")
    params: dict[str, Any] = dict(raw_params) if isinstance(raw_params, Mapping) else {}
    if not isinstance(method, str) or method not in handlers:
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"Client handler not configured for {method!r}"},
        }
    try:
        if method in _INPUT_CAPABILITIES:
            request = MCPInputRequest(method=cast("Any", method), params=params or None)
            check_request(request, capabilities)
            reply = await maybe_await(handlers[method](params))
            validated = check_response(request, dict(reply))
            return {"jsonrpc": "2.0", "id": req_id, "result": validated}
        reply = await maybe_await(handlers[method](params))
        return {"jsonrpc": "2.0", "id": req_id, "result": dict(reply)}
    except Exception as exc:
        logger.debug("MCP client server-request handler failed for %s", method, exc_info=True)
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32603, "message": str(exc) or f"Client handler failed for {method}"},
        }


async def _dispatch_client_notification(
    frame: Mapping[str, Any],
    *,
    log_handler: _Observer | None,
    progress_handler: _Observer | None,
    on_notification: _Observer | None,
) -> None:
    method = frame.get("method")
    raw_params = frame.get("params")
    params: dict[str, Any] = dict(raw_params) if isinstance(raw_params, Mapping) else {}
    if method == "notifications/message" and log_handler is not None:
        await maybe_await(log_handler(params))
    elif method == "notifications/progress" and progress_handler is not None:
        await maybe_await(progress_handler(params))
    if on_notification is not None:
        await maybe_await(on_notification(dict(frame)))


def _build_listen_notifications(
    notifications: Mapping[str, Any] | None = None,
    *,
    resource_subscriptions: Sequence[str] | None = None,
    tools_list_changed: bool | None = None,
    resources_list_changed: bool | None = None,
    prompts_list_changed: bool | None = None,
    task_ids: Sequence[str] | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = dict(notifications) if notifications is not None else {}
    if resource_subscriptions is not None:
        payload["resourceSubscriptions"] = list(resource_subscriptions)
    if tools_list_changed is not None:
        payload["toolsListChanged"] = bool(tools_list_changed)
    if resources_list_changed is not None:
        payload["resourcesListChanged"] = bool(resources_list_changed)
    if prompts_list_changed is not None:
        payload["promptsListChanged"] = bool(prompts_list_changed)
    if task_ids is not None:
        payload["taskIds"] = list(task_ids)
    return payload


def _header(headers: Mapping[str, str], name: str) -> str | None:
    return next((value for key, value in headers.items() if key.lower() == name), None)


async def _read_all_bytes(response: bytes | HttpResponseStream | AsyncIterable[bytes]) -> bytes:
    if isinstance(response, bytes):
        return response
    if isinstance(response, AsyncIterable):
        try:
            chunks = [chunk async for chunk in response]
        finally:
            await aclose_quietly(response)
        return b"".join(chunks)
    return await response.read()


async def _iter_sse_chunks(stream: AsyncIterable[bytes]) -> AsyncIterator[tuple[str | None, str]]:
    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
    buf = ""
    first_chunk = True
    event_name: str | None = None
    data_lines: list[str] = []
    try:
        async for chunk in stream:
            text = decoder.decode(chunk, final=False)
            if first_chunk:
                text = text.removeprefix("\ufeff")
                first_chunk = False
            if not text:
                continue
            buf += text
            while True:
                idx_lf = buf.find("\n")
                idx_cr = buf.find("\r")
                if idx_lf == -1 and idx_cr == -1:
                    break
                if idx_cr != -1 and (idx_lf == -1 or idx_cr < idx_lf):
                    if idx_cr == len(buf) - 1:
                        break
                    line = buf[:idx_cr]
                    buf = buf[idx_cr + 2 :] if buf[idx_cr + 1] == "\n" else buf[idx_cr + 1 :]
                else:
                    line = buf[:idx_lf]
                    buf = buf[idx_lf + 1 :]
                if not line:
                    if data_lines:
                        yield event_name, "\n".join(data_lines)
                    event_name = None
                    data_lines = []
                    continue
                if line.startswith(":"):
                    continue
                field, _, value = line.partition(":")
                value = value.removeprefix(" ")
                if field == "event":
                    event_name = value
                elif field == "data":
                    data_lines.append(value)
        tail = buf + decoder.decode(b"", final=True)
        if tail:
            for line in tail.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
                if not line:
                    if data_lines:
                        yield event_name, "\n".join(data_lines)
                    event_name = None
                    data_lines = []
                    continue
                if line.startswith(":"):
                    continue
                field, _, value = line.partition(":")
                value = value.removeprefix(" ")
                if field == "event":
                    event_name = value
                elif field == "data":
                    data_lines.append(value)
        if data_lines:
            yield event_name, "\n".join(data_lines)
    finally:
        await aclose_quietly(stream)


async def _events(response: bytes | HttpResponseStream | AsyncIterable[bytes]) -> AsyncIterator[tuple[str | None, str]]:
    if isinstance(response, bytes):
        for item in sse_events(response):
            yield item
        return
    if isinstance(response, AsyncIterable):
        async for item in _iter_sse_chunks(response):
            yield item
        return
    while (batch := await response.next_events()) is not None:
        for item in batch:
            yield item


async def _result(
    response: bytes | HttpResponseStream | AsyncIterable[bytes],
    *,
    status: int,
    headers: Mapping[str, str],
    req_id: str | int | None,
    observer: _Observer | None,
    allow_requests: bool = False,
    on_server_request: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
) -> dict[str, Any]:
    if req_id is None and 200 <= status < 300:
        return {}
    if "text/event-stream" in (_header(headers, "content-type") or "").lower():
        async for _, event in _events(response):
            if not event.strip():
                continue
            frame = decode_json(event)
            if isinstance(frame, dict) and "method" in frame:
                if (
                    frame.get("jsonrpc") != "2.0"
                    or not isinstance(frame["method"], str)
                    or ("id" in frame and not allow_requests)
                ):
                    raise MCPClientError("Unexpected MCP server request", status=status)
                if "id" in frame and on_server_request is not None:
                    await on_server_request(frame)
                if observer is not None:
                    await maybe_await(observer(frame))
                continue
            return _response_envelope(frame, status, req_id)
        raise MCPClientError("MCP event stream ended without a response", status=status)
    body = await _read_all_bytes(response)
    try:
        envelope = decode_json(body)
    except ValueError:
        raise MCPClientError("Invalid MCP response body", status=status) from None
    return _response_envelope(envelope, status, req_id)


def _response_envelope(frame: Any, status: int, req_id: str | int | None) -> dict[str, Any]:
    if not isinstance(frame, dict) or frame.get("jsonrpc") != "2.0":
        raise MCPClientError("Invalid MCP JSON-RPC envelope", status=status)
    if "error" in frame:
        error = frame["error"]
        if (
            not isinstance(error, dict)
            or type(error.get("code")) is not int
            or not isinstance(error.get("message"), str)
            or frame.get("id") not in (None, req_id)
            or "result" in frame
        ):
            raise MCPClientError("Invalid MCP JSON-RPC error", status=status)
        raise MCPClientError(error["message"], code=error["code"], status=status, data=error.get("data"))
    if not 200 <= status < 300:
        raise MCPClientError(f"MCP HTTP error {status}", status=status)
    if (
        type(frame.get("id")) is not type(req_id)
        or frame.get("id") != req_id
        or not isinstance(result := frame.get("result"), dict)
    ):
        raise MCPClientError("Invalid MCP JSON-RPC response", status=status)
    return result
