"""MCP transport contract, wire types, routing headers, and response handling."""

import codecs
import logging
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from typing import Any, Final, Literal, NotRequired, Protocol, Self, TypedDict, cast, runtime_checkable
from urllib.parse import urlsplit

import msgspec

from vertebra.agent.core.awaitables import aclose_quietly, maybe_await
from vertebra.agent.core.context import current_agent_context
from vertebra.agent.core.jsonrpc import callable_shape
from vertebra.agent.core.validation import (
    is_disallowed_ip,
    match_allowed_host,
    parse_literal_ip,
    require_positive_int,
    validate_allowed_host_patterns,
)
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, SESSION_PROTOCOL_VERSIONS
from vertebra.agent.mcp.mrtr import MCPInputRequest, check_request, check_response
from vertebra.agent.mcp.protocol import (
    MCP_HTTP_ACCEPT,
    SESSION_NAME_FIELDS,
    decode_mcp_header_value,
    encode_mcp_header_value,
)
from vertebra.agent.mcp.protocol import MCP_NAME_FIELDS as CORE_NAME_FIELDS
from vertebra.agent.mcp.sse_text import sse_events
from vertebra.telemetry.genai import inject_w3c_trace_context
from vertebra.utils.http_client import HttpResponseStream
from vertebra.utils.serializers import decode_json, encode_json
from vertebra.utils.validation import contains_control_or_whitespace

__all__ = (
    "MAX_OUTPUT_SCHEMA_CHARS",
    "CallToolResult",
    "MCPClientError",
    "MCPInputPending",
    "MCPTask",
    "MCPTransport",
    "_build_handlers_and_capabilities",
    "_build_listen_notifications",
    "_dispatch_client_notification",
    "_events",
    "_header",
    "_invoke_server_request_handler",
    "_read_all_bytes",
    "_response_envelope",
    "_result",
    "_transport_accepts_http_method",
    "decode_mcp_header_value",
    "encode_mcp_header_value",
    "mcp_request_headers",
    "sanitize_output_schema",
    "sanitize_tools_list_result",
    "validate_mcp_server_url",
)

logger = logging.getLogger(__name__)
MAX_OUTPUT_SCHEMA_CHARS: Final[int] = 16_384
_TASK_METHODS = {f"tasks/{operation}": "taskId" for operation in ("get", "update", "cancel")}
_EVENT_METHODS = {f"events/{operation}": "name" for operation in ("poll", "subscribe", "stream")}
MCP_NAME_FIELDS = {**CORE_NAME_FIELDS, **_TASK_METHODS, **_EVENT_METHODS}
_SESSION_EVENT_NAME_FIELDS = {**SESSION_NAME_FIELDS, **_EVENT_METHODS}
_EVENTS: Final = "io.modelcontextprotocol/events"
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
    pollInterval: NotRequired[int]
    """Minimum time between poll requests in milliseconds on 2025-11-25 peers."""
    ttl: NotRequired[int | None]
    """Requested task retention lifetime in milliseconds, or ``None`` for unlimited."""
    statusMessage: NotRequired[str]
    """Optional human-readable progress or failure detail."""
    createdAt: NotRequired[str]
    """ISO-8601 timestamp when the task was created."""
    lastUpdatedAt: NotRequired[str]
    """ISO-8601 timestamp when the task state last changed."""
    error: NotRequired[dict[str, Any]]
    """JSON-RPC error payload when the task ended in failure."""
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
    def from_raw(cls, payload: Mapping[str, Any]) -> "CallToolResult":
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
        return decode_json(text, type=target_type)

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

    async def list_tools(
        self,
        cursor: str | None = None,
        *,
        include_output_schema: bool | None = None,
    ) -> dict[str, Any]:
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
        literal_addr = parse_literal_ip(host)
        if literal_addr is not None and is_disallowed_ip(literal_addr):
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
        fields = _SESSION_EVENT_NAME_FIELDS if protocol_version in SESSION_PROTOCOL_VERSIONS else MCP_NAME_FIELDS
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


def sanitize_output_schema(
    schema: Any,
    *,
    tool_name: str = "",
    include_output_schema: bool = False,
    max_chars: int = MAX_OUTPUT_SCHEMA_CHARS,
) -> dict[str, Any] | None:
    """Validate and optionally omit an MCP tool ``outputSchema`` exceeding ``max_chars``."""
    require_positive_int(max_chars, "max_chars")
    if not include_output_schema or schema is None or not isinstance(schema, Mapping):
        return None
    schema_dict = dict(schema)
    serialized = encode_json(schema_dict)
    if len(serialized) > max_chars:
        logger.warning(
            "Omitting oversized MCP outputSchema for tool %r (%d chars > %d max_chars)",
            tool_name or "<unknown>",
            len(serialized),
            max_chars,
        )
        return None
    return schema_dict


def sanitize_tools_list_result(
    result: dict[str, Any],
    *,
    include_output_schema: bool = False,
    max_chars: int = MAX_OUTPUT_SCHEMA_CHARS,
) -> dict[str, Any]:
    """Strip or size-cap ``outputSchema`` entries across a ``tools/list`` response payload."""
    require_positive_int(max_chars, "max_chars")
    raw_tools = result.get("tools")
    if not isinstance(raw_tools, list):
        return result
    sanitized_tools: list[Any] = []
    for entry in raw_tools:
        if not isinstance(entry, Mapping):
            sanitized_tools.append(entry)
            continue
        copied = dict(entry)
        tool_name = str(copied.get("name") or "")
        if "outputSchema" in copied or "output_schema" in copied:
            raw_schema = copied.pop("outputSchema", None)
            if raw_schema is None:
                raw_schema = copied.pop("output_schema", None)
            else:
                copied.pop("output_schema", None)
            cleaned = sanitize_output_schema(
                raw_schema,
                tool_name=tool_name,
                include_output_schema=include_output_schema,
                max_chars=max_chars,
            )
            if cleaned is not None:
                copied["outputSchema"] = cleaned
        sanitized_tools.append(copied)
    return {**result, "tools": sanitized_tools}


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
    event_handler: _Observer | None = None,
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
    if event_handler is not None:
        extensions = (
            dict(capabilities.get("extensions") or {}) if isinstance(capabilities.get("extensions"), Mapping) else {}
        )
        extensions.setdefault(_EVENTS, {})
        capabilities["extensions"] = extensions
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
    event_handler: _Observer | None = None,
) -> None:
    method = frame.get("method")
    raw_params = frame.get("params")
    params: dict[str, Any] = dict(raw_params) if isinstance(raw_params, Mapping) else {}
    if method == "notifications/message" and log_handler is not None:
        await maybe_await(log_handler(params))
    elif method == "notifications/progress" and progress_handler is not None:
        await maybe_await(progress_handler(params))
    elif method in ("notifications/events/event", "notifications/events/terminated") and event_handler is not None:
        await maybe_await(event_handler(dict(frame)))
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
    event_subscriptions: Sequence[str] | None = None,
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
    if event_subscriptions is not None:
        payload["eventSubscriptions"] = list(event_subscriptions)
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


async def _iter_sse_chunks(
    stream: AsyncIterable[bytes],
    *,
    on_event_id: Callable[[str | None], None] | None = None,
) -> AsyncIterator[tuple[str | None, str]]:
    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
    buf = ""
    first_chunk = True
    event_name: str | None = None
    data_lines: list[str] = []
    pending_id: str | None = None
    has_id = False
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
                    if has_id:
                        if on_event_id is not None:
                            on_event_id(pending_id)
                        has_id = False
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
                elif field == "id" and "\x00" not in value:
                    pending_id = value or None
                    has_id = True
        tail = buf + decoder.decode(b"", final=True)
        if tail:
            for line in tail.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
                if not line:
                    if has_id:
                        if on_event_id is not None:
                            on_event_id(pending_id)
                        has_id = False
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
                elif field == "id" and "\x00" not in value:
                    pending_id = value or None
                    has_id = True
        if data_lines:
            yield event_name, "\n".join(data_lines)
    finally:
        await aclose_quietly(stream)


async def _iter_single_bytes(data: bytes) -> AsyncIterator[bytes]:
    if data:
        yield data


async def _iter_http_stream_chunks(response: HttpResponseStream) -> AsyncIterator[bytes]:
    while (chunk := await response.next_chunk()) is not None:
        if chunk:
            yield chunk


async def _events(
    response: bytes | HttpResponseStream | AsyncIterable[bytes],
    *,
    on_event_id: Callable[[str | None], None] | None = None,
) -> AsyncIterator[tuple[str | None, str]]:
    if isinstance(response, bytes):
        if on_event_id is not None:
            async for item in _iter_sse_chunks(_iter_single_bytes(response), on_event_id=on_event_id):
                yield item
            return
        for item in sse_events(response):
            yield item
        return
    if isinstance(response, AsyncIterable):
        async for item in _iter_sse_chunks(response, on_event_id=on_event_id):
            yield item
        return
    if on_event_id is not None:
        async for item in _iter_sse_chunks(_iter_http_stream_chunks(response), on_event_id=on_event_id):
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
