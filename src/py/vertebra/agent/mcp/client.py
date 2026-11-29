"""Model Context Protocol Streamable HTTP client and routing header helpers."""

import asyncio
import inspect
import secrets
import urllib.error
import urllib.request
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from typing import Any, Literal, NotRequired, Self, TypedDict, cast

import anyio
import msgspec

from vertebra import __version__
from vertebra.agent.core.context import current_agent_context
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, MCP_SESSION_PROTOCOL_VERSION, SESSION_PROTOCOL_VERSIONS
from vertebra.agent.mcp.mrtr import MCPInputRequest, _check_request, _check_response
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
from vertebra.agent.providers._http import iter_sse
from vertebra.telemetry.genai import inject_w3c_trace_context
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = [
    "MCPClientError",
    "MCPInputPending",
    "MCPStreamableHttpClient",
    "MCPTask",
    "decode_mcp_header_value",
    "encode_mcp_header_value",
    "mcp_request_headers",
]

_TASK_METHODS = {f"tasks/{operation}": "taskId" for operation in ("get", "update", "cancel")}
MCP_NAME_FIELDS = {**CORE_NAME_FIELDS, **_TASK_METHODS}
_INPUT_METHODS = {"tools/call", "prompts/get", "resources/read"}
_INPUT_CAPABILITIES = {"roots/list": "roots", "sampling/createMessage": "sampling", "elicitation/create": "elicitation"}
_STATELESS_ERRORS = {-32020, -32021, -32022}
_TASKS = "io.modelcontextprotocol/tasks"
_SKILLS = "io.modelcontextprotocol/skills"

type MCPMode = Literal["stateless", "session", "auto"]
type _InputHandler = Callable[[dict[str, Any]], Mapping[str, Any] | Awaitable[Mapping[str, Any]]]
type _Observer = Callable[[dict[str, Any]], Any]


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


def _header(headers: Mapping[str, str], name: str) -> str | None:
    return next((value for key, value in headers.items() if key.lower() == name), None)


class _BufferedStream:
    def __init__(self, body: bytes) -> None:
        self.body = body

    async def aiter_bytes(self) -> AsyncIterator[bytes]:
        if self.body:
            yield self.body


async def _result(
    response: Any,
    *,
    status: int,
    headers: Mapping[str, str],
    req_id: str | int | None,
    observer: _Observer | None,
    allow_requests: bool = False,
) -> dict[str, Any]:
    if req_id is None and 200 <= status < 300:
        return {}
    if "text/event-stream" in (_header(headers, "content-type") or "").lower():
        stream = _BufferedStream(response) if isinstance(response, bytes) else response
        async for _, event in iter_sse(stream):
            frame = decode_json(event)
            if isinstance(frame, dict) and "method" in frame:
                if (
                    frame.get("jsonrpc") != "2.0"
                    or not isinstance(frame["method"], str)
                    or ("id" in frame and not allow_requests)
                ):
                    raise MCPClientError("Unexpected MCP server request", status=status)
                if observer is not None:
                    observed = observer(frame)
                    if inspect.isawaitable(observed):
                        await observed
                continue
            return _response_envelope(frame, status, req_id)
        raise MCPClientError("MCP event stream ended without a response", status=status)
    body = response if isinstance(response, bytes) else await response.aread()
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


async def _close_owned_clients(owned: dict[asyncio.AbstractEventLoop, Any]) -> None:
    """Close every pooled client in ``owned`` on the event loop that created it.

    The mapping is emptied before the first close, so a concurrent call creates a new client.
    A client whose loop has stopped is dropped, because its connections ended with that loop.
    """
    running = asyncio.get_running_loop()
    clients = list(owned.items())
    owned.clear()
    for loop, client in clients:
        if loop is running:
            await client.aclose()
        elif loop.is_running():
            await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(client.aclose(), loop))


def _owned_client(owned: dict[asyncio.AbstractEventLoop, Any], create: Callable[[], Any]) -> Any:
    """Return the pooled client of the running event loop, calling ``create`` on first use."""
    loop = asyncio.get_running_loop()
    client = owned.get(loop)
    if client is None:
        for stale in [candidate for candidate in owned if candidate.is_closed()]:
            del owned[stale]
        client = owned[loop] = create()
    return client


class MCPStreamableHttpClient:
    """Call stateless MCP by default and negotiate session revisions explicitly.

    Without ``transport`` or ``client`` the instance owns one pooled HTTP client per event loop.
    Call ``aclose`` or use the instance as an asynchronous context manager to release it.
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
        client: Any | None = None,
        client_info: Mapping[str, Any] | None = None,
        client_capabilities: Mapping[str, Any] | None = None,
        input_handlers: Mapping[str, _InputHandler] | None = None,
        max_input_rounds: int = 10,
        on_notification: _Observer | None = None,
        token_provider: Callable[[], str | None | Awaitable[str | None]] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        if protocol_version not in (MCP_PROTOCOL_VERSION, *SESSION_PROTOCOL_VERSIONS):
            raise ValueError("Unsupported MCP client protocol version")
        if max_input_rounds < 0 or timeout_s <= 0:
            raise ValueError("MCP client requires a positive timeout and nonnegative input round limit")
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
        self.timeout_s = timeout_s
        self.transport = transport
        self.session_id = session_id if self._session_mode else None
        self._client = client
        self._owned_clients: dict[asyncio.AbstractEventLoop, Any] = {}
        self._client_info = (
            dict(client_info) if client_info is not None else {"name": "vertebra", "version": __version__}
        )
        self._capabilities = dict(client_capabilities or {})
        self._handlers = dict(input_handlers or {})
        for method, capability in _INPUT_CAPABILITIES.items():
            if method in self._handlers:
                self._capabilities.setdefault(capability, {"form": {}} if capability == "elicitation" else {})
        self._max_input_rounds = max_input_rounds
        self._on_notification = on_notification
        self._token_provider = token_provider
        self._headers = dict(headers or {})
        self._initial_result: dict[str, Any] | None = {} if self.session_id else None
        self._connected = mode == "stateless" or self.session_id is not None
        self._start_lock = anyio.Lock()
        self._tool_headers: dict[str, MCPParameterHeaders] = {}
        self._invalid_tools: set[str] = set()
        self._server_capabilities: dict[str, Any] | None = None

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    def _http_client(self) -> Any | None:
        """Return the injected client, the pooled client of the running loop, or None without ``httpx2``."""
        if self._client is not None:
            return self._client
        if (httpx2 := import_optional("httpx2")) is None:
            return None
        return _owned_client(
            self._owned_clients, lambda: httpx2.AsyncClient(timeout=self.timeout_s, follow_redirects=False)
        )

    async def _current_bearer_token(self) -> str | None:
        token = self._token_provider() if self._token_provider is not None else self.bearer_token
        return await token if inspect.isawaitable(token) else token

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
            raw = self.transport(self.base_url, headers, body)
            if inspect.isawaitable(raw):
                raw = await raw
            status, response_headers, content = raw if isinstance(raw, tuple) else (200, {}, raw)
            result = await self._read(content, status, response_headers, req_id)
            return result, _header(response_headers, "mcp-session-id")
        if (client := self._http_client()) is not None:
            return await self._request_pooled(client, headers, body, req_id)
        status, response_headers, content = await anyio.to_thread.run_sync(
            _default_http_request,
            "POST",
            self.base_url,
            headers,
            body,
            self.timeout_s,
        )
        return await self._read(content, status, response_headers, req_id), _header(response_headers, "mcp-session-id")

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

    async def _request_pooled(
        self,
        client: Any,
        headers: dict[str, str],
        body: bytes,
        req_id: str | int | None,
    ) -> tuple[dict[str, Any], str | None]:
        async with client.stream(
            "POST", self.base_url, headers=headers, content=body, follow_redirects=False
        ) as response:
            result = await self._read(response, response.status_code, response.headers, req_id)
            return result, _header(response.headers, "mcp-session-id")

    async def _read(
        self,
        response: Any,
        status: int,
        headers: Mapping[str, str],
        req_id: str | int | None,
    ) -> dict[str, Any]:
        return await _result(
            response,
            status=status,
            headers=headers,
            req_id=req_id,
            observer=self._on_notification,
            allow_requests=self._session_mode,
        )

    async def _prepare(self) -> dict[str, Any] | None:
        if self._connected:
            return None
        async with self._start_lock:
            if self._connected:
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
                    "capabilities": {
                        name: value
                        for name, value in self._capabilities.items()
                        if name not in _INPUT_CAPABILITIES.values()
                    },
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
            return result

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
            _check_request(request, self._capabilities)
            requests[key] = request
        responses = {}
        for key, request in requests.items():
            reply = self._handlers[request.method](request.params or {})
            if inspect.isawaitable(reply):
                reply = await reply
            responses[key] = _check_response(request, dict(reply))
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
        while True:
            page, _ = await self._exchange("tools/list", {"cursor": cursor} if cursor else {}, secrets.token_hex(8))
            self._remember_tools(page)
            cursor = page.get("nextCursor")
            if name in self._tool_headers or not isinstance(cursor, str) or not cursor or cursor in seen:
                return
            seen.add(cursor)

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

    async def discover(self) -> dict[str, Any]:
        """Read the server's advertised protocol revisions and capabilities."""
        return await self.call("server/discover")

    async def initialize(self) -> dict[str, Any]:
        """Discover a stateless peer or initialize the selected session transport."""
        return await self.discover()

    async def aclose(self) -> None:
        """Terminate an initialized session, then close the pooled clients this instance created.

        The client of the running loop is awaited. A client created on another loop that is still
        running is closed on that loop. An injected client is never closed. A later call creates a
        new pooled client, and a second ``aclose`` does nothing.
        """
        try:
            await self._end_session()
        finally:
            await _close_owned_clients(self._owned_clients)

    async def _end_session(self) -> None:
        session = self.session_id if self._session_mode else None
        if session is None:
            return
        client = self._client
        if client is None and self.transport is None:
            client = self._http_client()
        token = await self._current_bearer_token() if client is not None or self.transport is None else None
        headers = self._wire_headers(
            mcp_request_headers({}, protocol_version=self.protocol_version, session_id=session, bearer_token=token)
        )
        if client is not None:
            response = await client.delete(self.base_url, headers=headers, follow_redirects=False)
            if response.status_code not in (404, 405):
                response.raise_for_status()
        elif self.transport is None:
            status, _, _ = await anyio.to_thread.run_sync(
                _default_http_request,
                "DELETE",
                self.base_url,
                headers,
                b"",
                self.timeout_s,
            )
            if not 200 <= status < 300 and status not in (404, 405):
                raise MCPClientError("MCP session termination failed", status=status)
        self.session_id = None
        self._connected = False
        self._initial_result = None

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

    async def list_prompts(self, cursor: str | None = None) -> dict[str, Any]:
        """Retrieve available prompts."""
        return await self.call("prompts/list", {"cursor": cursor} if cursor else {})

    async def get_prompt(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        """Get a prompt with optional arguments."""
        return await self.call("prompts/get", {"name": name, "arguments": arguments or {}})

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

    async def list_skills(self, cursor: str | None = None) -> dict[str, Any]:
        """List the peer's advertised skills."""
        await self._require_skills()
        return await self.call("skills/list", {"cursor": cursor} if cursor else {})

    async def get_skill(self, name: str) -> dict[str, Any]:
        """Get a skill by its SKILL.md URI, or by name on a session revision."""
        await self._require_skills()
        return await self.call("skills/get", {"name" if self._session_mode else "uri": name})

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
        return cast(MCPTask, task)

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
                    observed = on_task(task)
                    if inspect.isawaitable(observed):
                        await observed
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


class _MCPRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> None:
        """Leave redirect handling to explicit endpoint configuration."""
        return None


def _default_http_request(
    method: str,
    url: str,
    headers: dict[str, str],
    body: bytes,
    timeout_s: float,
) -> tuple[int, dict[str, str], bytes]:
    req = urllib.request.Request(url, data=body if method == "POST" else None, headers=headers, method=method)
    try:
        with urllib.request.build_opener(_MCPRedirectHandler()).open(req, timeout=timeout_s) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as exc:
        with exc:
            return exc.code, dict(exc.headers), exc.read()
