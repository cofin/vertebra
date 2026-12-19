"""In-process zero-socket MCP client transport driving ``MCPServer``, ``MCPCore``, or ``MCPHttpHandler``."""

import asyncio
import contextlib
import itertools
import logging
import secrets
from collections.abc import AsyncIterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Self, cast

import msgspec

from vertebra import __version__
from vertebra.agent.core.awaitables import aclose_quietly, maybe_await
from vertebra.agent.core.context import AgentContext, ProgressReporter
from vertebra.agent.core.validation import require_positive_finite
from vertebra.agent.mcp.client import (
    MCPClientError,
    RootsSpec,
    _build_handlers_and_capabilities,
    _build_listen_notifications,
    _dispatch_client_notification,
    _events,
    _InputHandler,
    _invoke_server_request_handler,
    _Observer,
    _response_envelope,
    mcp_request_headers,
)
from vertebra.agent.mcp.client.models import sanitize_tools_list_result
from vertebra.agent.mcp.models import (
    MCP_LOG_LEVELS,
    MCP_PROTOCOL_VERSION,
    MCP_SESSION_PROTOCOL_VERSION,
    MCPHttpRequest,
)
from vertebra.agent.mcp.protocol import stateless_request_meta
from vertebra.agent.mcp.service import MCPCore
from vertebra.utils.concurrency import fail_after, shield_cleanup
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.agent.mcp.routes import MCPHttpHandler
    from vertebra.agent.mcp.server import MCPServer

__all__ = (
    "InMemoryMCPTransport",
    "is_in_memory_target",
)

logger = logging.getLogger(__name__)


def is_in_memory_target(target: Any) -> bool:
    """Return True when ``target`` is an ``MCPServer``, ``MCPCore``, or ``MCPHttpHandler``."""
    if isinstance(target, MCPCore):
        return True
    core = getattr(target, "core", None)
    if isinstance(core, MCPCore):
        return True
    service = getattr(target, "service", None)
    return isinstance(service, MCPCore)


class InMemoryMCPTransport:
    """Zero-socket in-process ``MCPTransport`` driving ``MCPServer``, ``MCPCore``, or ``MCPHttpHandler`` directly."""

    def __init__(
        self,
        target: "MCPServer | MCPCore | MCPHttpHandler",
        *,
        sampling_handler: _InputHandler | None = None,
        elicitation_handler: _InputHandler | None = None,
        roots: RootsSpec | None = None,
        log_handler: _Observer | None = None,
        progress_handler: _Observer | None = None,
        on_notification: _Observer | None = None,
        client_info: Mapping[str, Any] | None = None,
        client_capabilities: Mapping[str, Any] | None = None,
        context: AgentContext | None = None,
        timeout_s: float = 30.0,
    ) -> None:
        core, server = _unwrap_in_memory_target(target)
        self._core: MCPCore = core
        self._server: Any | None = server
        self._timeout_s = require_positive_finite(timeout_s, "timeout_s")
        self._base_context = context
        self._client_info = (
            dict(client_info) if client_info is not None else {"name": "vertebra", "version": __version__}
        )
        self._handlers, self._capabilities = _build_handlers_and_capabilities(
            client_capabilities=client_capabilities,
            sampling_handler=sampling_handler,
            elicitation_handler=elicitation_handler,
            roots=roots,
        )
        self._log_handler = log_handler
        self._progress_handler = progress_handler
        self._on_notification = on_notification
        self._id_counter = itertools.count(1)
        self._init_lock = asyncio.Lock()
        self._context: AgentContext | None = None
        self._session_id: str | None = None
        self._initial_result: dict[str, Any] | None = None
        self._started_server = False
        self._relay_task: asyncio.Task[None] | None = None
        self._relay_ready: asyncio.Event | None = None
        self._closed = False

    @property
    def core(self) -> MCPCore:
        """Return the underlying ``MCPCore`` driven by this transport."""
        return self._core

    @property
    def session_id(self) -> str | None:
        """Return the active in-memory MCP session identifier once initialized."""
        return self._session_id

    async def __aenter__(self) -> Self:
        try:
            await self.initialize()
        except BaseException:
            await self.aclose()
            raise
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    async def initialize(self) -> dict[str, Any]:
        """Start any unstarted ``MCPServer`` lifespan and initialize an in-process MCP session."""
        if self._is_closed():
            raise MCPClientError("InMemoryMCPTransport is closed")
        if (cached := self._cached_initial_result()) is not None:
            return cached
        async with self._init_lock:
            if self._is_closed():
                raise MCPClientError("InMemoryMCPTransport is closed")
            if (cached := self._cached_initial_result()) is not None:
                return cached
            self._core.require_python_streams()
            if (
                self._server is not None
                and getattr(self._server, "has_lifespan", False)
                and not getattr(self._server, "_started", False)
            ):
                await self._server.startup()
                self._started_server = True

            ctx = self._base_context.fork() if self._base_context is not None else AgentContext()
            ctx.metadata["mcp_stateless_mode"] = False
            ctx.metadata["mcp_protocol_version"] = MCP_SESSION_PROTOCOL_VERSION
            ctx.metadata["mcp_server_request_sender"] = self._handle_outbound_server_frame
            if self._log_handler is not None or self._on_notification is not None:
                ctx.metadata["mcp_log_callback"] = self._handle_log_callback
            self._context = ctx

            req_id = next(self._id_counter)
            init_payload = {
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "initialize",
                "params": {
                    "protocolVersion": MCP_SESSION_PROTOCOL_VERSION,
                    "capabilities": dict(self._capabilities),
                    "clientInfo": dict(self._client_info),
                },
            }
            async with fail_after(self._timeout_s):
                raw_resp = await self._core.handle_payload(encode_json_bytes(init_payload), ctx)
            if raw_resp is None:
                raise MCPClientError("In-memory MCP server returned no initialize response")
            result = _response_envelope(decode_json(raw_resp), 200, req_id)

            sid = ctx.metadata.get("mcp_created_session_id") or ctx.session_id
            if isinstance(sid, str) and sid:
                self._session_id = sid
                ctx.session_id = sid
                ctx.metadata["mcp_session_id"] = sid

            notif_payload = {"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}}
            await self._core.handle_payload(encode_json_bytes(notif_payload), ctx)
            self._initial_result = result
            if self._should_relay_session_stream():
                await self._ensure_session_relay()
            return result

    async def list_tools(
        self,
        cursor: str | None = None,
        *,
        include_output_schema: bool | None = None,
    ) -> dict[str, Any]:
        """List registered tools directly from the in-process server."""
        result = await self._rpc("tools/list", {"cursor": cursor} if cursor else {})
        if include_output_schema is None:
            return result
        return sanitize_tools_list_result(result, include_output_schema=include_output_schema)

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        _meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Invoke a named tool directly in-process and return the raw MCP result mapping."""
        params: dict[str, Any] = {"name": name, "arguments": arguments or {}}
        if _meta:
            params["_meta"] = dict(_meta)
        return await self._rpc("tools/call", params, enable_progress=True)

    async def list_resources(self, cursor: str | None = None) -> dict[str, Any]:
        """List static resources directly from the in-process server."""
        return await self._rpc("resources/list", {"cursor": cursor} if cursor else {})

    async def read_resource(self, uri: str) -> dict[str, Any]:
        """Read a resource URI directly from the in-process server."""
        return await self._rpc("resources/read", {"uri": uri}, enable_progress=True)

    async def list_resource_templates(self, cursor: str | None = None) -> dict[str, Any]:
        """List resource URI templates directly from the in-process server."""
        return await self._rpc("resources/templates/list", {"cursor": cursor} if cursor else {})

    async def subscribe_resource(self, uri: str) -> dict[str, Any]:
        """Subscribe the active in-memory session to updates for ``uri``."""
        result = await self._rpc("resources/subscribe", {"uri": uri})
        if self._on_notification is not None or self._log_handler is not None or self._progress_handler is not None:
            await self._ensure_session_relay()
        return result

    async def unsubscribe_resource(self, uri: str) -> dict[str, Any]:
        """Unsubscribe the active in-memory session from updates for ``uri``."""
        return await self._rpc("resources/unsubscribe", {"uri": uri})

    async def list_prompts(self, cursor: str | None = None) -> dict[str, Any]:
        """List prompt templates directly from the in-process server."""
        return await self._rpc("prompts/list", {"cursor": cursor} if cursor else {})

    async def get_prompt(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        """Render a named prompt directly from the in-process server."""
        return await self._rpc("prompts/get", {"name": name, "arguments": arguments or {}}, enable_progress=True)

    async def complete(self, ref: Mapping[str, Any], argument: Mapping[str, Any]) -> dict[str, Any]:
        """Request argument completion suggestions via ``completion/complete``."""
        return await self._rpc("completion/complete", {"ref": dict(ref), "argument": dict(argument)})

    async def ping(self) -> dict[str, Any]:
        """Probe liveness of the in-process MCP server."""
        return await self._rpc("ping", {})

    async def set_logging_level(self, level: str) -> dict[str, Any]:
        """Set the minimum MCP log severity emitted by the in-process server."""
        if level not in MCP_LOG_LEVELS:
            msg = f"Invalid MCP log level {level!r}; expected one of {', '.join(MCP_LOG_LEVELS)}"
            raise ValueError(msg)
        return await self._rpc("logging/setLevel", {"level": level})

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
        """Stream stateless ``subscriptions/listen`` notifications directly from ``MCPCore``."""
        await self.initialize()
        filter_payload = _build_listen_notifications(
            notifications,
            resource_subscriptions=resource_subscriptions,
            tools_list_changed=tools_list_changed,
            resources_list_changed=resources_list_changed,
            prompts_list_changed=prompts_list_changed,
            task_ids=task_ids,
        )
        req_id = secrets.token_hex(8)
        meta = stateless_request_meta(
            client_info=self._client_info,
            capabilities=self._capabilities,
            protocol_version=MCP_PROTOCOL_VERSION,
        )
        payload = {
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "subscriptions/listen",
            "params": {"notifications": filter_payload, "_meta": meta},
        }
        headers = mcp_request_headers(payload, protocol_version=MCP_PROTOCOL_VERSION)
        listen_ctx = self._base_context.fork() if self._base_context is not None else AgentContext()
        response = await self._core.handle(
            MCPHttpRequest(
                method="POST",
                path=self._core.config.path,
                headers=headers,
                body=encode_json_bytes(payload),
                context=listen_ctx,
            )
        )
        if response.stream is None:
            envelope = decode_json(response.body) if response.body else {}
            _response_envelope(envelope, response.status, req_id)
            return

        stream = cast("AsyncIterator[bytes]", response.stream)
        async for _, event in _events(stream):
            if not event.strip():
                continue
            frame = decode_json(event)
            if not isinstance(frame, dict):
                continue
            if "error" in frame:
                _response_envelope(frame, response.status, req_id)
                return
            if "method" in frame:
                yield frame
                continue
            if frame.get("id") == req_id and isinstance(frame.get("result"), dict):
                return

    async def aclose(self) -> None:
        """Stop the notification relay, close the in-memory session, and shut down any owned lifespan."""
        if self._closed:
            return
        self._closed = True
        relay_task, self._relay_task = self._relay_task, None
        self._relay_ready = None
        if relay_task is not None and not relay_task.done():
            relay_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await shield_cleanup(relay_task)
        session_id, self._session_id = self._session_id, None
        ctx, self._context = self._context, None
        self._initial_result = None
        if session_id is not None:
            owner_id = self._core.caller_owner(ctx)
            self._core.close_session_stream(session_id)
            with contextlib.suppress(Exception):
                await self._core.session_store.delete(session_id, owner_id)
        if ctx is not None:
            ctx.metadata.pop("mcp_server_request_sender", None)
            ctx.metadata.pop("mcp_log_callback", None)
        if self._started_server and self._server is not None:
            self._started_server = False
            await self._server.shutdown()

    def _is_closed(self) -> bool:
        return self._closed

    def _cached_initial_result(self) -> dict[str, Any] | None:
        return self._initial_result

    async def _rpc(
        self,
        method: str,
        params: dict[str, Any],
        *,
        enable_progress: bool = False,
    ) -> dict[str, Any]:
        if self._closed:
            raise MCPClientError("InMemoryMCPTransport is closed")
        await self.initialize()
        assert self._context is not None
        req_id = next(self._id_counter)
        call_params = dict(params)
        req_ctx = self._make_request_context(call_params, req_id, enable_progress=enable_progress)
        payload = {"jsonrpc": "2.0", "id": req_id, "method": method, "params": call_params}
        async with fail_after(self._timeout_s):
            raw_resp = await self._core.handle_payload(encode_json_bytes(payload), req_ctx)
        if raw_resp is None:
            raise MCPClientError(f"In-memory MCP server returned no response for {method}")
        return _response_envelope(decode_json(raw_resp), 200, req_id)

    def _make_request_context(
        self,
        params: dict[str, Any],
        req_id: int,
        *,
        enable_progress: bool,
    ) -> AgentContext:
        assert self._context is not None
        if not enable_progress or (self._progress_handler is None and self._on_notification is None):
            return self._context
        raw_meta = params.get("_meta")
        meta_dict: dict[str, Any] = dict(raw_meta) if isinstance(raw_meta, Mapping) else {}
        token = meta_dict.get("progressToken")
        if not isinstance(token, (str, int)) or isinstance(token, bool):
            token = f"prog-{req_id}"
            meta_dict["progressToken"] = token
            params["_meta"] = meta_dict
        reporter = ProgressReporter(callback=self._handle_progress_callback, progress_token=token)
        return AgentContext(
            identity=self._context.identity,
            session_id=self._context.session_id,
            turn_id=self._context.turn_id,
            cancellation_token=self._context.cancellation_token,
            progress_reporter=reporter,
            trace_context=self._context.trace_context,
            metadata=self._context.metadata,
            meta=meta_dict,
        )

    def _should_relay_session_stream(self) -> bool:
        return bool(
            self._session_id is not None
            and (
                self._on_notification is not None or self._log_handler is not None or self._progress_handler is not None
            )
        )

    async def _ensure_session_relay(self) -> None:
        if self._session_id is None:
            return
        if self._relay_task is not None and not self._relay_task.done():
            return
        self._relay_ready = asyncio.Event()
        self._relay_task = asyncio.create_task(self._run_session_relay(self._session_id))
        async with fail_after(self._timeout_s):
            await self._relay_ready.wait()

    async def _run_session_relay(self, session_id: str) -> None:
        ready = self._relay_ready
        stream: AsyncIterator[bytes] | None = None
        try:
            owner_id = self._core.caller_owner(self._context)
            stream = cast("AsyncIterator[bytes]", await self._core.open_session_stream(session_id, owner_id=owner_id))
            if ready is not None:
                ready.set()
            async for _, event in _events(stream):
                if not event.strip():
                    continue
                try:
                    frame = decode_json(event)
                except (ValueError, msgspec.DecodeError):
                    continue
                if isinstance(frame, dict) and "method" in frame:
                    if "id" in frame:
                        await self._handle_server_request(frame)
                    else:
                        await _dispatch_client_notification(
                            frame,
                            log_handler=self._log_handler,
                            progress_handler=self._progress_handler,
                            on_notification=self._on_notification,
                        )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("InMemoryMCPTransport session relay exited", exc_info=True)
        finally:
            if ready is not None:
                ready.set()
            if stream is not None:
                await aclose_quietly(stream)

    async def _handle_outbound_server_frame(self, encoded: bytes) -> None:
        try:
            frame = decode_json(encoded)
        except (ValueError, msgspec.DecodeError):
            return
        if not isinstance(frame, dict) or "method" not in frame:
            return
        if "id" in frame:
            await self._handle_server_request(frame)
            return
        await _dispatch_client_notification(
            frame,
            log_handler=self._log_handler,
            progress_handler=self._progress_handler,
            on_notification=self._on_notification,
        )

    async def _handle_server_request(self, frame: dict[str, Any]) -> None:
        response_envelope = await _invoke_server_request_handler(frame, self._handlers, self._capabilities)
        self._core.submit_client_response(self._session_id, response_envelope, context=self._context)
        if self._on_notification is not None:
            await maybe_await(self._on_notification(frame))

    async def _handle_log_callback(self, log_params: dict[str, Any]) -> None:
        frame = {"jsonrpc": "2.0", "method": "notifications/message", "params": dict(log_params)}
        await _dispatch_client_notification(
            frame,
            log_handler=self._log_handler,
            progress_handler=None,
            on_notification=self._on_notification,
        )

    async def _handle_progress_callback(self, progress_params: dict[str, Any]) -> None:
        frame = {"jsonrpc": "2.0", "method": "notifications/progress", "params": dict(progress_params)}
        await _dispatch_client_notification(
            frame,
            log_handler=None,
            progress_handler=self._progress_handler,
            on_notification=self._on_notification,
        )


def _unwrap_in_memory_target(target: Any) -> tuple[MCPCore, Any | None]:
    if isinstance(target, MCPCore):
        return target, None
    core = getattr(target, "core", None)
    if isinstance(core, MCPCore):
        server = (
            target
            if callable(getattr(target, "startup", None)) and callable(getattr(target, "shutdown", None))
            else None
        )
        return core, server
    service = getattr(target, "service", None)
    if isinstance(service, MCPCore):
        return service, None
    msg = f"InMemoryMCPTransport requires MCPServer, MCPCore, or MCPHttpHandler; got {type(target).__name__}"
    raise TypeError(msg)
