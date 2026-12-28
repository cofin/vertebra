"""SSE framing, session streams, POST progress streams, and server-initiated requests for ``MCPCore``."""

import asyncio
import contextlib
import logging
import secrets
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Final

from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext, ProgressReporter, bind_agent_context, reset_agent_context
from vertebra.agent.core.jsonrpc import INTERNAL_ERROR, INVALID_PARAMS, INVALID_REQUEST, JSONRPCError, JSONRPCException
from vertebra.agent.core.schema import ToolArgumentError
from vertebra.agent.core.sse import SseFrame, StreamLimitExceededError
from vertebra.agent.mcp._core.base import CoreBase
from vertebra.agent.mcp.models import (
    MCP_PROTOCOL_VERSION,
    SESSION_CAPACITY_EXHAUSTED,
    SUPPORTED_PROTOCOL_VERSIONS,
    MCPHttpResponse,
    NegotiatedProtocol,
)
from vertebra.agent.mcp.tasks import TaskLookupError, TaskRecord, TaskStateError
from vertebra.utils.concurrency import fail_after
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.agent.core.schema import Tool
    from vertebra.agent.mcp.sessions import MCPSession

__all__ = ("PendingServerRequest", "StreamHandlers", "TaskHandlers")

logger = logging.getLogger("vertebra.agent.mcp.service")


class StreamHandlers(CoreBase):
    """SSE stream framing, POST progress streams, lazy SSE upgrade, and server requests for ``MCPCore``."""

    def _next_event_id(self) -> str:
        """Return an event id unique across workers that share one replay cache."""
        return self._event_ids.next()

    def _make_sse_frame(
        self, payload: Mapping[str, Any], *, event: str = "message", stateless: bool = False
    ) -> SseFrame:
        return SseFrame(
            id="" if stateless else self._next_event_id(),
            event=event,
            data=encode_json_bytes(payload),
        )

    def _stream_capacity_rejection(self, req_id: Any) -> tuple[int, bytes]:
        """Return the response the ingress sends when an owner is at its stream limit."""
        body = encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {
                    "code": SESSION_CAPACITY_EXHAUSTED,
                    "message": f"Maximum concurrent SSE streams ({self.config.max_streams_per_owner}) exceeded for owner",
                },
            }
        )
        return 503, body

    def _open_session_stream_ids(self) -> set[str]:
        """Return recorded session streams that are still open, dropping closed ones."""
        open_ids = self._session_streams & set(self.stream_broker.active_stream_ids())
        self._session_streams = open_ids
        return open_ids

    def _open_post_progress_stream(
        self,
        *,
        decoded_body: Any,
        context: AgentContext,
        negotiated: NegotiatedProtocol,
        progress_token: str | int,
        session: "MCPSession | None",
        frame_method: str | None,
        current_etag: str | None,
    ) -> MCPHttpResponse:
        broker = self.stream_broker
        owner_id = self.caller_owner(context)
        stream_id = f"req-{secrets.token_hex(12)}"
        broker.open_topic(stream_id, owner_id=owner_id)

        async def _emit_post_progress(progress_payload: dict[str, Any]) -> None:
            frame = self._make_sse_frame(
                {
                    "jsonrpc": "2.0",
                    "method": "notifications/progress",
                    "params": progress_payload,
                },
                stateless=negotiated.stateless,
            )
            broker.publish(stream_id, frame)

        context.progress_reporter = ProgressReporter(
            callback=_emit_post_progress,
            progress_token=progress_token,
        )

        async def _send_post_server_request(payload: bytes) -> None:
            frame = SseFrame(
                id="" if negotiated.stateless else self._next_event_id(),
                event="message",
                data=payload,
            )
            broker.publish(stream_id, frame)

        if not negotiated.stateless:
            context.metadata["mcp_server_request_sender"] = _send_post_server_request

        async def _run_dispatch() -> None:
            token = bind_agent_context(context)
            try:
                resp_bytes = await self._dispatch_decoded(decoded_body, context, stateless=negotiated.stateless)
            except Exception:
                logger.exception("MCP POST stream dispatch failed")
                req_id = decoded_body.get("id") if isinstance(decoded_body, Mapping) else None
                resp_bytes = encode_json_bytes(
                    {"jsonrpc": "2.0", "id": req_id, "error": {"code": INTERNAL_ERROR, "message": "Internal error"}}
                )
            finally:
                reset_agent_context(token)
            final_frame = SseFrame(
                id="" if negotiated.stateless else self._next_event_id(),
                event="message",
                data=resp_bytes if resp_bytes is not None else b"",
            )
            broker.publish(stream_id, final_frame, terminal=True)

        req_id = decoded_body.get("id") if isinstance(decoded_body, Mapping) else None
        try:
            stream = broker.attach(
                stream_id,
                owner_id=owner_id,
                replay="retained",
                heartbeat_seconds=self.config.sse_heartbeat_seconds,
                max_streams_per_owner=self.config.max_streams_per_owner,
                rejection=self._stream_capacity_rejection(req_id),
                evict_on_detach=True,
                on_detach=self._cancel_dispatch,
            )
        except StreamLimitExceededError as exc:
            broker.close_session(stream_id)
            return self._jsonrpc_http_error(
                status=503,
                code=SESSION_CAPACITY_EXHAUSTED,
                message=str(exc),
                req_id=req_id,
            )
        except BaseException:
            broker.close_session(stream_id)
            raise
        run = asyncio.get_running_loop().create_task(_run_dispatch())
        self._dispatch_runs[stream_id] = run

        def _on_post_stream_done(task: asyncio.Task[None]) -> None:
            self._dispatch_runs.pop(stream_id, None)
            self._consume_upgraded_task(task)

        run.add_done_callback(_on_post_stream_done)

        sse_headers: dict[str, str] = {
            "Content-Type": "text/event-stream",
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "MCP-Protocol-Version": negotiated.version,
        }
        if current_etag is not None:
            sse_headers["ETag"] = current_etag
        if not negotiated.stateless and session is not None:
            sse_headers["Mcp-Session-Id"] = session.session_id
        return MCPHttpResponse(status=200, headers=sse_headers, body=b"", stream=stream)

    @staticmethod
    def _consume_upgraded_task(task: asyncio.Task[Any]) -> None:
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.error("MCP upgraded SSE dispatch task failed", exc_info=exc)

    def _cancel_dispatch(self, stream_id: str) -> None:
        """Cancel a POST stream's dispatch task once its client is gone."""
        run = self._dispatch_runs.pop(stream_id, None)
        if run is not None and not run.done():
            run.cancel()

    async def _handle_client_response_post(
        self,
        decoded_body: Mapping[str, Any],
        lower_headers: Mapping[str, str],
        context: AgentContext,
    ) -> MCPHttpResponse:
        """Route a stateful HTTP POST carrying a client JSON-RPC response and return 202 Accepted."""
        header_version = lower_headers.get("mcp-protocol-version")
        if header_version is not None and header_version not in SUPPORTED_PROTOCOL_VERSIONS:
            return self._unsupported_version_response(header_version)
        if header_version == MCP_PROTOCOL_VERSION:
            return self._jsonrpc_http_error(
                status=400,
                code=INVALID_REQUEST,
                message="Client JSON-RPC responses are not supported in stateless mode",
            )
        session_id = lower_headers.get("mcp-session-id")
        if not session_id:
            return self._jsonrpc_http_error(
                status=400,
                code=INVALID_PARAMS,
                message="Missing Mcp-Session-Id header",
            )
        session = await self.session_store.get(session_id, self.caller_owner(context))
        if session is None:
            return self._jsonrpc_http_error(
                status=404,
                code=INVALID_PARAMS,
                message="Session not found or expired",
            )
        if header_version is not None and header_version != session.protocol_version:
            return self._header_error("Protocol version does not match the session", None)
        self.submit_client_response(session.session_id, decoded_body, context=context)
        return MCPHttpResponse(
            status=202,
            headers={
                "MCP-Protocol-Version": session.protocol_version,
                "Mcp-Session-Id": session.session_id,
            },
            body=b"",
        )

    async def _dispatch_stateful_post_with_lazy_sse(
        self,
        *,
        decoded_body: Any,
        context: AgentContext,
        negotiated: NegotiatedProtocol,
        session: "MCPSession",
        current_etag: str | None,
    ) -> MCPHttpResponse:
        """Dispatch a stateful POST, upgrading to an SSE stream only when a server-initiated request fires."""
        broker = self.stream_broker
        owner_id = self.caller_owner(context)
        loop = asyncio.get_running_loop()
        upgrade_future: asyncio.Future[MCPHttpResponse] = loop.create_future()
        stream_id_holder: list[str] = []
        run_task: asyncio.Task[Any] | None = None
        prior_sender = context.metadata.get("mcp_server_request_sender")

        req_id = decoded_body.get("id") if isinstance(decoded_body, Mapping) else None

        async def _lazy_sse_sender(payload: bytes) -> None:
            if not stream_id_holder:
                stream_id = f"req-{secrets.token_hex(12)}"
                broker.open_topic(stream_id, owner_id=owner_id)
                try:
                    stream = broker.attach(
                        stream_id,
                        owner_id=owner_id,
                        replay="retained",
                        heartbeat_seconds=self.config.sse_heartbeat_seconds,
                        max_streams_per_owner=self.config.max_streams_per_owner,
                        rejection=self._stream_capacity_rejection(req_id),
                        evict_on_detach=True,
                        on_detach=self._cancel_dispatch,
                    )
                except StreamLimitExceededError as exc:
                    broker.close_session(stream_id)
                    if not upgrade_future.done():
                        upgrade_future.set_result(
                            self._jsonrpc_http_error(
                                status=503,
                                code=SESSION_CAPACITY_EXHAUSTED,
                                message=str(exc),
                                req_id=req_id,
                            )
                        )
                    raise
                except BaseException:
                    broker.close_session(stream_id)
                    raise
                stream_id_holder.append(stream_id)
                active_task = run_task if run_task is not None else asyncio.current_task()
                if active_task is not None:
                    self._dispatch_runs[stream_id] = active_task
                sse_headers: dict[str, str] = {
                    "Content-Type": "text/event-stream",
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                    "MCP-Protocol-Version": negotiated.version,
                    "Mcp-Session-Id": session.session_id,
                }
                if current_etag is not None:
                    sse_headers["ETag"] = current_etag
                if not upgrade_future.done():
                    upgrade_future.set_result(MCPHttpResponse(status=200, headers=sse_headers, body=b"", stream=stream))
            frame = SseFrame(id=self._next_event_id(), event="message", data=payload)
            broker.publish(stream_id_holder[0], frame)

        context.metadata["mcp_server_request_sender"] = _lazy_sse_sender

        async def _run_dispatch() -> bytes | None:
            token = bind_agent_context(context)
            try:
                resp_bytes = await self._dispatch_decoded(decoded_body, context, stateless=False)
            except asyncio.CancelledError:
                if stream_id_holder:
                    broker.close_session(stream_id_holder[0])
                raise
            except Exception:
                logger.exception("MCP stateful POST dispatch failed")
                resp_bytes = encode_json_bytes(
                    {"jsonrpc": "2.0", "id": req_id, "error": {"code": INTERNAL_ERROR, "message": "Internal error"}}
                )
            finally:
                if prior_sender is None:
                    context.metadata.pop("mcp_server_request_sender", None)
                else:
                    context.metadata["mcp_server_request_sender"] = prior_sender
                reset_agent_context(token)
                if stream_id_holder:
                    self._dispatch_runs.pop(stream_id_holder[0], None)

            if stream_id_holder:
                final_frame = SseFrame(
                    id=self._next_event_id(),
                    event="message",
                    data=resp_bytes if resp_bytes is not None else b"",
                )
                broker.publish(stream_id_holder[0], final_frame, terminal=True)
            return resp_bytes

        run_task = loop.create_task(_run_dispatch())
        wait_targets: set[asyncio.Future[Any]] = {run_task, upgrade_future}
        try:
            done, _pending = await asyncio.wait(
                wait_targets,
                return_when=asyncio.FIRST_COMPLETED,
            )
        except BaseException:
            if not run_task.done():
                run_task.cancel()
            with contextlib.suppress(BaseException):
                await run_task
            if stream_id_holder:
                broker.close_session(stream_id_holder[0])
            raise
        if upgrade_future in done and not upgrade_future.cancelled():
            upgrade_response = upgrade_future.result()
            if upgrade_response.stream is None:
                if not run_task.done():
                    run_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await run_task
            else:
                run_task.add_done_callback(self._consume_upgraded_task)
            return upgrade_response

        resp_bytes = await run_task
        final_version = str(context.metadata.get("mcp_negotiated_protocol_version", negotiated.version))
        resp_headers: dict[str, str] = {
            "Content-Type": "application/json",
            "MCP-Protocol-Version": final_version,
        }
        if current_etag is not None and not self._has_protected_skills and resp_bytes is not None:
            resp_headers["ETag"] = current_etag
        created_sid = context.metadata.get("mcp_created_session_id")
        if isinstance(created_sid, str) and created_sid:
            resp_headers["Mcp-Session-Id"] = created_sid
        else:
            resp_headers["Mcp-Session-Id"] = session.session_id
        if resp_bytes is None:
            return MCPHttpResponse(status=202, headers=resp_headers, body=b"")
        status = int(context.metadata.get("mcp_http_status", 200))
        return MCPHttpResponse(status=status, headers=resp_headers, body=resp_bytes)

    def _has_stateful_request_channel(self, context: AgentContext | None) -> bool:
        if context is None:
            return False
        if callable(context.metadata.get("mcp_server_request_sender")):
            return True
        session_id = context.metadata.get("mcp_session_id") or context.session_id
        if not isinstance(session_id, str) or not session_id:
            return False
        return self.stream_broker.has_subscribers(session_id)

    async def _send_server_request(
        self,
        context: AgentContext,
        *,
        method: str,
        params: Mapping[str, Any] | None = None,
        timeout_s: float | None = None,
    ) -> Any:
        """Send a server-initiated JSON-RPC request and await the client's correlated response."""
        session_id = context.metadata.get("mcp_session_id") or context.session_id
        if not isinstance(session_id, str) or not session_id:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Server-initiated MCP requests require an active session")
            )
        server_req_id = f"srv-{next(self._server_request_counter)}-{secrets.token_hex(4)}"
        try:
            running_loop: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None
        pending = PendingServerRequest(owner_id=self.caller_owner(context), loop=running_loop)
        key: tuple[str, str | int] = (session_id, server_req_id)
        with self._pending_server_requests_lock:
            self._pending_server_requests[key] = pending

        rpc_request: dict[str, Any] = {"jsonrpc": "2.0", "id": server_req_id, "method": method}
        if params is not None:
            rpc_request["params"] = dict(params)
        encoded = encode_json_bytes(rpc_request)

        raw_timeout = context.metadata.get("mcp_server_request_timeout_s")
        effective_timeout = (
            float(raw_timeout)
            if isinstance(raw_timeout, (int, float)) and raw_timeout > 0
            else (
                float(timeout_s)
                if isinstance(timeout_s, (int, float)) and timeout_s > 0
                else _DEFAULT_SERVER_REQUEST_TIMEOUT_S
            )
        )
        try:
            sender = context.metadata.get("mcp_server_request_sender")
            if callable(sender):
                await maybe_await(sender(encoded))
            else:
                self.stream_broker.publish(session_id, self._make_sse_frame(rpc_request))
            async with fail_after(effective_timeout):
                await pending.event.wait()
        except TimeoutError as exc:
            raise JSONRPCException(
                JSONRPCError(
                    code=INTERNAL_ERROR,
                    message=f"Timed out waiting for client response to {method}",
                )
            ) from exc
        finally:
            with self._pending_server_requests_lock:
                self._pending_server_requests.pop(key, None)

        if pending.error is not None:
            code = pending.error.get("code")
            err_code = code if isinstance(code, int) and not isinstance(code, bool) else INTERNAL_ERROR
            err_msg = str(pending.error.get("message") or f"Client rejected {method}")
            raise JSONRPCException(JSONRPCError(code=err_code, message=err_msg, data=pending.error.get("data")))
        return pending.result


class PendingServerRequest:
    """In-flight server-initiated JSON-RPC request awaiting a correlated client response."""

    __slots__ = ("error", "event", "loop", "owner_id", "result")

    def __init__(self, *, owner_id: str | None, loop: asyncio.AbstractEventLoop | None) -> None:
        self.owner_id = owner_id
        self.loop = loop
        self.event = asyncio.Event()
        self.result: Any = None
        self.error: dict[str, Any] | None = None

    def resolve(self, *, result: Any = None, error: dict[str, Any] | None = None) -> None:
        """Store the response or error and wake the awaiting coroutine on its owning loop."""
        self.result = result
        self.error = error
        if self.loop is not None and not self.loop.is_closed():
            try:
                running = asyncio.get_running_loop()
            except RuntimeError:
                running = None
            if running is self.loop:
                self.event.set()
            else:
                with contextlib.suppress(RuntimeError):
                    self.loop.call_soon_threadsafe(self.event.set)
        else:
            self.event.set()


_DEFAULT_SERVER_REQUEST_TIMEOUT_S: Final = 60.0
_RELATED_TASK_META = "io.modelcontextprotocol/related-task"


class TaskHandlers(CoreBase):
    """MCP Tasks RPC handlers and background/queued tool task runners for ``MCPCore``."""

    @staticmethod
    def _task_to_dict(task: TaskRecord) -> dict[str, Any]:
        """Convert a TaskRecord into an MCP 2025-11-25 Task JSON dictionary."""
        data: dict[str, Any] = {
            "taskId": task.task_id,
            "status": task.status,
            "createdAt": task.created_at_iso,
            "lastUpdatedAt": task.last_updated_at_iso,
            "ttl": task.ttl_ms,
            "pollInterval": task.poll_interval_ms,
        }
        if task.status_message is not None:
            data["statusMessage"] = task.status_message
        return data

    @staticmethod
    def _with_related_task_meta(payload: dict[str, Any], task_id: str) -> dict[str, Any]:
        existing = payload.get("_meta")
        meta = dict(existing) if isinstance(existing, Mapping) else {}
        meta[_RELATED_TASK_META] = {"taskId": task_id}
        return {**payload, "_meta": meta}

    @staticmethod
    def _first_error_message(output: dict[str, Any]) -> str:
        content = output.get("content")
        if isinstance(content, list):
            for block in content:
                if isinstance(block, Mapping) and block.get("type") == "text":
                    text = block.get("text")
                    if isinstance(text, str) and text:
                        return text
        return "Tool execution failed"

    async def _commit_task_tool_output(
        self,
        task_id: str,
        output: dict[str, Any],
        context: AgentContext,
    ) -> None:
        if output.get("isError") is True and not context.metadata.get("mcp_stateless_mode"):
            message = self._first_error_message(output)
            await self.task_store.fail(task_id, {"code": INTERNAL_ERROR, "message": message}, result=output)
            return
        await self.task_store.complete(task_id, output)

    async def _run_task_tool(
        self,
        task_id: str,
        tool: "Tool",
        arguments: dict[str, Any],
        context: AgentContext,
    ) -> None:
        token = bind_agent_context(context)
        try:
            with contextlib.suppress(TaskLookupError):
                if context.cancellation_token.is_cancelled:
                    return
                current = await self.task_store.get(task_id, self.caller_owner(context))
                if current.is_terminal:
                    return
                try:
                    result = await self._invoke_tool_with_di(tool, arguments, context, context)
                    output = self._format_tool_output(result)
                    bindings = self._active_tool_bindings(context)
                    if bindings:
                        output = await self._project_tool_result(bindings, tool.name, output, context)
                except JSONRPCException as exc:
                    await self.task_store.fail(task_id, exc.error.to_dict())
                except ToolArgumentError:
                    await self.task_store.fail(task_id, {"code": INVALID_PARAMS, "message": "Invalid tool arguments"})
                except (asyncio.CancelledError, TaskLookupError):
                    raise
                except Exception as exc:
                    logger.warning("MCP task tool execution failed: %s", type(exc).__name__, exc_info=True)
                    output = self._format_tool_output("Tool execution failed", is_error=True)
                    await self._commit_task_tool_output(task_id, output, context)
                else:
                    await self._commit_task_tool_output(task_id, output, context)
        finally:
            reset_agent_context(token)

    @staticmethod
    def _require_task_id(params: dict[str, Any] | None) -> str:
        task_id = (params.get("taskId") or params.get("task_id")) if params is not None else None
        if not task_id:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing 'taskId'"))
        return str(task_id)

    async def _handle_tasks_get(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Retrieve task execution record by task ID."""
        task_id = self._require_task_id(params)
        try:
            task = await self.task_store.get(task_id, self.caller_owner(context))
            return self._with_meta("tasks/get", self._task_to_dict(task), context=context)
        except TaskLookupError as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc

    async def _handle_tasks_result(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Wait for a task to reach a terminal state and return its result payload or error."""
        task_id = self._require_task_id(params)
        try:
            task = await self.task_store.wait_for_result(
                task_id,
                self.caller_owner(context),
                timeout_s=None,
                stop_on_input_required=False,
            )
        except TaskLookupError as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc
        if task.status == "completed":
            payload = self._with_related_task_meta(dict(task.result or {"content": []}), task_id)
            return self._with_meta("tasks/result", payload, context=context)
        if task.status == "failed":
            if task.result is not None:
                payload = self._with_related_task_meta(dict(task.result), task_id)
                return self._with_meta("tasks/result", payload, context=context)
            raw_error = task.error or {}
            raw_code = raw_error.get("code")
            code = raw_code if type(raw_code) is int else INTERNAL_ERROR
            raw_message = raw_error.get("message")
            message = raw_message if isinstance(raw_message, str) and raw_message else "Task execution failed"
            raise JSONRPCException(JSONRPCError(code=code, message=message, data=raw_error.get("data")))
        if task.status == "cancelled":
            raise JSONRPCException(JSONRPCError(code=INTERNAL_ERROR, message=task.status_message or "Task cancelled"))
        raise JSONRPCException(
            JSONRPCError(code=INTERNAL_ERROR, message=f"Task '{task_id}' ended in unexpected status '{task.status}'")
        )

    async def _handle_tasks_update(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Submit required inputs to resume a waiting task."""
        task_id = self._require_task_id(params)
        inputs = (params.get("inputs") if params is not None else None) or {}
        try:
            task = await self.task_store.submit_input(task_id, self.caller_owner(context), inputs)
            return self._with_meta("tasks/update", {"task": self._task_to_dict(task)})
        except (TaskLookupError, TaskStateError) as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc

    async def _handle_tasks_cancel(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Cancel an in-flight task."""
        task_id = self._require_task_id(params)
        reason = params.get("reason") if params is not None else None
        try:
            task, changed = await self.task_store.cancel_if_active(task_id, self.caller_owner(context), reason)
        except TaskLookupError as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc
        if not changed:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message=f"Cannot cancel task in terminal status '{task.status}'")
            )
        self.cancel_task_execution(task_id, reason)
        return self._with_meta("tasks/cancel", self._task_to_dict(task), context=context)

    async def _execute_queued_tool_task(
        self,
        task_id: str,
        tool_name: str,
        arguments: dict[str, Any],
        owner_id: str | None = None,
    ) -> None:
        try:
            current = await self.task_store.get(task_id, owner_id)
        except TaskLookupError:
            self._task_contexts.pop(task_id, None)
            return
        if current.is_terminal:
            self._task_contexts.pop(task_id, None)
            return
        target_tool = self.registry.get_tool(tool_name)
        if target_tool is None:
            self._task_contexts.pop(task_id, None)
            await self.task_store.fail(task_id, {"code": INVALID_PARAMS, "message": f"Tool not found: {tool_name}"})
            return
        task_context = self._task_contexts.get(task_id) or AgentContext()
        if task_context.metadata.get("mcp_stateless_mode"):
            task_context.metadata["mcp.task_id"] = task_id
        try:
            if not task_context.cancellation_token.is_cancelled:
                await self._run_task_tool(task_id, target_tool, arguments, task_context)
        finally:
            self._task_contexts.pop(task_id, None)

    async def _handle_tasks_list(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """List tasks owned by caller."""
        cursor = params.get("cursor") if params is not None else None
        limit = int(params.get("limit", 50)) if params is not None else 50
        tasks, next_cursor = await self.task_store.list_for_owner(
            self.caller_owner(context), cursor=cursor, limit=limit
        )
        res: dict[str, Any] = {"tasks": [self._task_to_dict(t) for t in tasks]}
        if next_cursor is not None:
            res["nextCursor"] = next_cursor
        return self._with_meta("tasks/list", res)
