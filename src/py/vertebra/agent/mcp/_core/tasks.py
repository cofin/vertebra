"""MCP Tasks RPC handlers and queued tool task execution mixin for ``MCPCore``."""

import asyncio
import contextlib
import logging
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from vertebra.agent.core.context import AgentContext, bind_agent_context, reset_agent_context
from vertebra.agent.core.jsonrpc import INTERNAL_ERROR, INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.agent.core.schema import ToolArgumentError
from vertebra.agent.mcp._core.base import CoreBase
from vertebra.agent.mcp.tasks import TaskLookupError, TaskRecord, TaskStateError

if TYPE_CHECKING:
    from vertebra.agent.core.schema import Tool

__all__ = ("TaskHandlers",)

logger = logging.getLogger("vertebra.agent.mcp.service")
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
