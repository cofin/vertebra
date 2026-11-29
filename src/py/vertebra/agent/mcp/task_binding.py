"""Opt-in binding for the published 2026-07-28 MCP Tasks schema."""

import inspect
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

import msgspec

from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.jsonrpc import INTERNAL_ERROR, INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.agent.mcp.extensions import ExtensionBinding
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.mrtr import MCPInputRequest, _check_request, _check_response
from vertebra.agent.mcp.tasks import MCPTaskStore, TaskLookupError, TaskRecord

__all__ = ["MCP_TASKS_EXTENSION", "TasksBinding"]

MCP_TASKS_EXTENSION = "io.modelcontextprotocol/tasks"

_SOURCE = (
    "https://github.com/modelcontextprotocol/ext-tasks/blob/"
    "cc9aaac1047a9440b07486e38f37060bbebeef4c/schema/2026-07-28/schema.json"
)


def _task_id(params: Mapping[str, Any]) -> str:
    task_id = params.get("taskId")
    if not isinstance(task_id, str) or not task_id:
        raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing or invalid taskId"))
    return task_id


def _task_fields(task: TaskRecord) -> dict[str, Any]:
    result: dict[str, Any] = {
        "taskId": task.task_id,
        "status": task.status,
        "createdAt": task.created_at_iso,
        "lastUpdatedAt": task.last_updated_at_iso,
        "ttlMs": task.ttl_ms,
        "pollIntervalMs": task.poll_interval_ms,
    }
    if task.status_message is not None:
        result["statusMessage"] = task.status_message
    return result


def _missing_task() -> JSONRPCException:
    return JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Task not found"))


class TasksBinding:
    """Project caller-owned task operations onto the dated beta wire contract."""

    def __init__(
        self,
        store: MCPTaskStore,
        *,
        cancel_execution: Callable[[str, str | None], None | Awaitable[None]] | None = None,
    ) -> None:
        if not store.config.enabled:
            raise ValueError("MCP Tasks requires an enabled task store")
        if not store.atomic_transitions:
            raise ValueError("MCP Tasks requires a store with atomic transitions")
        self.store = store
        self._cancel_execution = cancel_execution

    def binding(self) -> ExtensionBinding:
        """Declare the released operation shapes and task-ID routing header."""
        methods = {"tasks/get": self.get, "tasks/update": self.update, "tasks/cancel": self.cancel}
        return ExtensionBinding(
            identifier=MCP_TASKS_EXTENSION,
            revision=MCP_PROTOCOL_VERSION,
            source=_SOURCE,
            methods=methods,
            routing_targets=dict.fromkeys(methods, "taskId"),
            format_task=self.format_created,
        )

    @staticmethod
    def format_created(task: TaskRecord) -> dict[str, Any]:
        """Return a task handle after the store has committed its creation."""
        return {"resultType": "task", **_task_fields(task)}

    async def get(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Return the wire projection of the current task state and its matching payload."""
        try:
            task = await self.store.get(_task_id(params), context.identity.owner_key())
        except TaskLookupError:
            raise _missing_task() from None
        result = {"resultType": "complete", **_task_fields(task)}
        if task.status == "input_required":
            result["inputRequests"] = task.input_requests or {}
        elif task.status == "completed":
            final = dict(task.result or {})
            final.setdefault("resultType", "complete")
            result["result"] = final
        elif task.status == "failed":
            error = dict(task.error or {})
            if type(error.get("code")) is not int:
                error["code"] = INTERNAL_ERROR
            if not isinstance(error.get("message"), str):
                error["message"] = "Task execution failed"
            result["error"] = error
        return result

    async def update(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Accept currently outstanding input responses and acknowledge without a task snapshot."""
        responses = params.get("inputResponses")
        if not isinstance(responses, Mapping) or any(not isinstance(value, dict) for value in responses.values()):
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="inputResponses must contain objects"))
        raw_capabilities = context.metadata.get("mcp_client_capabilities")
        capabilities = raw_capabilities if isinstance(raw_capabilities, Mapping) else {}

        def validate(raw_request: dict[str, Any], value: Any) -> dict[str, Any]:
            try:
                request = msgspec.convert(raw_request, MCPInputRequest)
            except msgspec.ValidationError:
                raise JSONRPCException(
                    JSONRPCError(code=INTERNAL_ERROR, message="Invalid stored task input request")
                ) from None
            _check_request(request, capabilities)
            return _check_response(request, value)

        try:
            await self.store.submit_input_responses(_task_id(params), context.identity.owner_key(), responses, validate)
        except TaskLookupError:
            raise _missing_task() from None
        return {"resultType": "complete"}

    async def cancel(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Acknowledge cancellation after making the intent visible to the scheduler."""
        task_id = _task_id(params)
        try:
            _, changed = await self.store.cancel_if_active(task_id, context.identity.owner_key())
        except TaskLookupError:
            raise _missing_task() from None
        if changed and self._cancel_execution is not None:
            cancelled = self._cancel_execution(task_id, None)
            if inspect.isawaitable(cancelled):
                await cancelled
        return {"resultType": "complete"}
