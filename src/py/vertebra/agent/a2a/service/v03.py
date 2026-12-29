"""A2A 0.3 JSON-RPC operations and streaming handlers."""

import contextlib
import functools
from collections.abc import AsyncGenerator, AsyncIterator, Mapping
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra.agent.a2a.models import A2ASendOptions, Message, PushNotificationConfig, Task
from vertebra.agent.a2a.service import core as _service_core
from vertebra.agent.a2a.service.execution import await_message, begin_message
from vertebra.agent.a2a.service.streaming import frames_as_bytes, message_frames, replay_from, task_updates
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCError, JSONRPCException, JSONRPCRequest
from vertebra.agent.core.sse import SseFrame
from vertebra.agent.core.sse_hub import StreamBody
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.agent.a2a.service.core import A2AService

__all__ = (
    "execute_task_flow",
    "handle_decoded",
    "handle_extended_card",
    "handle_message_send",
    "handle_message_stream",
    "handle_payload",
    "handle_push_delete",
    "handle_push_get",
    "handle_push_list",
    "handle_push_set",
    "handle_tasks_cancel",
    "handle_tasks_get",
    "handle_tasks_list",
    "handle_tasks_resubscribe",
    "stream_message",
    "stream_message_hub",
    "stream_resubscribe",
)


async def handle_payload(service: "A2AService", body: bytes, context: AgentContext | None = None) -> bytes:
    """Process an incoming raw A2A 0.3 JSON-RPC body and return response bytes."""
    try:
        req_data = decode_json(body)
    except (ValueError, msgspec.DecodeError) as exc:
        err_resp = {
            "jsonrpc": "2.0",
            "id": None,
            "error": {"code": -32700, "message": f"Parse error: {exc}"},
        }
        return encode_json_bytes(err_resp)
    return await service.handle_decoded(req_data, context)


async def handle_decoded(service: "A2AService", payload: Any, context: AgentContext | None = None) -> bytes:
    """Dispatch an already decoded A2A 0.3 JSON-RPC object or batch and return response bytes."""
    req_data = payload
    if isinstance(req_data, list):
        results: list[dict[str, Any]] = []
        for item in req_data:
            if isinstance(item, dict):
                req = JSONRPCRequest(
                    method=item.get("method", ""),
                    id=item.get("id"),
                    params=item.get("params"),
                )
                resp = await service.router.dispatch(req, context)
                if resp is not None:
                    results.append(resp)
        return encode_json_bytes(results)

    if isinstance(req_data, dict):
        req = JSONRPCRequest(
            method=req_data.get("method", ""),
            id=req_data.get("id"),
            params=req_data.get("params"),
        )
        resp = await service.router.dispatch(req, context)
        if resp is None:
            return b""
        return encode_json_bytes(resp)

    return encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": None,
            "error": {"code": -32600, "message": "Invalid Request: Expected object or list"},
        }
    )


async def execute_task_flow(
    service: "A2AService",
    message: Message,
    context_id: str | None,
    task_id: str,
    owner_id: str,
) -> Task:
    """Run a task through the A2A 0.3 entry point for a preselected task ID."""
    message = msgspec.structs.replace(message, context_id=context_id, task_id=task_id)
    reservation, _ = await begin_message(service, message, owner_id, AgentContext.current(), A2ASendOptions(), v03=True)
    return await await_message(service, reservation)


async def stream_message_hub(
    service: "A2AService", params: dict[str, Any], context: AgentContext | None = None
) -> StreamBody:
    """Start an A2A 0.3 message stream whose events the ingress hub delivers.

    The hub stream opens as soon as the task id is reserved, before the initial
    status publish and before the executor starts, so an eager task factory cannot
    publish an event the stream misses. A settled reservation falls back to the
    Python stream.
    """
    message = _v03_message(service, params)
    owner_id = _service_core.get_owner_key(context)
    opened: list[str] = []
    try:
        reservation, initial_frame = await begin_message(
            service,
            message,
            owner_id,
            context,
            A2ASendOptions(),
            v03=True,
            on_task=lambda task_id: opened.append(service.open_wire_stream(task_id, owner_id, "0.3")),
        )
        if not opened:
            return frames_as_bytes(message_frames(service, reservation, owner_id, initial_frame))
        return service.attach_wire_stream(opened[0], owner_id, end_on_pause=True)
    except BaseException:
        for stream_id in opened:
            service.close_wire_stream(stream_id)
        raise


async def stream_message(
    service: "A2AService",
    params: dict[str, Any],
    context: AgentContext | None = None,
) -> AsyncIterator[SseFrame]:
    """Stream A2A 0.3 events using the same message reservation and task execution."""
    message = _v03_message(service, params)
    owner_id = _service_core.get_owner_key(context)
    reservation, initial_frame = await begin_message(service, message, owner_id, context, A2ASendOptions(), v03=True)
    async with contextlib.aclosing(message_frames(service, reservation, owner_id, initial_frame)) as frames:
        async for frame in frames:
            yield frame


async def stream_resubscribe(
    service: "A2AService",
    params: dict[str, Any],
    context: AgentContext | None = None,
) -> AsyncGenerator[SseFrame]:
    """Replay history then follow A2A 0.3 task updates with scoped cleanup."""
    task_id = service._require_task_id(params)
    owner_id = _service_core.get_owner_key(context)
    task = await service._store(service.task_store.get, task_id, owner_id)
    replay, cursor = await replay_from(service, task_id, params.get("lastEventId") or "")
    if service._ends_stream(service._status_update(task), stop_on_interrupt=True):
        for frame in replay:
            yield frame
        return
    async with task_updates(service, task_id, owner_id, cursor, stop_on_interrupt=True) as updates:
        for frame in replay:
            yield frame
        async for frame, _ in updates:
            yield frame


async def handle_message_send(
    service: "A2AService",
    params: dict[str, Any],
    context: AgentContext | None = None,
) -> dict[str, Any]:
    """Serialize a message send through the A2A 0.3 ``message/send`` JSON-RPC route."""
    with service.telemetry.span_rpc("a2a", "message/send", params=params):
        message = _v03_message(service, params)
        reservation, _ = await begin_message(
            service, message, _service_core.get_owner_key(context), context, A2ASendOptions(), v03=True
        )
        return _service_core.serialize_struct(service._task_view(await await_message(service, reservation), 0))


async def handle_message_stream(
    service: "A2AService",
    params: dict[str, Any],
    context: AgentContext | None = None,
) -> dict[str, Any]:
    """Create an A2A 0.3 working task for buffered ``message/stream`` JSON-RPC requests."""
    with service.telemetry.span_rpc("a2a", "message/stream", params=params):
        message = _v03_message(service, params)
        reservation, _ = await begin_message(
            service, message, _service_core.get_owner_key(context), context, A2ASendOptions(), v03=True, launch=False
        )
        return _service_core.serialize_struct(service._task_view(reservation.task, 0))


async def handle_tasks_get(
    service: "A2AService",
    params: dict[str, Any],
    context: AgentContext | None = None,
) -> dict[str, Any]:
    """Handle an A2A 0.3 ``tasks/get`` JSON-RPC request."""
    with service.telemetry.span_rpc("a2a", "tasks/get", params=params):
        return await service._get_task_view(service._require_task_id(params), context)


async def handle_tasks_list(
    service: "A2AService",
    params: dict[str, Any],
    context: AgentContext | None = None,
) -> dict[str, Any]:
    """Handle an A2A 0.3 ``tasks/list`` JSON-RPC request."""
    with service.telemetry.span_rpc("a2a", "tasks/list", params=params):
        limit = int(params.get("limit", 50))
        cursor = params.get("cursor")
        owner_id = _service_core.get_owner_key(context)
        tasks, next_cursor = await service._store(
            functools.partial(service.task_store.list, limit=limit, cursor=cursor), owner_id
        )
        return {
            "tasks": [_service_core.serialize_struct(service._task_view(task, 0)) for task in tasks],
            "nextCursor": next_cursor,
        }


async def handle_tasks_cancel(
    service: "A2AService",
    params: dict[str, Any],
    context: AgentContext | None = None,
) -> dict[str, Any]:
    """Handle an A2A 0.3 ``tasks/cancel`` JSON-RPC request."""
    with service.telemetry.span_rpc("a2a", "tasks/cancel", params=params):
        task_id = service._require_task_id(params)
        updated = await service._cancel_task(task_id, _service_core.get_owner_key(context))
        return _service_core.serialize_struct(service._task_view(updated, 0))


async def handle_tasks_resubscribe(
    service: "A2AService",
    params: dict[str, Any],
    context: AgentContext | None = None,
) -> dict[str, Any]:
    """Handle an A2A 0.3 ``tasks/resubscribe`` JSON-RPC request."""
    with service.telemetry.span_rpc("a2a", "tasks/resubscribe", params=params):
        return await service._get_task_view(service._require_task_id(params), context)


async def handle_push_set(
    service: "A2AService",
    params: dict[str, Any],
    context: AgentContext | None = None,
) -> dict[str, Any]:
    """Handle an A2A 0.3 ``tasks/pushNotificationConfig/set`` JSON-RPC request."""
    with service.telemetry.span_rpc("a2a", "tasks/pushNotificationConfig/set", params=params):
        service._require_push()
        task_id = service._require_task_id(params, allow_id=False)
        config_data = params.get("config")
        if not config_data:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing 'config' in params"))
        owner_id = _service_core.get_owner_key(context)
        await service._store(service.task_store.get, task_id, owner_id)

        try:
            config = msgspec.convert(config_data, PushNotificationConfig)
        except Exception as exc:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message=f"Invalid PushNotificationConfig: {exc}")
            ) from exc

        service.push_dispatcher.set_config(task_id, config, owner_id)
        return {"taskId": task_id, "status": "configured"}


async def handle_push_get(
    service: "A2AService",
    params: dict[str, Any],
    context: AgentContext | None = None,
) -> dict[str, Any]:
    """Handle an A2A 0.3 ``tasks/pushNotificationConfig/get`` JSON-RPC request."""
    with service.telemetry.span_rpc("a2a", "tasks/pushNotificationConfig/get", params=params):
        task_id = service._require_task_id(params, allow_id=False)
        owner_id = _service_core.get_owner_key(context)
        await service._store(service.task_store.get, task_id, owner_id)
        config = service.push_dispatcher.get_config(task_id, owner_id)
        return _service_core.serialize_struct(config)


async def handle_push_list(
    service: "A2AService",
    params: dict[str, Any],
    context: AgentContext | None = None,
) -> dict[str, Any]:
    """Handle an A2A 0.3 ``tasks/pushNotificationConfig/list`` JSON-RPC request."""
    with service.telemetry.span_rpc("a2a", "tasks/pushNotificationConfig/list", params=params):
        task_id = service._require_task_id(params, allow_id=False)
        owner_id = _service_core.get_owner_key(context)
        await service._store(service.task_store.get, task_id, owner_id)
        configs = service.push_dispatcher.list_configs(task_id, owner_id)
        return {"configs": [_service_core.serialize_struct(c) for c in configs]}


async def handle_push_delete(
    service: "A2AService",
    params: dict[str, Any],
    context: AgentContext | None = None,
) -> dict[str, Any]:
    """Handle an A2A 0.3 ``tasks/pushNotificationConfig/delete`` JSON-RPC request."""
    with service.telemetry.span_rpc("a2a", "tasks/pushNotificationConfig/delete", params=params):
        task_id = service._require_task_id(params, allow_id=False)
        owner_id = _service_core.get_owner_key(context)
        await service._store(service.task_store.get, task_id, owner_id)
        deleted = service.push_dispatcher.delete_config(task_id, owner_id)
        return {"deleted": deleted}


async def handle_extended_card(
    service: "A2AService",
    params: dict[str, Any] | None = None,
    context: AgentContext | None = None,
    *,
    method: str = "agent/authenticatedExtendedCard",
) -> dict[str, Any]:
    """Serialize the extended AgentCard for A2A 0.3 ``agent/authenticatedExtendedCard`` and ``agent/getAuthenticatedExtendedCard`` JSON-RPC routes."""
    with service.telemetry.span_rpc("a2a", method, params=params):
        headers = context.metadata.get("headers") if context is not None else None
        return service.get_extended_agent_card(
            context, headers=headers if isinstance(headers, Mapping) else None
        ).to_dict()


def _v03_message(service: "A2AService", params: dict[str, Any]) -> Message:
    if "message" not in params:
        raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing 'message' in params"))
    message = service._parse_message(params["message"])
    return msgspec.structs.replace(
        message,
        task_id=params.get("taskId") or message.task_id,
        context_id=params.get("contextId") or message.context_id,
    )
