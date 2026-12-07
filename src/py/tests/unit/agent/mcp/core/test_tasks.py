"""Unit tests for MCPCore task promotion, cancellation, ownership, and MCPTaskStore bounds."""

import asyncio
from typing import Any

import anyio
import pytest

from tests.unit.agent.mcp._doubles import (
    _rpc_payload,
)
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
)
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp import (
    MCPCore,
    MCPTaskStore,
    TaskLookupError,
)
from vertebra.utils.serializers import decode_json, encode_json_bytes


@pytest.mark.anyio
async def test_mcp_tasks_store_and_async_promotion() -> None:
    """Verify MCPTaskStore lifecycle, owner isolation, input resumption, and tools/call async promotion."""
    store = MCPTaskStore()
    task = await store.create(tool_name="long_operation", owner_id="tenant-1:user-a")
    assert task.status == "working"

    fetched = await store.get(task.task_id, owner_id="tenant-1:user-a")
    assert fetched.task_id == task.task_id

    with pytest.raises(TaskLookupError):
        await store.get(task.task_id, owner_id="tenant-2:user-b")

    await store.require_input(task.task_id, {"auth_code": {"type": "string"}})
    waiting_input = await store.get(task.task_id, owner_id="tenant-1:user-a")
    assert waiting_input.status == "input_required"

    resumed = await store.submit_input(task.task_id, owner_id="tenant-1:user-a", inputs={"auth_code": "999888"})
    assert resumed.status == "working"

    completed = await store.complete(task.task_id, {"status": "ok", "processed": 100})
    assert completed.status == "completed"
    assert completed.is_terminal is True
    assert completed.result == {"status": "ok", "processed": 100}

    service = MCPCore(task_store=store)

    @tool(name="async_report", description="Generate complex report")
    def report(name: str) -> str:
        return f"Report {name}"

    service.registry.register_tool(report)

    identity = CallerIdentity(user_id="user-a", tenant_id="tenant-1")
    ctx = AgentContext(identity=identity)

    promoted_res = (
        await _rpc_payload(
            service,
            "tools/call",
            {
                "name": "async_report",
                "arguments": {"name": "Q3"},
                "_meta": {"io.modelcontextprotocol/task": True},
            },
            context=ctx,
        )
    )["result"]
    assert "task" in promoted_res
    async_task_id = promoted_res["task"]["taskId"]
    assert async_task_id.startswith("task_")


@pytest.mark.anyio
async def test_mcp_task_cancel_stops_execution() -> None:
    """Promoted tasks own cancellation state and cannot complete after cancellation."""
    core = MCPCore()
    started = anyio.Event()
    stopped = anyio.Event()
    contexts: list[AgentContext] = []
    task_handles: list[asyncio.Task[Any]] = []

    @tool(name="waiting")
    async def waiting() -> str:
        context = AgentContext.current()
        assert context is not None
        contexts.append(context)
        current = asyncio.current_task()
        assert current is not None
        task_handles.append(current)
        started.set()
        try:
            await anyio.Event().wait()
        finally:
            stopped.set()
        return "unexpected"

    core.registry.register_tool(waiting)
    owner = AgentContext(identity=CallerIdentity(user_id="ana"), metadata={"request": 1})
    promoted = await core.handle_payload(
        encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "waiting", "_meta": {"io.modelcontextprotocol/task": True}},
            }
        ),
        context=owner,
    )
    assert promoted is not None
    task_id = decode_json(promoted)["result"]["task"]["taskId"]
    with anyio.fail_after(2):
        await started.wait()
    assert contexts[0] is not owner
    assert contexts[0].identity is owner.identity
    assert contexts[0].metadata == owner.metadata
    assert contexts[0].metadata is not owner.metadata
    assert contexts[0].cancellation_token is not owner.cancellation_token
    denied = await core.handle_payload(
        encode_json_bytes({"jsonrpc": "2.0", "id": 2, "method": "tasks/cancel", "params": {"taskId": task_id}}),
        context=AgentContext(identity=CallerIdentity(user_id="other")),
    )
    assert denied is not None and "error" in decode_json(denied)
    cancelled_before = contexts[0].cancellation_token.is_cancelled
    assert not cancelled_before
    anonymous_list = await core.handle_payload(encode_json_bytes({"jsonrpc": "2.0", "id": 5, "method": "tasks/list"}))
    assert anonymous_list is not None
    assert decode_json(anonymous_list)["result"]["tasks"] == []
    cancelled = await core.handle_payload(
        encode_json_bytes({"jsonrpc": "2.0", "id": 3, "method": "tasks/cancel", "params": {"taskId": task_id}}),
        context=owner,
    )
    assert cancelled is not None and decode_json(cancelled)["result"]["task"]["status"] == "cancelled"
    with anyio.fail_after(2):
        await stopped.wait()
        with pytest.raises(asyncio.CancelledError):
            await task_handles[0]
    assert contexts[0].cancellation_token.is_cancelled
    assert not owner.cancellation_token.is_cancelled
    record = await core.task_store.get(task_id, owner_id="default:ana")
    assert record.status == "cancelled"
    assert await core.task_store.complete(task_id, {"content": []}) is record
    assert await core.task_store.fail(task_id, {"message": "late"}) is record


@pytest.mark.anyio
@pytest.mark.parametrize("method", ["tasks/get", "tasks/update", "tasks/cancel"])
async def test_mcp_task_anonymous_requests_rejected(method: str) -> None:
    """Anonymous callers cannot inspect, update, or cancel a bound promoted task."""
    core = MCPCore()
    started = anyio.Event()
    gate = anyio.Event()

    @tool(name="waiting")
    async def waiting() -> str:
        started.set()
        await gate.wait()
        return "done"

    core.registry.register_tool(waiting)
    owner = AgentContext(identity=CallerIdentity(user_id="ana"))
    promoted = await core.handle_payload(
        encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "waiting", "_meta": {"io.modelcontextprotocol/task": True}},
            }
        ),
        context=owner,
    )
    assert promoted is not None
    task_id = decode_json(promoted)["result"]["task"]["taskId"]
    with anyio.fail_after(2):
        await started.wait()
    try:
        anonymous = await core.handle_payload(
            encode_json_bytes({"jsonrpc": "2.0", "id": 4, "method": method, "params": {"taskId": task_id}})
        )
        assert anonymous is not None
        assert decode_json(anonymous)["error"]["code"] == -32602
    finally:
        gate.set()


@pytest.mark.anyio
async def test_mcp_promoted_task_inherits_bound_identity() -> None:
    """A completed promoted tool observes its caller identity through the bound context."""
    core = MCPCore()

    @tool(name="whoami")
    def whoami() -> str:
        context = AgentContext.current()
        assert context is not None
        return str(context.identity.user_id)

    core.registry.register_tool(whoami)
    response = await core.handle_payload(
        encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "whoami", "_meta": {"io.modelcontextprotocol/task": True}},
            }
        ),
        context=AgentContext(identity=CallerIdentity(user_id="ana")),
    )
    assert response is not None
    task_id = decode_json(response)["result"]["task"]["taskId"]
    result = await core.task_store.wait_for_result(task_id, owner_id="default:ana", timeout_s=2)
    assert result.owner_id == "default:ana"
    assert result.result is not None
    assert result.result["content"][0]["text"] == "ana"


@pytest.mark.anyio
async def test_mcp_task_store_enforces_max_tasks_evicting_terminal_first() -> None:
    """MCPTaskStore bounds entries to max_tasks, preferring completed/terminal tasks for eviction."""
    store = MCPTaskStore(max_tasks=3)
    t1 = await store.create("job", "alice")
    t2 = await store.create("job", "alice")
    t3 = await store.create("job", "alice")
    await store.complete(t2.task_id, {"content": []})

    t4 = await store.create("job", "alice")
    remaining, _ = await store.list_for_owner("alice")
    remaining_ids = {rec.task_id for rec in remaining}
    assert remaining_ids == {t1.task_id, t3.task_id, t4.task_id}

    t5 = await store.create("job", "alice")
    remaining_after, _ = await store.list_for_owner("alice")
    assert {rec.task_id for rec in remaining_after} == {t3.task_id, t4.task_id, t5.task_id}
