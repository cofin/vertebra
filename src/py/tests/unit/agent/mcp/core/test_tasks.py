"""Unit tests for MCPCore task promotion, cancellation, ownership, and MCPTaskStore bounds."""

import asyncio
import contextlib
from typing import Any

import pytest

from tests._support.http import rpc_payload
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
)
from vertebra.agent.core.jsonrpc import INTERNAL_ERROR, INVALID_PARAMS, METHOD_NOT_FOUND
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp import (
    MCPCore,
    MCPTaskStore,
    TaskLookupError,
)
from vertebra.agent.mcp.models import TextContent, ToolCallOutput
from vertebra.agent.mcp.tasks import TaskRecord
from vertebra.utils.serializers import decode_json, encode_json_bytes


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
        await rpc_payload(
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


async def test_mcp_task_cancel_stops_execution() -> None:
    """Promoted tasks own cancellation state and cannot complete after cancellation."""
    core = MCPCore()
    started = asyncio.Event()
    stopped = asyncio.Event()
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
            await asyncio.Event().wait()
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
    async with asyncio.timeout(2):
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
    assert cancelled is not None and decode_json(cancelled)["result"]["status"] == "cancelled"
    async with asyncio.timeout(2):
        await stopped.wait()
        with pytest.raises(asyncio.CancelledError):
            await task_handles[0]
    assert contexts[0].cancellation_token.is_cancelled
    assert not owner.cancellation_token.is_cancelled
    record = await core.task_store.get(task_id, owner_id="default:ana")
    assert record.status == "cancelled"
    assert await core.task_store.complete(task_id, {"content": []}) is record
    assert await core.task_store.fail(task_id, {"message": "late"}) is record
    second_cancel = await core.handle_payload(
        encode_json_bytes({"jsonrpc": "2.0", "id": 6, "method": "tasks/cancel", "params": {"taskId": task_id}}),
        context=owner,
    )
    assert second_cancel is not None
    assert decode_json(second_cancel)["error"]["code"] == INVALID_PARAMS


@pytest.mark.parametrize("method", ["tasks/get", "tasks/update", "tasks/cancel", "tasks/result"])
async def test_mcp_task_anonymous_requests_rejected(method: str) -> None:
    """Anonymous callers cannot inspect, update, cancel, or await a bound promoted task."""
    core = MCPCore()
    started = asyncio.Event()
    gate = asyncio.Event()

    @tool(name="waiting")
    async def waiting() -> str:
        started.set()
        await gate.wait()
        return "done"

    core.registry.register_tool(waiting)
    owner = AgentContext(identity=CallerIdentity(user_id="ana"))
    try:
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
        async with asyncio.timeout(2):
            await started.wait()
        anonymous = await core.handle_payload(
            encode_json_bytes({"jsonrpc": "2.0", "id": 4, "method": method, "params": {"taskId": task_id}})
        )
        assert anonymous is not None
        assert decode_json(anonymous)["error"]["code"] == INVALID_PARAMS
    finally:
        gate.set()
        await core.aclose()


@pytest.mark.parametrize(
    "other_identity",
    [
        CallerIdentity(tenant_id="tenant-1", user_id="mallory"),
        CallerIdentity(tenant_id="tenant-2", user_id="ana"),
    ],
    ids=["other-user", "other-tenant"],
)
async def test_mcp_task_result_rejects_cross_owner_immediately(other_identity: CallerIdentity) -> None:
    """tasks/result immediately rejects another user or tenant with INVALID_PARAMS without waiting."""
    core = MCPCore()
    started = asyncio.Event()
    gate = asyncio.Event()

    @tool(name="blocked_job")
    async def blocked_job() -> str:
        started.set()
        await gate.wait()
        return "done"

    core.registry.register_tool(blocked_job)
    owner = AgentContext(identity=CallerIdentity(tenant_id="tenant-1", user_id="ana"))
    other = AgentContext(identity=other_identity)
    try:
        task = await core.start_tool_task(blocked_job, {}, owner)
        async with asyncio.timeout(2):
            await started.wait()
        async with asyncio.timeout(1):
            rejected = await rpc_payload(core, "tasks/result", {"taskId": task.task_id}, context=other)
        assert rejected["error"]["code"] == INVALID_PARAMS
        assert not gate.is_set()
    finally:
        gate.set()
        await core.aclose()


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


_EXPECTED_TASK_KEYS = {"taskId", "status", "createdAt", "lastUpdatedAt", "ttl", "pollInterval", "statusMessage"}
_FORBIDDEN_TASK_KEYS = {"isTerminal", "result", "error", "inputRequests"}


@pytest.mark.parametrize("status", ["input_required", "completed", "failed"])
async def test_mcp_task_wire_shape_matches_2025_11_25(status: str) -> None:
    """_task_to_dict and tasks/get emit exact 2025-11-25 flat Task fields without inline payloads."""
    core = MCPCore()
    owner = AgentContext(identity=CallerIdentity(user_id="ana"))
    owner_id = core.caller_owner(owner)
    task = await core.task_store.create("job", owner_id)
    if status == "input_required":
        await core.task_store.require_input(task.task_id, {"token": {"type": "string"}}, status_message="Need input")
    elif status == "completed":
        await core.task_store.complete(task.task_id, {"content": [{"type": "text", "text": "ok"}]})
    else:
        await core.task_store.fail(
            task.task_id,
            {"code": INTERNAL_ERROR, "message": "boom"},
            result={"content": [{"type": "text", "text": "boom"}], "isError": True},
        )
    record = await core.task_store.get(task.task_id, owner_id)
    projected = core._task_to_dict(record)
    assert set(projected) == _EXPECTED_TASK_KEYS
    assert _FORBIDDEN_TASK_KEYS.isdisjoint(projected)
    assert projected["status"] == status
    assert projected["ttl"] == record.ttl_ms
    assert projected["pollInterval"] == record.poll_interval_ms

    response = await rpc_payload(core, "tasks/get", {"taskId": task.task_id}, context=owner)
    result = response["result"]
    assert "task" not in result
    assert _FORBIDDEN_TASK_KEYS.isdisjoint(result)
    assert result["taskId"] == task.task_id
    assert result["status"] == status
    assert result["ttl"] == record.ttl_ms
    assert result["pollInterval"] == record.poll_interval_ms
    assert result["statusMessage"] == record.status_message


@pytest.mark.parametrize("terminal", ["completed", "failed", "cancelled"])
async def test_mcp_tasks_cancel_rejects_terminal_status(terminal: str) -> None:
    """tasks/cancel raises JSON-RPC -32602 when the task is already terminal."""
    core = MCPCore()
    owner = AgentContext(identity=CallerIdentity(user_id="ana"))
    owner_id = core.caller_owner(owner)
    task = await core.task_store.create("job", owner_id)
    if terminal == "completed":
        await core.task_store.complete(task.task_id, {"content": []})
    elif terminal == "failed":
        await core.task_store.fail(task.task_id, {"code": INTERNAL_ERROR, "message": "boom"})
    else:
        await core.task_store.cancel(task.task_id, owner_id, "prior cancel")

    response = await rpc_payload(core, "tasks/cancel", {"taskId": task.task_id}, context=owner)
    assert response["error"]["code"] == INVALID_PARAMS
    assert terminal in response["error"]["message"]


async def test_mcp_tasks_result_blocks_until_completion_and_attaches_related_task_meta() -> None:
    """tasks/result waits for terminal completion and stamps io.modelcontextprotocol/related-task."""
    core = MCPCore()
    owner = AgentContext(identity=CallerIdentity(user_id="ana"))
    owner_id = core.caller_owner(owner)
    try:
        task = await core.task_store.create("job", owner_id)
        waiter = asyncio.create_task(rpc_payload(core, "tasks/result", {"taskId": task.task_id}, context=owner))
        try:
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            assert not waiter.done()
            await core.task_store.complete(
                task.task_id,
                {"content": [{"type": "text", "text": "done"}], "_meta": {"custom": "value"}},
            )
            response = await asyncio.wait_for(waiter, timeout=2.0)
        finally:
            if not waiter.done():
                waiter.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await waiter

        result = response["result"]
        assert result["content"] == [{"type": "text", "text": "done"}]
        assert result["_meta"]["custom"] == "value"
        assert result["_meta"]["io.modelcontextprotocol/related-task"] == {"taskId": task.task_id}
        stored = await core.task_store.get(task.task_id, owner_id)
        assert stored.result is not None
        assert "io.modelcontextprotocol/related-task" not in stored.result.get("_meta", {})

        missing = await rpc_payload(core, "tasks/result", {"taskId": "task_missing"}, context=owner)
        assert missing["error"]["code"] == INVALID_PARAMS
    finally:
        await core.aclose()


@pytest.mark.parametrize(
    ("mode", "expected_code", "expected_message"),
    [
        ("protocol_error", INVALID_PARAMS, "bad args"),
        ("protocol_error_missing_code", INTERNAL_ERROR, "Task execution failed"),
        ("cancelled", INTERNAL_ERROR, "stopped by user"),
    ],
)
async def test_mcp_tasks_result_raises_for_protocol_failure_and_cancellation(
    mode: str,
    expected_code: int,
    expected_message: str,
) -> None:
    """tasks/result returns JSON-RPC errors on protocol errors without result and cancellations."""
    core = MCPCore()
    owner = AgentContext(identity=CallerIdentity(user_id="ana"))
    owner_id = core.caller_owner(owner)
    try:
        task = await core.task_store.create("job", owner_id)
        if mode == "protocol_error":
            await core.task_store.fail(task.task_id, {"code": INVALID_PARAMS, "message": "bad args", "data": {"k": 1}})
        elif mode == "protocol_error_missing_code":
            await core.task_store.fail(task.task_id, {})
        else:
            await core.task_store.cancel(task.task_id, owner_id, "stopped by user")

        response = await rpc_payload(core, "tasks/result", {"taskId": task.task_id}, context=owner)
        error = response["error"]
        assert error["code"] == expected_code
        assert error["message"] == expected_message
        if mode == "protocol_error":
            assert error["data"] == {"k": 1}
    finally:
        await core.aclose()


@pytest.mark.parametrize(
    ("stateless_mode", "raises", "expected_status", "expected_text"),
    [
        (False, False, "failed", "domain error"),
        (False, True, "failed", "Tool execution failed"),
        (True, False, "completed", "domain error"),
        (True, True, "completed", "Tool execution failed"),
    ],
)
async def test_mcp_run_task_tool_is_error_mapping(
    stateless_mode: bool,
    raises: bool,
    expected_status: str,
    expected_text: str,
) -> None:
    """2025-11-25 maps isError outputs and exceptions to failed; 2026-07-28 keeps completed."""
    core = MCPCore()
    owner = AgentContext(
        identity=CallerIdentity(user_id="ana"),
        metadata={"mcp_stateless_mode": stateless_mode},
    )
    owner_id = core.caller_owner(owner)

    @tool(name="flaky")
    async def flaky() -> ToolCallOutput:
        if raises:
            raise RuntimeError("boom")
        return ToolCallOutput(content=(TextContent(text="domain error"),), isError=True)

    try:
        task = await core.start_tool_task(flaky, {}, owner)
        await core.task_store.wait_for_result(task.task_id, owner_id=owner_id, timeout_s=2.0)
        record = await core.task_store.get(task.task_id, owner_id)
        assert record.status == expected_status
        assert record.result is not None
        assert record.result["isError"] is True
        assert record.result["content"][0]["text"] == expected_text
        if expected_status == "failed":
            assert record.error == {"code": INTERNAL_ERROR, "message": expected_text}
        else:
            assert record.error is None

        rpc_response = await rpc_payload(core, "tasks/result", {"taskId": task.task_id}, context=owner)
        if stateless_mode:
            assert rpc_response["error"]["code"] == METHOD_NOT_FOUND
        else:
            output = rpc_response["result"]
            assert output["isError"] is True
            assert output["content"][0]["text"] == expected_text
            assert output["_meta"]["io.modelcontextprotocol/related-task"] == {"taskId": task.task_id}
    finally:
        await core.aclose()


async def test_mcp_task_store_wait_for_result_skips_input_required_and_supports_no_timeout() -> None:
    """wait_for_result(..., stop_on_input_required=False, timeout_s=None) waits past input_required."""
    store = MCPTaskStore()
    task = await store.create("interactive", "alice")
    await store.require_input(task.task_id, {"code": {"type": "string"}})

    stopped = await store.wait_for_result(task.task_id, "alice", timeout_s=1.0, stop_on_input_required=True)
    assert stopped.status == "input_required"

    waiter = asyncio.create_task(
        store.wait_for_result(task.task_id, "alice", timeout_s=None, stop_on_input_required=False)
    )
    try:
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not waiter.done()
        await store.submit_input(task.task_id, "alice", {"code": "1234"})
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not waiter.done()
        await store.complete(task.task_id, {"content": [{"type": "text", "text": "finished"}]})
        final = await asyncio.wait_for(waiter, timeout=2.0)
    finally:
        if not waiter.done():
            waiter.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await waiter
    assert final.status == "completed"
    assert final.result == {"content": [{"type": "text", "text": "finished"}]}

    expiring = await store.create("ephemeral", "alice", ttl_ms=50)
    with pytest.raises(TaskLookupError):
        await asyncio.wait_for(
            store.wait_for_result(expiring.task_id, "alice", timeout_s=None, stop_on_input_required=False),
            timeout=2.0,
        )


@pytest.mark.parametrize("cancel_mode", ["store_cancelled", "token_cancelled"])
async def test_mcp_run_task_tool_skips_when_already_cancelled(
    monkeypatch: pytest.MonkeyPatch,
    cancel_mode: str,
) -> None:
    """start_tool_task skips invoking the tool when the stored task or execution token is cancelled."""
    core = MCPCore()
    owner = AgentContext(identity=CallerIdentity(user_id="ana"))
    owner_id = core.caller_owner(owner)
    called = False

    @tool(name="guarded")
    async def guarded() -> str:
        nonlocal called
        called = True
        return "ran"

    if cancel_mode == "store_cancelled":
        original_create = core.task_store.create

        async def _create_cancelled(*args: Any, **kwargs: Any) -> TaskRecord:
            created = await original_create(*args, **kwargs)
            return await core.task_store.cancel(created.task_id, owner_id, "pre-cancelled")

        monkeypatch.setattr(core.task_store, "create", _create_cancelled)
    else:
        forked = owner.fork()
        forked.cancellation_token.cancel("pre-cancelled")
        monkeypatch.setattr(owner, "fork", lambda: forked)

    try:
        task = await core.start_tool_task(guarded, {}, owner)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert called is False
        record = await core.task_store.get(task.task_id, owner_id)
        assert record.status == ("cancelled" if cancel_mode == "store_cancelled" else "working")
    finally:
        await core.aclose()


async def test_mcp_task_store_fail_stores_optional_result() -> None:
    """MCPTaskStore.fail stores cloned result when given and None otherwise."""
    store = MCPTaskStore()
    with_result = await store.create("tool_a", "alice")
    raw_result: dict[str, Any] = {"content": [{"type": "text", "text": "err"}], "isError": True}
    failed_with_result = await store.fail(
        with_result.task_id, {"code": INTERNAL_ERROR, "message": "err"}, result=raw_result
    )
    raw_result["content"][0]["text"] = "mutated"
    assert failed_with_result.status == "failed"
    assert failed_with_result.result == {"content": [{"type": "text", "text": "err"}], "isError": True}

    without_result = await store.create("tool_b", "alice")
    failed_without_result = await store.fail(without_result.task_id, {"code": INVALID_PARAMS, "message": "bad"})
    assert failed_without_result.status == "failed"
    assert failed_without_result.result is None
