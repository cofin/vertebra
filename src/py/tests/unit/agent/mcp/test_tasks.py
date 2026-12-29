"""Verify the pinned MCP Tasks extension through negotiated native requests."""

import asyncio
import contextlib
import threading
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

import pytest

from tests._support.http import CountingCacheStore, YieldingCacheStore, rpc_payload
from tests.async_helpers import sleep_forever
from tests.unit.agent._sse import python_stream
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.jsonrpc import INTERNAL_ERROR, INVALID_PARAMS, METHOD_NOT_FOUND, JSONRPCError, JSONRPCException
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, MCPConfig, MCPHttpRequest, TextContent, ToolCallOutput
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.tasks import (
    MCP_TASKS_EXTENSION,
    CacheMCPTaskStore,
    MCPTaskConfig,
    MCPTaskStore,
    TaskLookupError,
    TaskRecord,
    TasksBinding,
    TaskStateError,
)
from vertebra.cache import AsyncCacheStore
from vertebra.utils.concurrency import TaskGroup
from vertebra.utils.serializers import decode_json, encode_json_bytes

ALICE = AgentContext(CallerIdentity(tenant_id="test", user_id="alice"))
BOB = AgentContext(CallerIdentity(tenant_id="test", user_id="bob"))


async def request(
    core: MCPCore,
    method: str,
    params: Mapping[str, Any],
    *,
    context: AgentContext = ALICE,
    opted_in: bool = True,
) -> tuple[int, dict[str, Any]]:
    """Dispatch a stateless request using the Tasks routing specialization."""
    caps: dict[str, Any] = {"roots": {}, "elicitation": {"form": {}}}
    if opted_in:
        caps["extensions"] = {MCP_TASKS_EXTENSION: {}}
    headers = {
        "Accept": MCP_HTTP_ACCEPT,
        "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
        "Mcp-Method": method,
    }
    if "name" in params or "taskId" in params:
        headers["Mcp-Name"] = params.get("name", params.get("taskId"))
    response = await core.handle(
        MCPHttpRequest(
            context=context,
            headers=headers,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": "request-test",
                    "method": method,
                    "params": {**params, "_meta": stateless_request_meta(capabilities=caps)},
                }
            ),
        )
    )
    return response.status, decode_json(response.body)


async def test_required_background_tasks_are_not_executed_for_an_unnegotiated_peer() -> None:
    """A synchronous fallback cannot execute work whose policy requires a durable task."""
    core = MCPCore(MCPConfig(task_promoter=lambda *_: "required"))
    core.register_binding(TasksBinding(core.task_store, cancel_execution=core.cancel_task_execution).binding())
    executed = False

    @tool(name="required_job")
    def required_job() -> str:
        nonlocal executed
        executed = True
        return "finished"

    core.registry.register_tool(required_job)
    try:
        status, result = await request(core, "tools/call", {"name": "required_job"}, opted_in=False)
        assert status == 400 and result["error"]["code"] == -32021
        assert result["error"]["data"]["requiredCapabilities"] == {"extensions": {MCP_TASKS_EXTENSION: {}}}
        assert not executed
    finally:
        await core.aclose()


async def test_task_promotion_polling_and_cancel_wire_contract() -> None:
    """Install the optional binding, choose promotion on the server, and cancel owned work."""
    core = MCPCore(MCPConfig(task_promoter=lambda spec, args, _: bool(args.get("background"))))
    binding = TasksBinding(core.task_store, cancel_execution=core.cancel_task_execution)
    core.register_binding(binding.binding())
    started = asyncio.Event()
    stopped = asyncio.Event()

    @tool(name="work")
    async def work(background: bool, context: AgentContext) -> str:
        if background and context.metadata.get("mcp.task_id"):
            started.set()
            try:
                await sleep_forever()
            finally:
                stopped.set()
        return "synchronous"

    core.registry.register_tool(work)
    try:
        status, result = await request(core, "server/discover", {})
        assert status == 200
        capabilities = result["result"]["capabilities"]
        assert "tasks" not in capabilities
        assert capabilities["extensions"][MCP_TASKS_EXTENSION] == {}
        _, response = await request(
            core, "tools/call", {"name": "work", "arguments": {"background": True}}, opted_in=False
        )
        assert response["result"]["resultType"] == "complete"
        _, response = await request(core, "tools/call", {"name": "work", "arguments": {"background": True}})
        created = response["result"]
        assert created["resultType"] == "task" and created["status"] == "working"
        assert created.keys() == {
            "resultType",
            "taskId",
            "status",
            "createdAt",
            "lastUpdatedAt",
            "ttlMs",
            "pollIntervalMs",
            "_meta",
        }
        task_id = created["taskId"]
        async with asyncio.timeout(1):
            await started.wait()
        _, response = await request(core, "tasks/get", {"taskId": task_id})
        assert response["result"]["resultType"] == "complete" and response["result"]["taskId"] == task_id
        status, response = await request(core, "tasks/get", {"taskId": task_id}, opted_in=False)
        assert status == 400 and response["error"]["code"] == -32021
        _, response = await request(core, "tasks/get", {"taskId": task_id}, context=BOB)
        assert response["error"]["code"] == -32602

        for _ in range(2):
            _, response = await request(core, "tasks/cancel", {"taskId": task_id})
            assert response["result"].keys() == {"resultType", "_meta"}
        async with asyncio.timeout(1):
            await stopped.wait()
        _, response = await request(core, "tasks/get", {"taskId": task_id})
        assert response["result"]["status"] == "cancelled"
    finally:
        await core.aclose()


@pytest.mark.parametrize("operation", ["tasks/list", "tasks/result"])
async def test_unsupported_task_operations_return_method_not_found(operation: str) -> None:
    """Unsupported task operations return JSON-RPC method-not-found error -32601."""
    core = MCPCore(MCPConfig())
    binding = TasksBinding(core.task_store, cancel_execution=core.cancel_task_execution)
    core.register_binding(binding.binding())
    try:
        _, response = await request(core, operation, {})
        assert response["error"]["code"] == -32601
    finally:
        await core.aclose()


def _task_workers(shared: bool) -> tuple[MCPTaskStore, MCPTaskStore]:
    """Return two task-store handles: two cache workers over one cache, or one memory store twice."""
    if not shared:
        store = MCPTaskStore()
        return store, store
    cache = YieldingCacheStore("memory://", key_prefix="task-race-test:")
    return CacheMCPTaskStore(cache), CacheMCPTaskStore(cache)


@pytest.mark.parametrize("shared", [False, True], ids=["memory", "cache"])
async def test_concurrent_cancel_and_complete_observe_one_terminal_winner(shared: bool) -> None:
    """Racing terminal transitions on two handles agree on one stored terminal record."""
    first, second = _task_workers(shared)
    task = await first.create("race", ALICE.identity.owner_key())
    results: list[TaskRecord] = []

    async def cancel() -> None:
        results.append(await first.cancel(task.task_id, task.owner_id))

    async def complete() -> None:
        results.append(await second.complete(task.task_id, {"content": []}))

    async with TaskGroup() as tg:
        tg.start_soon(cancel)
        tg.start_soon(complete)
    stored = await first.get(task.task_id)
    assert stored == await second.get(task.task_id)
    assert [record.status for record in results] == [stored.status, stored.status]
    assert stored.revision == 1


async def test_midflight_input_accepts_partial_responses_and_keeps_request_ids_unique() -> None:
    """Resume one running tool after both named input requests are answered."""
    core = MCPCore(MCPConfig(task_promoter=lambda *_: True))
    core.register_binding(TasksBinding(core.task_store, cancel_execution=core.cancel_task_execution).binding())
    waiting = asyncio.Event()
    resumed = asyncio.Event()
    seen: dict[str, Any] = {}

    @tool(name="ask")
    async def ask(context: AgentContext) -> str:
        task_id = context.metadata["mcp.task_id"]
        await core.task_store.require_input(
            task_id,
            {"upstream": {"method": "roots/list"}, "downstream": {"method": "roots/list"}},
        )
        waiting.set()
        seen.update(await core.task_store.wait_for_input(task_id, context.identity.owner_key(), timeout_s=1))
        with pytest.raises(TaskStateError, match="cannot be reused"):
            await core.task_store.require_input(task_id, {"upstream": {"method": "roots/list"}})
        resumed.set()
        return "resumed"

    core.registry.register_tool(ask)
    try:
        _, response = await request(core, "tools/call", {"name": "ask"})
        task_id = response["result"]["taskId"]
        params = {"taskId": task_id}
        async with asyncio.timeout(1):
            await waiting.wait()
        _, response = await request(core, "tasks/get", params)
        assert set(response["result"]["inputRequests"]) == {"upstream", "downstream"}
        valid_input = {"roots": [{"uri": "file:///examples"}]}
        _, denied = await request(
            core,
            "tasks/update",
            {**params, "inputResponses": {"upstream": valid_input}},
            context=BOB,
        )
        _, unknown = await request(core, "tasks/get", {"taskId": "missing"})
        assert denied["error"] == unknown["error"] == {"code": -32602, "message": "Task not found"}
        _, invalid = await request(core, "tasks/update", {**params, "inputResponses": {"upstream": {"roots": [1]}}})
        assert invalid["error"]["code"] == -32602
        _, accepted = await request(
            core,
            "tasks/update",
            {**params, "inputResponses": {"upstream": valid_input, "stale": valid_input}},
        )
        assert accepted["result"].keys() == {"resultType", "_meta"}
        _, partial = await request(core, "tasks/get", params)
        assert partial["result"]["status"] == "input_required"
        assert set(partial["result"]["inputRequests"]) == {"downstream"}
        _, duplicate = await request(core, "tasks/update", {**params, "inputResponses": {"upstream": valid_input}})
        assert duplicate["result"]["resultType"] == "complete" and not resumed.is_set()

        await request(core, "tasks/update", {**params, "inputResponses": {"downstream": valid_input}})
        async with asyncio.timeout(1):
            await resumed.wait()
        assert seen == {"upstream": valid_input, "downstream": valid_input}
        stored = await core.task_store.wait_for_result(task_id, ALICE.identity.owner_key(), timeout_s=1)
        assert stored.status == "completed"
        _, response = await request(core, "tasks/get", params)
        assert response["result"]["result"]["content"][0]["text"] == "resumed"
    finally:
        await core.aclose()


@pytest.mark.parametrize(
    ("mode", "expected"), [("protocol", "failed"), ("application", "completed"), ("normal", "completed")]
)
async def test_task_queue_preserves_identity_key_and_protocol_error_distinction(mode: str, expected: str) -> None:
    """Use deterministic queued execution to observe durability, ownership, and final outcomes."""

    class Queue:
        def __init__(self) -> None:
            self.registered_tasks: dict[str, Any] = {}
            self.submissions: list[tuple[str, str, str, dict[str, Any]]] = []

        def register(self, operation: Any) -> None:
            self.registered_tasks[operation.name] = operation

        async def enqueue(self, name: str, *, lane: str, idempotency_key: str, **kwargs: Any) -> None:
            self.submissions.append((name, lane, idempotency_key, kwargs))

        async def execute_next(self) -> None:
            name, lane, key, kwargs = self.submissions.pop(0)
            assert lane == "agent" and key == kwargs["task_id"]
            await self.registered_tasks[name].fn(**kwargs)

    queue = Queue()
    core = MCPCore(MCPConfig(task_promoter=lambda *_: True), task_store=MCPTaskStore(queue_service=cast("Any", queue)))
    core.register_binding(TasksBinding(core.task_store, cancel_execution=core.cancel_task_execution).binding())

    @tool(name="queued")
    def queued(mode: str, context: AgentContext) -> str:
        assert context.identity.user_id == "alice"
        assert context.metadata["mcp.task_id"]
        if mode == "protocol":
            raise JSONRPCException(JSONRPCError(code=-32602, message="Invalid operation input"))
        if mode == "application":
            raise RuntimeError("private exception detail")
        return "done"

    core.registry.register_tool(queued)
    try:
        _, response = await request(core, "tools/call", {"name": "queued", "arguments": {"mode": mode}})
        task_id = response["result"]["taskId"]
        _, response = await request(core, "tasks/get", {"taskId": task_id})
        assert response["result"]["status"] == "working"
        await queue.execute_next()
        _, response = await request(core, "tasks/get", {"taskId": task_id})
        task = response["result"]
        assert task["status"] == expected
        if mode == "protocol":
            assert task["error"] == {"code": -32602, "message": "Invalid operation input"}
            assert "result" not in task
        else:
            assert task["result"]["isError"] is (mode == "application")
            assert "private exception detail" not in str(task)
            assert "error" not in task
    finally:
        await core.aclose()


async def test_object_store_cache_cannot_advertise_stateless_tasks(tmp_path: Path) -> None:
    """An object-store cache keeps session tasks working but cannot back stateless Tasks."""
    store = CacheMCPTaskStore(cache_url=f"file://{tmp_path}")
    try:
        assert not store.atomic_transitions
        with pytest.raises(ValueError, match="atomic transitions"):
            TasksBinding(store)
        task = await store.create("session", ALICE.identity.owner_key())
        assert (await store.get(task.task_id)).status == "working"
    finally:
        await store.aclose()
    memory = CacheMCPTaskStore()
    assert memory.atomic_transitions
    TasksBinding(memory)
    await memory.aclose()


@pytest.mark.parametrize("session_tasks", [False, True])
async def test_session_task_dialect_requires_an_explicit_configured_session(session_tasks: bool) -> None:
    """Keep session task responses isolated from the default stateless capability."""
    core = MCPCore(MCPConfig(session_task_dialect=session_tasks))
    core.register_binding(TasksBinding(core.task_store).binding())
    task = await core.task_store.create("existing", ALICE.identity.owner_key())
    try:
        initialized = await core.handle(
            MCPHttpRequest(
                context=ALICE,
                body=encode_json_bytes(
                    {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}}
                ),
            )
        )
        capabilities = decode_json(initialized.body)["result"]["capabilities"]
        if session_tasks:
            assert capabilities["tasks"] == {"list": {}, "cancel": {}, "requests": {"tools": {"call": {}}}}
        else:
            assert "tasks" not in capabilities
        body = encode_json_bytes({"jsonrpc": "2.0", "id": 2, "method": "tasks/get", "params": {"taskId": task.task_id}})
        explicit_version = {"MCP-Protocol-Version": "2025-11-25"}
        unbound = await core.handle(MCPHttpRequest(context=ALICE, headers=explicit_version, body=body))
        assert decode_json(unbound.body)["error"]["code"] == -32601
        bound = await core.handle(
            MCPHttpRequest(
                context=ALICE,
                headers={**explicit_version, "Mcp-Session-Id": initialized.headers["Mcp-Session-Id"]},
                body=body,
            )
        )
        decoded = decode_json(bound.body)
        if session_tasks:
            assert decoded["result"]["taskId"] == task.task_id
            assert "task" not in decoded["result"]
            assert "resultType" not in decoded["result"]
        else:
            assert decoded["error"]["code"] == -32601
        raw = await core.handle_payload(body, context=ALICE)
        assert raw is not None
        raw_decoded = decode_json(raw)
        assert raw_decoded["result"]["taskId"] == task.task_id
        assert "task" not in raw_decoded["result"]
        _, stateless = await request(core, "tasks/get", {"taskId": task.task_id})
        assert stateless["result"]["taskId"] == task.task_id
        assert "task" not in stateless["result"]
    finally:
        await core.aclose()


async def test_polling_binding_does_not_subscribe_to_task_status() -> None:
    """A request for task notifications still requires the peer capability."""
    core = MCPCore()
    core.register_binding(TasksBinding(core.task_store).binding())
    task = await core.task_store.create("existing", ALICE.identity.owner_key())
    params = {"notifications": {"taskIds": [task.task_id]}}
    try:
        status, rejected = await request(core, "subscriptions/listen", params, opted_in=False)
        assert status == 400
        assert rejected["error"]["code"] == -32021
        assert rejected["error"]["data"]["requiredCapabilities"]["extensions"] == {MCP_TASKS_EXTENSION: {}}

        response = await core.handle(
            MCPHttpRequest(
                context=ALICE,
                headers={
                    "Accept": MCP_HTTP_ACCEPT,
                    "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
                    "Mcp-Method": "subscriptions/listen",
                },
                body=encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "method": "subscriptions/listen",
                        "id": 4,
                        "params": {
                            **params,
                            "_meta": stateless_request_meta(capabilities={"extensions": {MCP_TASKS_EXTENSION: {}}}),
                        },
                    }
                ),
            )
        )
        assert response.status == 200 and response.stream is not None
        payload = await anext(python_stream(response.stream))
        acknowledgement = decode_json(payload.removeprefix(b"data: ").strip())
        assert acknowledgement["method"] == "notifications/subscriptions/acknowledged"
        assert acknowledgement["params"]["notifications"] == {}
    finally:
        await core.aclose()


async def test_task_polling_intervals_and_ttl_apply_from_creation() -> None:
    """Return millisecond hints without extending retention when a task is read or updated."""
    clock = [100.0]
    store = MCPTaskStore(MCPTaskConfig(default_ttl_ms=100, poll_interval_ms=21), _clock=lambda: clock[0])
    core = MCPCore(task_store=store)
    core.register_binding(TasksBinding(store).binding())
    task = await store.create("report", ALICE.identity.owner_key())
    try:
        _, polled = await request(core, "tasks/get", {"taskId": task.task_id})
        assert polled["result"]["ttlMs"] == 100
        assert polled["result"]["pollIntervalMs"] == 21
        clock[0] = 100.08
        await request(core, "tasks/cancel", {"taskId": task.task_id})
        clock[0] = 100.11
        _, expired = await request(core, "tasks/get", {"taskId": task.task_id})
        assert expired["error"]["code"] == -32602
    finally:
        await core.aclose()


async def test_memory_task_store_lists_one_owner_and_expires_from_the_heap() -> None:
    """Listing touches only the caller's tasks, newest first, and expiry removes due tasks once."""
    clock = [1000.0]
    store = MCPTaskStore(MCPTaskConfig(default_ttl_ms=60_000), _clock=lambda: clock[0])
    for index in range(5000):
        await store.create("bulk", "owner-a", ttl_ms=10_000 if index % 2 else 60_000)
    owned = [await store.create("mine", "owner-b") for _ in range(3)]
    listed, cursor = await store.list_for_owner("owner-b")
    assert [task.task_id for task in listed] == [task.task_id for task in reversed(owned)]
    assert cursor is None
    assert await store.list_for_owner("nobody") == ([], None)
    clock[0] += 30
    assert await store.prune_expired() == 2500
    assert await store.prune_expired() == 0
    remaining, _ = await store.list_for_owner("owner-a", limit=5000)
    assert len(remaining) == 2500


@pytest.mark.parametrize("shared", [False, True], ids=["memory", "cache"])
async def test_task_store_cursor_pages_return_each_task_once_newest_first(shared: bool) -> None:
    """Paging over 120 tasks yields every task exactly once in reverse creation order."""
    store, _ = _task_workers(shared)
    created = [await store.create("page", "owner") for _ in range(120)]
    seen: list[str] = []
    cursor: str | None = None
    while True:
        page, cursor = await store.list_for_owner("owner", cursor=cursor, limit=50)
        seen.extend(task.task_id for task in page)
        if cursor is None:
            break
    assert seen == [task.task_id for task in reversed(created)]


async def test_cache_task_workers_keep_concurrent_creates_and_input_responses() -> None:
    """Two workers on one cache list both tasks of one owner and keep both input responses."""
    first, second = _task_workers(True)
    created: list[TaskRecord] = []

    async def create(store: MCPTaskStore) -> None:
        created.append(await store.create("pair", "owner"))

    async with TaskGroup() as tg:
        tg.start_soon(create, first)
        tg.start_soon(create, second)
    for store in (first, second):
        listed, _ = await store.list_for_owner("owner")
        assert {task.task_id for task in listed} == {task.task_id for task in created}

    task = created[0]
    await first.require_input(task.task_id, {"a": {"method": "roots/list"}, "b": {"method": "roots/list"}})

    async def respond(store: MCPTaskStore, key: str) -> None:
        await store.submit_input_responses(task.task_id, "owner", {key: {"value": key}}, lambda _, value: value)

    async with TaskGroup() as tg:
        tg.start_soon(respond, first, "a")
        tg.start_soon(respond, second, "b")
    stored = await second.get(task.task_id, "owner")
    assert stored.status == "working"
    assert stored.inputs_received == {"a": {"value": "a"}, "b": {"value": "b"}}


async def test_cache_task_store_expires_by_record_lifetime() -> None:
    """A cache task past its TTL is gone for ``get`` and listing, and pruning has nothing to scan."""
    clock = [500.0]
    cache = AsyncCacheStore("memory://", key_prefix="task-ttl-test:", _clock=lambda: clock[0])
    store = CacheMCPTaskStore(cache, _clock=lambda: clock[0])
    task = await store.create("short", "owner", ttl_ms=1000)
    clock[0] += 2
    with pytest.raises(TaskLookupError):
        await store.get(task.task_id)
    assert await store.list_for_owner("owner") == ([], None)
    assert await store.prune_expired() == 0


async def test_cache_task_store_bounds_cache_calls_per_operation() -> None:
    """``create`` costs at most four cache calls and a transition exactly the four lease steps."""
    cache = CountingCacheStore("memory://", key_prefix="task-count-test:")
    store = CacheMCPTaskStore(cache)
    task = await store.create("counted", "owner")
    assert len(cache.calls) <= 4
    cache.calls.clear()
    await store.complete(task.task_id, {"content": []})
    assert cache.calls == ["get", "add", "get", "set"]


@pytest.mark.parametrize(
    ("shared", "remote", "bound_s"),
    [(False, False, 0.05), (True, False, 0.01), (True, True, 0.1 + 0.05)],
    ids=["memory", "cache-local", "cache-other-worker"],
)
async def test_wait_for_result_wakes_on_completion(shared: bool, remote: bool, bound_s: float) -> None:
    """A waiter returns soon after ``complete``: at once in-process, within the poll interval across workers."""
    first, second = _task_workers(shared)
    task = await first.create("wait", "owner", poll_interval_ms=100)
    completer = second if remote else first
    finished: list[float] = []
    completed_at = 0.0

    async def wait() -> None:
        result = await first.wait_for_result(task.task_id, "owner", timeout_s=2)
        finished.append(asyncio.get_running_loop().time())
        assert result.status == "completed"

    async with TaskGroup() as tg:
        tg.start_soon(wait)
        await asyncio.sleep(0.25)
        completed_at = asyncio.get_running_loop().time()
        await completer.complete(task.task_id, {"content": []})
    assert finished[0] - completed_at < bound_s


class _GapCommitStore(MCPTaskStore):
    """Task store that commits from another thread on the first clock read after a load."""

    def __init__(self) -> None:
        super().__init__(_clock=self._tick)
        self.armed = False
        self.fired = False
        self.target = ""

    def _tick(self) -> float:
        if self.armed and not self.fired:
            self.armed = False
            self.fired = True
            worker = threading.Thread(target=asyncio.run, args=(self.complete(self.target, {"content": []}),))
            worker.start()
            worker.join()
        return time.time()

    async def _load(self, task_id: str) -> TaskRecord | None:
        task = await super()._load(task_id)
        self.armed = bool(self.target) and not self.fired
        return task


async def test_wait_for_result_sees_a_commit_from_another_thread_during_registration() -> None:
    """A commit from another thread while the waiter checks and registers wakes that waiter."""
    store = _GapCommitStore()
    task = await store.create("gap", "owner")
    store.target = task.task_id
    async with asyncio.timeout(1):
        result = await store.wait_for_result(task.task_id, "owner", timeout_s=0.5)
    assert store.fired
    assert result.status == "completed"


async def test_cache_backed_core_completes_a_promoted_tool_and_closes_its_store() -> None:
    """``MCPCore(cache_url=...)`` runs a promoted tool on the cache task store and closes it."""
    core = MCPCore(MCPConfig(cache_url="memory://", task_promoter=lambda *_: True))
    assert isinstance(core.task_store, CacheMCPTaskStore)
    core.register_binding(TasksBinding(core.task_store, cancel_execution=core.cancel_task_execution).binding())

    @tool(name="report")
    async def report() -> str:
        return "done"

    core.registry.register_tool(report)
    try:
        _, created = await request(core, "tools/call", {"name": "report", "arguments": {}})
        task_id = created["result"]["taskId"]
        stored = await core.task_store.wait_for_result(task_id, ALICE.identity.owner_key(), timeout_s=1)
        assert stored.status == "completed"
    finally:
        await core.aclose()


async def test_core_task_transitions_notify_subscribers_without_tasks_binding() -> None:
    """MCPTaskStore._emit_status transitions emit notifications/tasks/status when no TasksBinding is registered."""
    core = MCPCore()
    owner = ALICE.identity.owner_key()

    @tool(name="ok_tool")
    async def ok_tool() -> str:
        return "done"

    @tool(name="rpc_fail_tool")
    async def rpc_fail_tool() -> str:
        raise JSONRPCException(JSONRPCError(code=-32001, message="rpc-fail"))

    @tool(name="boom_tool")
    async def boom_tool() -> str:
        raise RuntimeError("boom")

    @tool(name="typed_tool")
    async def typed_tool(count: int) -> int:
        return count

    stream: Any = None
    try:
        t_ok = await core.task_store.create("ok_tool", owner)
        t_rpc = await core.task_store.create("rpc_fail_tool", owner)
        t_arg = await core.task_store.create("typed_tool", owner)
        t_boom = await core.task_store.create("boom_tool", owner)
        t_update = await core.task_store.create("update_tool", owner)
        t_cancel = await core.task_store.create("cancel_tool", owner)
        t_missing = await core.task_store.create("missing_tool", owner)
        task_ids = [t.task_id for t in (t_ok, t_rpc, t_arg, t_boom, t_update, t_cancel, t_missing)]

        response = await core.handle(
            MCPHttpRequest(
                context=ALICE,
                headers={
                    "Accept": MCP_HTTP_ACCEPT,
                    "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
                    "Mcp-Method": "subscriptions/listen",
                },
                body=encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "method": "subscriptions/listen",
                        "id": 99,
                        "params": {
                            "notifications": {"taskIds": task_ids},
                            "_meta": stateless_request_meta(),
                        },
                    }
                ),
            )
        )
        assert response.status == 200 and response.stream is not None
        stream = python_stream(response.stream)
        ack_chunk = await asyncio.wait_for(anext(stream), timeout=5.0)
        ack = decode_json(ack_chunk.removeprefix(b"data: ").strip())
        assert ack["params"]["notifications"]["taskIds"] == task_ids

        await core._run_task_tool(t_ok.task_id, ok_tool, {}, ALICE)
        await core._run_task_tool(t_rpc.task_id, rpc_fail_tool, {}, ALICE)
        await core._run_task_tool(t_arg.task_id, typed_tool, {"count": "not-int"}, ALICE)
        await core._run_task_tool(t_boom.task_id, boom_tool, {}, ALICE)
        boom_record = await core.task_store.get(t_boom.task_id, owner)
        assert boom_record.result is not None
        assert boom_record.result["isError"] is True

        await core.task_store.require_input(t_update.task_id, {"q": {"message": "confirm"}})
        await core._handle_tasks_update({"taskId": t_update.task_id, "inputs": {"q": "yes"}}, ALICE)
        await core._handle_tasks_cancel({"taskId": t_cancel.task_id, "reason": "stop"}, ALICE)
        with pytest.raises(JSONRPCException) as cancel_exc:
            await core._handle_tasks_cancel({"taskId": t_cancel.task_id, "reason": "repeat"}, ALICE)
        assert cancel_exc.value.error.code == INVALID_PARAMS
        await core.task_store.complete(t_cancel.task_id, {"content": []})
        await core.task_store.fail(t_cancel.task_id, {"code": -32000, "message": "late"})
        await core._execute_queued_tool_task(t_missing.task_id, "no_such_tool", {}, owner_id=owner)

        events: list[tuple[str, str]] = []
        for _ in range(8):
            chunk = await asyncio.wait_for(anext(stream), timeout=5.0)
            frame = decode_json(chunk.removeprefix(b"data: ").strip())
            assert frame["method"] == "notifications/tasks/status"
            events.append((frame["params"]["taskId"], frame["params"]["status"]))

        assert events == [
            (t_ok.task_id, "completed"),
            (t_rpc.task_id, "failed"),
            (t_arg.task_id, "failed"),
            (t_boom.task_id, "failed"),
            (t_update.task_id, "input_required"),
            (t_update.task_id, "working"),
            (t_cancel.task_id, "cancelled"),
            (t_missing.task_id, "failed"),
        ]
    finally:
        try:
            if stream is not None:
                await asyncio.wait_for(cast("Any", stream).aclose(), timeout=5.0)
        finally:
            await asyncio.wait_for(core.aclose(), timeout=5.0)


async def test_caller_supplied_task_store_listener_lifecycle_and_error_isolation() -> None:
    """Caller-supplied MCPTaskStore notifies MCPCore, isolates raising listeners, and detaches on aclose()."""
    store = MCPTaskStore()
    core = MCPCore(task_store=store)
    owner = ALICE.identity.owner_key()
    seen: list[tuple[str, str]] = []

    def _raising_listener(_task: TaskRecord) -> None:
        raise RuntimeError("listener failure")

    def _recording_listener(task: TaskRecord) -> None:
        seen.append((task.task_id, task.status))

    store.add_status_listener(_raising_listener)
    store.add_status_listener(_recording_listener)
    stream: Any = None
    try:
        assert core._on_task_status_changed in store._status_listeners
        created = await store.create("external_tool", owner)
        response = await core.handle(
            MCPHttpRequest(
                context=ALICE,
                headers={
                    "Accept": MCP_HTTP_ACCEPT,
                    "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
                    "Mcp-Method": "subscriptions/listen",
                },
                body=encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "method": "subscriptions/listen",
                        "id": 100,
                        "params": {
                            "notifications": {"taskIds": [created.task_id]},
                            "_meta": stateless_request_meta(),
                        },
                    }
                ),
            )
        )
        assert response.status == 200 and response.stream is not None
        stream = python_stream(response.stream)
        await asyncio.wait_for(anext(stream), timeout=5.0)

        completed = await store.complete(created.task_id, {"ok": True})
        assert completed.status == "completed"
        chunk = await asyncio.wait_for(anext(stream), timeout=5.0)
        frame = decode_json(chunk.removeprefix(b"data: ").strip())
        assert frame["method"] == "notifications/tasks/status"
        assert (frame["params"]["taskId"], frame["params"]["status"]) == (created.task_id, "completed")
        assert (created.task_id, "completed") in seen
    finally:
        try:
            if stream is not None:
                await asyncio.wait_for(cast("Any", stream).aclose(), timeout=5.0)
        finally:
            await asyncio.wait_for(core.aclose(), timeout=5.0)

    assert core._on_task_status_changed not in store._status_listeners
    assert store._status_listeners == (_raising_listener, _recording_listener)


async def test_2025_11_25_session_task_lifecycle_end_to_end() -> None:
    """Exercise initialize -> tools/list -> tools/call(params.task) -> tasks/get -> tasks/result."""
    core = MCPCore(MCPConfig())
    release = asyncio.Event()
    started = asyncio.Event()

    @tool(name="long_job", task_support="required")
    async def long_job(label: str) -> str:
        started.set()
        await release.wait()
        return f"finished:{label}"

    core.registry.register_tool(long_job)
    try:
        init_resp = await core.handle(
            MCPHttpRequest(
                context=ALICE,
                body=encode_json_bytes(
                    {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}}
                ),
            )
        )
        assert init_resp.status == 200
        session_headers = {
            "MCP-Protocol-Version": "2025-11-25",
            "Mcp-Session-Id": init_resp.headers["Mcp-Session-Id"],
        }

        list_resp = await core.handle(
            MCPHttpRequest(
                context=ALICE,
                headers=session_headers,
                body=encode_json_bytes({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
            )
        )
        listed_tools = decode_json(list_resp.body)["result"]["tools"]
        job_entry = next(item for item in listed_tools if item["name"] == "long_job")
        assert job_entry["execution"] == {"taskSupport": "required"}

        call_resp = await core.handle(
            MCPHttpRequest(
                context=ALICE,
                headers=session_headers,
                body=encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "tools/call",
                        "params": {"name": "long_job", "arguments": {"label": "r1"}, "task": {"ttl": 30_000}},
                    }
                ),
            )
        )
        call_task = decode_json(call_resp.body)["result"]["task"]
        task_id = call_task["taskId"]
        assert call_task["ttl"] == 30_000
        await asyncio.wait_for(started.wait(), timeout=2.0)

        get_resp = await core.handle(
            MCPHttpRequest(
                context=ALICE,
                headers=session_headers,
                body=encode_json_bytes(
                    {"jsonrpc": "2.0", "id": 4, "method": "tasks/get", "params": {"taskId": task_id}}
                ),
            )
        )
        task_view = decode_json(get_resp.body)["result"]
        assert task_view["taskId"] == task_id
        assert task_view["status"] == "working"
        assert "task" not in task_view

        result_future = asyncio.create_task(
            core.handle(
                MCPHttpRequest(
                    context=ALICE,
                    headers=session_headers,
                    body=encode_json_bytes(
                        {"jsonrpc": "2.0", "id": 5, "method": "tasks/result", "params": {"taskId": task_id}}
                    ),
                )
            )
        )
        try:
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            assert not result_future.done()
            release.set()
            result_resp = await asyncio.wait_for(result_future, timeout=2.0)
        finally:
            if not result_future.done():
                result_future.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await result_future
        result_payload = decode_json(result_resp.body)["result"]
        assert result_payload["content"][0]["text"] == "finished:r1"
        assert result_payload["_meta"]["io.modelcontextprotocol/related-task"] == {"taskId": task_id}
    finally:
        release.set()
        await core.aclose()


async def test_start_tool_task_cancel_before_attach_race(monkeypatch: pytest.MonkeyPatch) -> None:
    """Skip spawning the tool body when cancel_task_execution wins before create returns."""
    core = MCPCore(MCPConfig())
    executed: list[str] = []

    @tool(name="raced_tool", task_support="optional")
    async def raced_tool() -> str:
        executed.append("ran")
        return "should-not-run"

    core.registry.register_tool(raced_tool)
    registered_tool = core.registry.get_tool("raced_tool")
    assert registered_tool is not None

    original_create = core.task_store.create

    async def _create_and_cancel(*args: Any, **kwargs: Any) -> TaskRecord:
        created = await original_create(*args, **kwargs)
        core.cancel_task_execution(created.task_id, "cancelled-before-attach")
        return created

    monkeypatch.setattr(core.task_store, "create", _create_and_cancel)
    try:
        task = await core.start_tool_task(registered_tool, {}, ALICE, ttl_ms=12_000)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert task.status == "cancelled"
        assert task.status_message == "cancelled-before-attach"
        assert task.ttl_ms == 12_000
        assert executed == []
        assert task.task_id not in core._task_runs
        assert task.task_id not in core._cancelled_task_ids
    finally:
        await core.aclose()


_EXPECTED_TASK_KEYS = {"taskId", "status", "createdAt", "lastUpdatedAt", "ttl", "pollInterval", "statusMessage"}
_FORBIDDEN_TASK_KEYS = {"isTerminal", "result", "error", "inputRequests"}


async def test_mcp_tasks_store_and_async_promotion() -> None:
    """Verify MCPTaskStore lifecycle, owner isolation, input resumption, and tools/call async promotion."""
    store = MCPTaskStore()
    task = await store.create(tool_name="long_operation", owner_id="tenant-1:user-a")
    assert task.status == "working"
    assert (await store.get(task.task_id, owner_id="tenant-1:user-a")).task_id == task.task_id

    with pytest.raises(TaskLookupError):
        await store.get(task.task_id, owner_id="tenant-2:user-b")

    await store.require_input(task.task_id, {"auth_code": {"type": "string"}})
    assert (await store.get(task.task_id, owner_id="tenant-1:user-a")).status == "input_required"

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
    ctx = AgentContext(identity=CallerIdentity(user_id="user-a", tenant_id="tenant-1"))
    promoted_res = (
        await rpc_payload(
            service,
            "tools/call",
            {"name": "async_report", "arguments": {"name": "Q3"}, "_meta": {"io.modelcontextprotocol/task": True}},
            context=ctx,
        )
    )["result"]
    assert promoted_res["task"]["taskId"].startswith("task_")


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
    promoted = await rpc_payload(
        core,
        "tools/call",
        {"name": "waiting", "_meta": {"io.modelcontextprotocol/task": True}},
        context=owner,
    )
    task_id = promoted["result"]["task"]["taskId"]
    async with asyncio.timeout(2):
        await started.wait()
    assert contexts[0] is not owner
    assert contexts[0].identity is owner.identity
    assert contexts[0].metadata == owner.metadata
    assert contexts[0].metadata is not owner.metadata
    assert contexts[0].cancellation_token is not owner.cancellation_token
    denied = await rpc_payload(
        core,
        "tasks/cancel",
        {"taskId": task_id},
        context=AgentContext(identity=CallerIdentity(user_id="other")),
        request_id=2,
    )
    assert "error" in denied
    cancelled_before = contexts[0].cancellation_token.is_cancelled
    assert not cancelled_before
    assert (await rpc_payload(core, "tasks/list", request_id=5))["result"]["tasks"] == []
    cancelled = await rpc_payload(core, "tasks/cancel", {"taskId": task_id}, context=owner, request_id=3)
    assert cancelled["result"]["status"] == "cancelled"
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
    second_cancel = await rpc_payload(core, "tasks/cancel", {"taskId": task_id}, context=owner, request_id=6)
    assert second_cancel["error"]["code"] == INVALID_PARAMS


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
        promoted = await rpc_payload(
            core,
            "tools/call",
            {"name": "waiting", "_meta": {"io.modelcontextprotocol/task": True}},
            context=owner,
        )
        task_id = promoted["result"]["task"]["taskId"]
        async with asyncio.timeout(2):
            await started.wait()
        anonymous = await rpc_payload(core, method, {"taskId": task_id}, request_id=4)
        assert anonymous["error"]["code"] == INVALID_PARAMS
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
    response = await rpc_payload(
        core,
        "tools/call",
        {"name": "whoami", "_meta": {"io.modelcontextprotocol/task": True}},
        context=AgentContext(identity=CallerIdentity(user_id="ana")),
    )
    task_id = response["result"]["task"]["taskId"]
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
    assert {rec.task_id for rec in remaining} == {t1.task_id, t3.task_id, t4.task_id}

    t5 = await store.create("job", "alice")
    remaining_after, _ = await store.list_for_owner("alice")
    assert {rec.task_id for rec in remaining_after} == {t3.task_id, t4.task_id, t5.task_id}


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

    result = (await rpc_payload(core, "tasks/get", {"taskId": task.task_id}, context=owner))["result"]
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

        error = (await rpc_payload(core, "tasks/result", {"taskId": task.task_id}, context=owner))["error"]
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
    owner = AgentContext(identity=CallerIdentity(user_id="ana"), metadata={"mcp_stateless_mode": stateless_mode})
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
    assert (await store.wait_for_result(task.task_id, "alice", timeout_s=1.0, stop_on_input_required=True)).status == (
        "input_required"
    )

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
