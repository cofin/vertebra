"""Verify the pinned MCP Tasks extension through negotiated native requests."""

import asyncio
import threading
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import anyio
import pytest

from tests.unit.agent._sse import python_stream
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.jsonrpc import JSONRPCError, JSONRPCException
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, MCPConfig, MCPHttpRequest
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.task_binding import MCP_TASKS_EXTENSION, TasksBinding
from vertebra.agent.mcp.tasks import (
    CacheMCPTaskStore,
    MCPTaskConfig,
    MCPTaskStore,
    TaskLookupError,
    TaskRecord,
    TaskStateError,
)
from vertebra.cache import AsyncCacheStore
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


@pytest.mark.anyio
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


@pytest.mark.anyio
async def test_task_promotion_polling_and_cancel_wire_contract() -> None:
    """Install the optional binding, choose promotion on the server, and cancel owned work."""
    core = MCPCore(MCPConfig(task_promoter=lambda spec, args, _: bool(args.get("background"))))
    binding = TasksBinding(core.task_store, cancel_execution=core.cancel_task_execution)
    core.register_binding(binding.binding())
    started = anyio.Event()
    stopped = anyio.Event()

    @tool(name="work")
    async def work(background: bool, context: AgentContext) -> str:
        if background and context.metadata.get("mcp.task_id"):
            started.set()
            try:
                await anyio.sleep_forever()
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
        with anyio.fail_after(1):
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
        with anyio.fail_after(1):
            await stopped.wait()
        _, response = await request(core, "tasks/get", {"taskId": task_id})
        assert response["result"]["status"] == "cancelled"
        for operation in ("tasks/list", "tasks/result"):
            _, response = await request(core, operation, {})
            assert response["error"]["code"] == -32601
    finally:
        await core.aclose()


class _YieldingCacheStore(AsyncCacheStore):
    """Memory cache store that yields to the event loop before each call, as a remote backend does."""

    async def get(self, key: str) -> bytes | None:
        await anyio.lowlevel.checkpoint()
        return await super().get(key)

    async def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        await anyio.lowlevel.checkpoint()
        await super().set(key, value, ttl=ttl)

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        await anyio.lowlevel.checkpoint()
        return await super().add(key, value, ttl=ttl)

    async def incr(self, key: str, delta: int = 1) -> int:
        await anyio.lowlevel.checkpoint()
        return await super().incr(key, delta)


def _task_workers(shared: bool) -> tuple[MCPTaskStore, MCPTaskStore]:
    """Return two task-store handles: two cache workers over one cache, or one memory store twice."""
    if not shared:
        store = MCPTaskStore()
        return store, store
    cache = _YieldingCacheStore("memory://", key_prefix="task-race-test:")
    return CacheMCPTaskStore(cache), CacheMCPTaskStore(cache)


@pytest.mark.anyio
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

    async with anyio.create_task_group() as tg:
        tg.start_soon(cancel)
        tg.start_soon(complete)
    stored = await first.get(task.task_id)
    assert stored == await second.get(task.task_id)
    assert [record.status for record in results] == [stored.status, stored.status]
    assert stored.revision == 1


@pytest.mark.anyio
async def test_midflight_input_accepts_partial_responses_and_keeps_request_ids_unique() -> None:
    """Resume one running tool after both named input requests are answered."""
    core = MCPCore(MCPConfig(task_promoter=lambda *_: True))
    core.register_binding(TasksBinding(core.task_store, cancel_execution=core.cancel_task_execution).binding())
    waiting = anyio.Event()
    resumed = anyio.Event()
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
        with anyio.fail_after(1):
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
        with anyio.fail_after(1):
            await resumed.wait()
        assert seen == {"upstream": valid_input, "downstream": valid_input}
        stored = await core.task_store.wait_for_result(task_id, ALICE.identity.owner_key(), timeout_s=1)
        assert stored.status == "completed"
        _, response = await request(core, "tasks/get", params)
        assert response["result"]["result"]["content"][0]["text"] == "resumed"
    finally:
        await core.aclose()


@pytest.mark.anyio
async def test_task_queue_preserves_identity_key_and_protocol_error_distinction() -> None:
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
    core = MCPCore(MCPConfig(task_promoter=lambda *_: True), task_store=MCPTaskStore(queue_service=queue))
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
        for mode, expected in (("protocol", "failed"), ("application", "completed"), ("normal", "completed")):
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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
        assert "tasks" not in decode_json(initialized.body)["result"]["capabilities"]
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
            assert decoded["result"]["task"]["taskId"] == task.task_id
            assert "resultType" not in decoded["result"]
        else:
            assert decoded["error"]["code"] == -32601
        raw = await core.handle_payload(body, context=ALICE)
        assert raw is not None and decode_json(raw)["result"]["task"]["taskId"] == task.task_id
        _, stateless = await request(core, "tasks/get", {"taskId": task.task_id})
        assert stateless["result"]["taskId"] == task.task_id
        assert "task" not in stateless["result"]
    finally:
        await core.aclose()


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
async def test_cache_task_workers_keep_concurrent_creates_and_input_responses() -> None:
    """Two workers on one cache list both tasks of one owner and keep both input responses."""
    first, second = _task_workers(True)
    created: list[TaskRecord] = []

    async def create(store: MCPTaskStore) -> None:
        created.append(await store.create("pair", "owner"))

    async with anyio.create_task_group() as tg:
        tg.start_soon(create, first)
        tg.start_soon(create, second)
    for store in (first, second):
        listed, _ = await store.list_for_owner("owner")
        assert {task.task_id for task in listed} == {task.task_id for task in created}

    task = created[0]
    await first.require_input(task.task_id, {"a": {"method": "roots/list"}, "b": {"method": "roots/list"}})

    async def respond(store: MCPTaskStore, key: str) -> None:
        await store.submit_input_responses(task.task_id, "owner", {key: {"value": key}}, lambda _, value: value)

    async with anyio.create_task_group() as tg:
        tg.start_soon(respond, first, "a")
        tg.start_soon(respond, second, "b")
    stored = await second.get(task.task_id, "owner")
    assert stored.status == "working"
    assert stored.inputs_received == {"a": {"value": "a"}, "b": {"value": "b"}}


@pytest.mark.anyio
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


class _CountingCacheStore(AsyncCacheStore):
    """Memory cache store that counts calls by name."""

    calls: list[str]

    def record(self, name: str) -> None:
        if not hasattr(self, "calls"):
            self.calls = []
        self.calls.append(name)

    async def get(self, key: str) -> bytes | None:
        self.record("get")
        return await super().get(key)

    async def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        self.record("set")
        await super().set(key, value, ttl=ttl)

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        self.record("add")
        return await super().add(key, value, ttl=ttl)

    async def incr(self, key: str, delta: int = 1) -> int:
        self.record("incr")
        return await super().incr(key, delta)

    async def touch(self, key: str, *, ttl: float | None = None) -> bool:
        self.record("touch")
        return await super().touch(key, ttl=ttl)


@pytest.mark.anyio
async def test_cache_task_store_bounds_cache_calls_per_operation() -> None:
    """``create`` costs at most four cache calls and a transition exactly the four lease steps."""
    cache = _CountingCacheStore("memory://", key_prefix="task-count-test:")
    store = CacheMCPTaskStore(cache)
    cache.record("start")
    task = await store.create("counted", "owner")
    assert len(cache.calls) - 1 <= 4
    cache.calls = []
    await store.complete(task.task_id, {"content": []})
    assert cache.calls == ["get", "add", "get", "set"]


@pytest.mark.anyio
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
        finished.append(anyio.current_time())
        assert result.status == "completed"

    async with anyio.create_task_group() as tg:
        tg.start_soon(wait)
        await anyio.sleep(0.25)
        completed_at = anyio.current_time()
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


@pytest.mark.anyio
async def test_wait_for_result_sees_a_commit_from_another_thread_during_registration() -> None:
    """A commit from another thread while the waiter checks and registers wakes that waiter."""
    store = _GapCommitStore()
    task = await store.create("gap", "owner")
    store.target = task.task_id
    with anyio.fail_after(1):
        result = await store.wait_for_result(task.task_id, "owner", timeout_s=0.5)
    assert store.fired
    assert result.status == "completed"


@pytest.mark.anyio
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
