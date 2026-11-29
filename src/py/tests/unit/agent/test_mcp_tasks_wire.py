"""Verify the pinned MCP Tasks extension through negotiated native requests."""

from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from typing import Any

import anyio
import pytest

from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.jsonrpc import JSONRPCError, JSONRPCException
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, MCPConfig, MCPHttpRequest
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, modern_request_meta
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.task_binding import MCP_TASKS_EXTENSION, TasksBinding
from vertebra.agent.mcp.tasks import CacheMCPTaskStore, MCPTaskConfig, MCPTaskStore, TaskStateError
from vertebra.cache import SyncCacheStore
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
    """Dispatch an official modern request using the Tasks routing specialization."""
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
                    "params": {**params, "_meta": modern_request_meta(capabilities=caps)},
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


@pytest.mark.parametrize("shared", [False, True])
def test_concurrent_cancel_and_complete_observe_one_terminal_winner(shared: bool) -> None:
    """Race terminal state transitions using independent handles when backed by shared cache."""
    cache = SyncCacheStore("memory://") if shared else None
    first = CacheMCPTaskStore(cache) if cache is not None else MCPTaskStore()
    second = CacheMCPTaskStore(cache) if cache is not None else first
    task = first.create("race", ALICE.identity.owner_key())
    barrier = Barrier(2)

    def cancel() -> str:
        barrier.wait(timeout=1)
        return first.cancel(task.task_id, task.owner_id).status

    def complete() -> str:
        barrier.wait(timeout=1)
        return second.complete(task.task_id, {"content": []}).status

    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            cancelled = executor.submit(cancel)
            completed = executor.submit(complete)
            chosen = cancelled.result(timeout=2)
            assert chosen == completed.result(timeout=2)
        assert first.get(task.task_id).status == second.get(task.task_id).status == chosen
    finally:
        if cache is not None:
            cache.close()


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
        core.task_store.require_input(
            task_id,
            {"upstream": {"method": "roots/list"}, "downstream": {"method": "roots/list"}},
        )
        waiting.set()
        seen.update(await core.task_store.wait_for_input(task_id, context.identity.owner_key(), timeout_s=1))
        with pytest.raises(TaskStateError, match="cannot be reused"):
            core.task_store.require_input(task_id, {"upstream": {"method": "roots/list"}})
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


def test_unverified_cache_backend_cannot_advertise_modern_tasks() -> None:
    """Keep cache-backed compatibility stores available without ambiguous mutations."""
    cache = SyncCacheStore("memory://", l1_url="memory://")
    try:
        store = CacheMCPTaskStore(cache)
        assert not store.atomic_transitions
        with pytest.raises(ValueError, match="atomic transitions"):
            TasksBinding(store)
        task = store.create("legacy", ALICE.identity.owner_key())
        assert store.get(task.task_id).status == "working"
    finally:
        cache.close()


@pytest.mark.anyio
@pytest.mark.parametrize("legacy_compatibility", [False, True])
async def test_legacy_task_dialect_requires_an_explicit_configured_session(legacy_compatibility: bool) -> None:
    """Keep legacy task responses isolated from the default modern capability."""
    core = MCPCore(MCPConfig(legacy_task_dialect=legacy_compatibility))
    core.register_binding(TasksBinding(core.task_store).binding())
    task = core.task_store.create("existing", ALICE.identity.owner_key())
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
        if legacy_compatibility:
            assert decoded["result"]["task"]["taskId"] == task.task_id
            assert "resultType" not in decoded["result"]
        else:
            assert decoded["error"]["code"] == -32601
        raw = await core.handle_payload(body, context=ALICE)
        assert raw is not None and decode_json(raw)["result"]["task"]["taskId"] == task.task_id
        _, modern = await request(core, "tasks/get", {"taskId": task.task_id})
        assert modern["result"]["taskId"] == task.task_id
        assert "task" not in modern["result"]
    finally:
        await core.aclose()


@pytest.mark.anyio
async def test_polling_binding_does_not_subscribe_to_task_status() -> None:
    """A request for task notifications still requires the peer capability."""
    core = MCPCore()
    core.register_binding(TasksBinding(core.task_store).binding())
    task = core.task_store.create("existing", ALICE.identity.owner_key())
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
                            "_meta": modern_request_meta(capabilities={"extensions": {MCP_TASKS_EXTENSION: {}}}),
                        },
                    }
                ),
            )
        )
        assert response.status == 200 and response.stream is not None
        payload = await anext(response.stream)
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
    task = store.create("report", ALICE.identity.owner_key())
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
