"""Unit tests for MCP subscriptions/listen filters and concurrent event subscription caps."""

import asyncio
from typing import Any, cast

import pytest

from tests.unit.agent._sse import python_stream
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCException
from vertebra.agent.mcp.events import (
    BoundEventSubscription,
    EventNotification,
    EventsBinding,
    EventType,
    MemoryEventSource,
)
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, MCPConfig, MCPHttpRequest, ResourceEntry
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
from vertebra.agent.mcp.service import MCPCore
from vertebra.utils.serializers import decode_json, encode_json_bytes


class _DummyBoundSub:
    def __init__(self, subscription_id: str) -> None:
        self.subscription_id = subscription_id
        self.cursor = "0"
        self.truncated = False
        self.closed = False

    def __aiter__(self) -> "_DummyBoundSub":
        return self

    async def __anext__(self) -> EventNotification:
        raise StopAsyncIteration

    async def aclose(self) -> None:
        self.closed = True

    def close_sync(self) -> None:
        self.closed = True


async def test_subscriptions_listen_honors_task_ids_and_resource_uris_filters() -> None:
    """subscriptions/listen acknowledges and enforces validated taskIds and resourceUris filters."""
    core = MCPCore()
    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    bob = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t1"))
    core.registry.register_resource(ResourceEntry(uri="file:///alpha.txt", name="alpha", reader=lambda: "a"))
    core.registry.register_resource(ResourceEntry(uri="file:///beta.txt", name="beta", reader=lambda: "b"))
    task_a = await core.task_store.create("job-a", owner_id=alice.identity.owner_key())
    task_b = await core.task_store.create("job-b", owner_id=alice.identity.owner_key())
    bob_task = await core.task_store.create("job-bob", owner_id=bob.identity.owner_key())

    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=alice,
            headers={
                "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
                "Mcp-Method": "subscriptions/listen",
                "Accept": MCP_HTTP_ACCEPT,
            },
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 7,
                    "method": "subscriptions/listen",
                    "params": {
                        "notifications": {
                            "taskIds": [task_a.task_id],
                            "resourceUris": ["file:///alpha.txt"],
                        },
                        "_meta": stateless_request_meta(),
                    },
                }
            ),
        )
    )
    assert resp.status == 200 and resp.stream is not None
    stream = python_stream(resp.stream)
    try:
        ack_chunk = await anext(stream)
        ack_payload = decode_json(ack_chunk.removeprefix(b"data: ").strip())
        assert ack_payload["method"] == "notifications/subscriptions/acknowledged"
        assert ack_payload["params"]["notifications"]["taskIds"] == [task_a.task_id]
        assert ack_payload["params"]["notifications"]["resourceUris"] == ["file:///alpha.txt"]

        assert await core.notify_resource_updated("file:///beta.txt") == 0
        assert await core.notify_resource_updated("file:///alpha.txt") == 1
        res_chunk = await anext(stream)
        res_payload = decode_json(res_chunk.removeprefix(b"data: ").strip())
        assert res_payload["method"] == "notifications/resources/updated"
        assert res_payload["params"]["uri"] == "file:///alpha.txt"

        assert core.notify_task_updated(task_b) == 0
        assert core.notify_task_updated(bob_task) == 0
        assert core.notify_task_updated(task_a) == 1
        task_chunk = await anext(stream)
        task_payload = decode_json(task_chunk.removeprefix(b"data: ").strip())
        assert task_payload["method"] == "notifications/tasks/status"
        assert task_payload["params"]["taskId"] == task_a.task_id
    finally:
        await cast("Any", stream).aclose()
        await core.aclose()


async def test_concurrent_event_subscribe_enforces_cap_without_toctou_and_rolls_back_on_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent events/subscribe bursts never exceed max_subscriptions_per_session and release slots on failure."""
    core = MCPCore(config=MCPConfig(max_subscriptions_per_session=2))
    gate = asyncio.Event()
    should_fail = False
    sub_counter = 0

    source = MemoryEventSource()
    binding = EventsBinding(
        {"tick": (EventType(name="tick", description="tick"), source)},
        authorize=lambda *_args: True,
    )

    async def _slow_subscribe_from_params(_params: Any, _ctx: AgentContext) -> BoundEventSubscription:
        nonlocal sub_counter
        await gate.wait()
        if should_fail:
            raise RuntimeError("backend subscribe failed")
        sub_counter += 1
        return cast("BoundEventSubscription", _DummyBoundSub(f"sub-{sub_counter}"))

    monkeypatch.setattr(binding, "subscribe_events_from_params", _slow_subscribe_from_params)
    core.register_binding(binding.binding())
    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    alice.metadata["mcp_stateless_mode"] = True

    async def _attempt() -> str:
        try:
            res = await core._handle_events_subscribe({"name": "tick"}, alice)
            return str(res["subscriptionId"])
        except JSONRPCException as exc:
            assert exc.error.code == INVALID_PARAMS
            return "cap_rejected"

    tasks = [asyncio.create_task(_attempt()) for _ in range(5)]
    await asyncio.sleep(0)
    gate.set()
    outcomes = await asyncio.gather(*tasks)
    assert sum(1 for item in outcomes if item != "cap_rejected") == 2
    assert outcomes.count("cap_rejected") == 3
    assert len(core._event_subscriptions) == 2

    await core._close_all_event_subscriptions()
    should_fail = True
    with pytest.raises(RuntimeError, match="backend subscribe failed"):
        await core._handle_events_subscribe({"name": "tick"}, alice)
    assert not core._pending_event_subscriptions

    should_fail = False
    recovered = await core._handle_events_subscribe({"name": "tick"}, alice)
    assert recovered["subscriptionId"].startswith("sub-")
    await core.aclose()
