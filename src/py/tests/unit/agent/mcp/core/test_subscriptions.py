"""Unit tests for MCP subscriptions/listen filters and concurrent event subscription caps."""

import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, cast

import pytest

from tests.unit.agent._sse import python_stream
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCException
from vertebra.agent.mcp._core.subscriptions import EventPushRegistration, ListenRegistration
from vertebra.agent.mcp.events import (
    BoundEventSubscription,
    EventNotification,
    EventsBinding,
    EventType,
    MemoryEventSource,
)
from vertebra.agent.mcp.models import (
    MCP_PROTOCOL_VERSION,
    MCPConfig,
    MCPHttpRequest,
    NegotiatedProtocol,
    ResourceEntry,
)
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
    all_started = asyncio.Event()
    started_count = 0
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
        nonlocal started_count
        started_count += 1
        if started_count == 5:
            all_started.set()
        try:
            res = await core._handle_events_subscribe({"name": "tick"}, alice)
            return str(res["subscriptionId"])
        except JSONRPCException as exc:
            assert exc.error.code == INVALID_PARAMS
            return "cap_rejected"

    tasks = [asyncio.create_task(_attempt()) for _ in range(5)]
    await asyncio.wait_for(all_started.wait(), timeout=2.0)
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


async def test_concurrent_event_subscription_pops_stop_each_registration_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent _end_event_stream and _cleanup_session_event_subscriptions pop each registration once."""
    core = MCPCore()
    stopped: list[str] = []
    stop_lock = threading.Lock()

    def _record_stop(reg: EventPushRegistration) -> None:
        with stop_lock:
            stopped.append(reg.subscription_id)
        reg.closed = True

    monkeypatch.setattr(core, "_stop_event_registration_sync", _record_stop)
    try:
        for idx in range(24):
            sub_id = f"sub-{idx}"
            stream_id = f"stream-{idx}"
            reg = EventPushRegistration(
                subscription=cast("BoundEventSubscription", _DummyBoundSub(sub_id)),
                owner_id="alice",
                session_id="sess-1",
                stream_id=stream_id,
                sse_meta_id=sub_id,
                stateless=False,
                terminate_on_stream=True,
            )
            core._event_subscriptions[sub_id] = reg
            core._event_stream_index[stream_id] = sub_id

        barrier = threading.Barrier(4, timeout=5.0)

        def _end_streams(start: int) -> None:
            barrier.wait(timeout=5.0)
            for idx in range(start, 24, 2):
                core._end_event_stream(f"stream-{idx}")

        def _cleanup_session() -> None:
            barrier.wait(timeout=5.0)
            core._cleanup_session_event_subscriptions("sess-1")

        with ThreadPoolExecutor(max_workers=4) as pool:
            futs = [
                pool.submit(_end_streams, 0),
                pool.submit(_end_streams, 1),
                pool.submit(_cleanup_session),
                pool.submit(_cleanup_session),
            ]
            for fut in futs:
                fut.result(timeout=5.0)

        assert sorted(stopped) == sorted(f"sub-{idx}" for idx in range(24))
        assert not core._event_subscriptions
        assert not core._event_stream_index
    finally:
        await core.aclose()


def _make_unattached_event_reg(sub_id: str, owner_id: str | None) -> EventPushRegistration:
    return EventPushRegistration(
        subscription=cast("BoundEventSubscription", _DummyBoundSub(sub_id)),
        owner_id=owner_id,
        session_id=None,
        stream_id=None,
        sse_meta_id=sub_id,
        stateless=True,
        terminate_on_stream=False,
    )


async def test_subscriptions_listen_rolls_back_partial_claims_on_invalid_id_or_attach_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Partial eventSubscriptions claims roll back when a later ID is invalid or stream attach raises."""
    core = MCPCore()
    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    owner_id = core.caller_owner(alice)
    try:
        reg1 = _make_unattached_event_reg("sub-1", owner_id)
        reg2 = _make_unattached_event_reg("sub-2", owner_id)
        core._event_subscriptions["sub-1"] = reg1
        core._event_subscriptions["sub-2"] = reg2

        invalid_resp = await core._handle_subscriptions_listen(
            params={"notifications": {"eventSubscriptions": ["sub-1", "missing"]}},
            context=alice,
            frame_id=1,
        )
        assert invalid_resp.status == 400
        assert decode_json(invalid_resp.body)["error"]["code"] == INVALID_PARAMS
        assert reg1.stream_id is None
        assert reg2.stream_id is None

        def _fail_attach(*_args: Any, **_kwargs: Any) -> Any:
            raise RuntimeError("attach failed")

        monkeypatch.setattr(core.stream_broker, "attach", _fail_attach)
        with pytest.raises(RuntimeError, match="attach failed"):
            await core._handle_subscriptions_listen(
                params={"notifications": {"eventSubscriptions": ["sub-1", "sub-2"]}},
                context=alice,
                frame_id=2,
            )
        assert reg1.stream_id is None
        assert reg2.stream_id is None
        assert core.stream_broker.owner_stream_count(owner_id) == 0
    finally:
        await core.aclose()


async def test_event_subscription_unsubscribe_during_attach_does_not_resurrect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unsubscribing during attach returns INVALID_PARAMS without resurrecting or leaking owner streams."""
    core = MCPCore()
    source = MemoryEventSource()
    binding = EventsBinding(
        {"tick": (EventType(name="tick", description="tick"), source)},
        authorize=lambda *_args: True,
    )
    core.register_binding(binding.binding())
    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    owner_id = core.caller_owner(alice)
    orig_attach = core.stream_broker.attach
    drop_target = ["sub-1"]

    def _attach_with_unsubscribe(*args: Any, **kwargs: Any) -> Any:
        stream = orig_attach(*args, **kwargs)
        with core._event_subscriptions_lock:
            removed = core._event_subscriptions.pop(drop_target[0], None)
            if removed is not None:
                removed.closed = True
        return stream

    monkeypatch.setattr(core.stream_broker, "attach", _attach_with_unsubscribe)
    try:
        reg1 = _make_unattached_event_reg("sub-1", owner_id)
        reg2 = _make_unattached_event_reg("sub-2", owner_id)
        core._event_subscriptions["sub-1"] = reg1
        core._event_subscriptions["sub-2"] = reg2

        listen_resp = await core._handle_subscriptions_listen(
            params={"notifications": {"eventSubscriptions": ["sub-1", "sub-2"]}},
            context=alice,
            frame_id=10,
        )
        assert listen_resp.status == 400
        assert decode_json(listen_resp.body)["error"]["code"] == INVALID_PARAMS
        assert "sub-1" not in core._event_subscriptions
        assert core._event_subscriptions.get("sub-2") is reg2
        assert reg2.stream_id is None
        assert not core._listen_registrations
        assert core.stream_broker.owner_stream_count(owner_id) == 0

        drop_target[0] = "sub-2"
        stream_resp = await core._handle_events_stream(
            params={"subscriptionId": "sub-2"},
            context=alice,
            frame_id=11,
            negotiated=NegotiatedProtocol(version=MCP_PROTOCOL_VERSION, stateless=True),
        )
        assert stream_resp.status == 200
        assert decode_json(stream_resp.body)["error"]["code"] == INVALID_PARAMS
        assert "sub-2" not in core._event_subscriptions
        assert not core._event_stream_index
        assert core.stream_broker.owner_stream_count(owner_id) == 0
    finally:
        await core.aclose()


async def test_pump_event_subscription_pops_registration_when_aclose_raises() -> None:
    """_pump_event_subscription marks closed and removes maps before awaiting a failing aclose()."""

    class _FailingCloseSub(_DummyBoundSub):
        async def aclose(self) -> None:
            raise RuntimeError("aclose boom")

    core = MCPCore()
    try:
        reg = EventPushRegistration(
            subscription=cast("BoundEventSubscription", _FailingCloseSub("sub-fail")),
            owner_id="alice",
            session_id=None,
            stream_id="stream-fail",
            sse_meta_id="sub-fail",
            stateless=True,
            terminate_on_stream=True,
        )
        core._event_subscriptions["sub-fail"] = reg
        core._event_stream_index["stream-fail"] = "sub-fail"

        with pytest.raises(RuntimeError, match="aclose boom"):
            await core._pump_event_subscription(reg)

        assert reg.closed is True
        assert "sub-fail" not in core._event_subscriptions
        assert "stream-fail" not in core._event_stream_index
    finally:
        await core.aclose()


async def test_listen_registrations_concurrent_add_remove_and_notify(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent add, _end_listen, and notify_task_updated synchronize cleanly without dict-mutation errors."""
    core = MCPCore()
    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    owner_id = core.caller_owner(alice)
    monkeypatch.setattr(core.stream_broker, "publish", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(core.stream_broker, "close_session", lambda *_args, **_kwargs: None)
    try:
        task = await core.task_store.create("job", owner_id=owner_id)
        barrier = threading.Barrier(4, timeout=5.0)

        def _adder(prefix: str) -> None:
            barrier.wait(timeout=5.0)
            for idx in range(100):
                stream_id = f"{prefix}-{idx}"
                reg = ListenRegistration(
                    subscription_id=idx,
                    stream_id=stream_id,
                    resource_uris=frozenset(),
                    list_changed_kinds=frozenset(),
                    task_ids=frozenset({task.task_id}),
                    owner_id=owner_id,
                    context=alice,
                )
                with core._listen_registrations_lock:
                    core._listen_registrations[stream_id] = reg

        def _remover() -> None:
            barrier.wait(timeout=5.0)
            for idx in range(100):
                core._end_listen(f"a-{idx}")
                core._end_listen(f"b-{idx}")

        def _notifier() -> int:
            barrier.wait(timeout=5.0)
            total = 0
            for _ in range(100):
                total += core.notify_task_updated(task)
            return total

        with ThreadPoolExecutor(max_workers=4) as pool:
            futs: list[Any] = [
                pool.submit(_adder, "a"),
                pool.submit(_adder, "b"),
                pool.submit(_remover),
                pool.submit(_notifier),
            ]
            for fut in futs:
                fut.result(timeout=5.0)

        for stream_id in list(core._listen_registrations):
            core._end_listen(stream_id)
        assert not core._listen_registrations
    finally:
        await core.aclose()
