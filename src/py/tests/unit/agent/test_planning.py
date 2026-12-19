"""Public contracts for model-authored, durable agent workflows."""

import asyncio
import threading
from collections.abc import AsyncIterator, Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import anyio
import msgspec
import pytest

from vertebra.agent.agents import Agent
from vertebra.agent.confirmation import AsyncConfirmationGate, CacheConfirmationStore
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.schema import Tool
from vertebra.agent.planning import (
    WORKFLOW_PLAN_OUTPUT_SCHEMA,
    PlanNode,
    PlanTree,
    WorkflowPlanDraft,
    WorkflowPlanner,
)
from vertebra.agent.runtime import (
    GENERATION_OPTIONS_CONTEXT_KEY,
    AgentRuntime,
    GenerationOptions,
    ModelDelta,
    TurnRequest,
)
from vertebra.agent.workflow import (
    Edge,
    FunctionNode,
    Workflow,
    WorkflowAction,
    WorkflowEngine,
    WorkflowLiveState,
    WorkflowOutputBinding,
    WorkflowPlan,
    WorkflowPlanCheckpoint,
    WorkflowPlanStep,
    WorkflowReservation,
)
from vertebra.agent.workflow import plan as workflow_plan
from vertebra.agent.workflow_store import (
    MemoryWorkflowCheckpointStore,
    SQLiteWorkflowCheckpointStore,
    StoredCheckpoint,
)
from vertebra.cache import SyncCacheStore
from vertebra.framework.realtime.live import LiveStateRoom
from vertebra.utils.serializers import decode_json, encode_json_bytes


class PlanningModel:
    def __init__(self, text: str) -> None:
        self.text = text

    async def stream_chat(self, *args: Any, **kwargs: Any) -> AsyncIterator[ModelDelta]:
        yield ModelDelta(event_type="delta", text=self.text)


class CountingStore:
    """Count the loads, swaps, and documents that reach a memory checkpoint store."""

    def __init__(self) -> None:
        self.inner = MemoryWorkflowCheckpointStore()
        self.loads = 0
        self.swaps = 0
        self.states: list[bytes] = []
        self.plans: list[bytes] = []
        self.lose_swap: int | None = None

    async def load(self, owner_id: str, run_id: str) -> StoredCheckpoint | None:
        self.loads += 1
        return await self.inner.load(owner_id, run_id)

    async def compare_and_swap(
        self,
        owner_id: str,
        run_id: str,
        expected_revision: int | None,
        state: bytes,
        outputs: Mapping[str, bytes] | None = None,
        plan: bytes | None = None,
        *,
        ttl_seconds: float | None = None,
    ) -> bool:
        self.swaps += 1
        self.states.append(state)
        if plan is not None:
            self.plans.append(plan)
        if self.swaps == self.lose_swap:
            stored = await self.inner.load(owner_id, run_id)
            assert stored is not None
            assert await self.inner.compare_and_swap(
                owner_id, run_id, stored.revision, stored.state, ttl_seconds=ttl_seconds
            )
        return await self.inner.compare_and_swap(
            owner_id, run_id, expected_revision, state, outputs, plan, ttl_seconds=ttl_seconds
        )


def linear_plan(name: str, size: int) -> tuple[WorkflowPlan, dict[str, WorkflowAction]]:
    """Build a chain of side-effect-free steps that each return their own index."""
    steps = tuple(
        WorkflowPlanStep(
            id=f"s{index:02d}",
            action="echo",
            depends_on=(f"s{index - 1:02d}",) if index else (),
            arguments={"value": index},
        )
        for index in range(size)
    )
    actions = {"echo": WorkflowAction(tool=Tool(lambda value: value), version="1", side_effecting=False)}
    return WorkflowPlan(name=name, steps=steps), actions


@pytest.fixture
def owner() -> AgentContext:
    return AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="orders"))


@pytest.mark.anyio
async def test_model_plan_uses_visible_actions_and_resolves_checked_dependencies(owner: AgentContext) -> None:
    observed: list[str] = []

    def lookup() -> dict[str, list[str]]:
        return {"ids": ["order-1"]}

    def inspect_order(order_id: str) -> str:
        observed.append(order_id)
        return f"valid-{order_id}"

    actions = {
        "lookup": WorkflowAction(tool=Tool(lookup), version="1", side_effecting=False),
        "inspect": WorkflowAction(tool=Tool(inspect_order), version="1", side_effecting=False),
        "hidden": WorkflowAction(tool=Tool(lookup), version="1", visible_to=lambda _: False),
    }
    model = PlanningModel(
        '{"steps":[{"id":"find","action":"lookup"},{"id":"inspect","action":"inspect",'
        '"depends_on":["find"],"bindings":{"order_id":{"step_id":"find","path":["ids",0]}}}]}'
    )
    planner = WorkflowPlanner(AgentRuntime(Agent(name="planner"), model_provider=model), actions)
    plan = await planner.create_plan("Validate the first order", name="orders", context=owner)
    assert observed == []

    store = MemoryWorkflowCheckpointStore()
    engine = WorkflowEngine()
    result = await engine.run_plan(plan, actions=actions, store=store, context=owner, run_id="order")
    assert result.status == "completed"
    assert result.node_outputs["inspect"] == "valid-order-1"
    assert observed == ["order-1"]

    assert await engine.resume_plan("order", actions=actions, store=store, context=owner) == result
    assert observed == ["order-1"]
    with pytest.raises(KeyError):
        await engine.resume_plan(
            "order",
            actions=actions,
            store=store,
            context=AgentContext(identity=CallerIdentity(user_id="other")),
        )

    model.text = '{"steps":[{"id":"hidden","action":"hidden"}]}'
    with pytest.raises(ValueError, match="unavailable action"):
        await planner.create_plan("Find a hidden action", name="orders", context=owner)


@pytest.mark.anyio
async def test_reserved_side_effect_pauses_without_replay_and_can_be_reconciled(
    owner: AgentContext, tmp_path: Path
) -> None:
    keys: list[str] = []

    async def submit(context: AgentContext, order_id: str) -> None:
        keys.append(context.metadata["idempotency_key"])
        raise TimeoutError(f"Lost acknowledgement for {order_id}")

    actions = {"submit": WorkflowAction(tool=Tool(submit), version="1")}
    plan = WorkflowPlan(name="send", steps=(WorkflowPlanStep(id="send", action="submit", arguments={"order_id": "A"}),))
    path = tmp_path / "checkpoints.sqlite"
    store = SQLiteWorkflowCheckpointStore(path)
    gate = AsyncConfirmationGate()
    engine = WorkflowEngine()
    pending = await engine.run_plan(
        plan, actions=actions, store=store, context=owner, confirmation_gate=gate, run_id="send"
    )
    assert pending.status == "approval_required"
    assert not keys
    ticket = pending.reservations["send"].confirmation_token
    assert ticket is not None
    assert await gate.approve(ticket, owner_id="orders:alice")

    peer_store = SQLiteWorkflowCheckpointStore(path)
    uncertain = await WorkflowEngine().resume_plan(
        "send", actions=actions, store=peer_store, context=owner, confirmation_gate=gate
    )
    await peer_store.aclose()
    assert uncertain.status == "reconciliation_required"
    key = uncertain.reservations["send"].idempotency_key
    assert keys == [key]
    assert await engine.resume_plan("send", actions=actions, store=store, context=owner) == uncertain
    assert keys == [key]

    changed = WorkflowPlan(
        name="send", steps=(WorkflowPlanStep(id="send", action="submit", arguments={"order_id": "B"}),)
    )
    with pytest.raises(ValueError, match="started step"):
        await engine.revise_plan("send", changed, actions=actions, store=store, context=owner)
    result = await engine.reconcile_plan(
        "send",
        "send",
        idempotency_key=key,
        outcome="completed",
        output={"sent": True},
        store=store,
        context=owner,
    )
    assert result.status == "completed"
    assert result.node_outputs["send"] == {"sent": True}
    await store.aclose()


@pytest.mark.anyio
async def test_plan_refuses_unbound_output_and_cycles_before_dispatch(owner: AgentContext) -> None:
    actions = {"noop": WorkflowAction(tool=Tool(lambda: None), version="1", side_effecting=False)}
    invalid = WorkflowPlan(
        name="invalid",
        steps=(
            WorkflowPlanStep(id="bad", action="noop", bindings={"value": WorkflowOutputBinding(step_id="outside")}),
        ),
    )
    with pytest.raises(ValueError, match="direct dependency"):
        await WorkflowEngine().run_plan(invalid, actions=actions, store=MemoryWorkflowCheckpointStore(), context=owner)

    cyclic = WorkflowPlan(name="cyclic", steps=(WorkflowPlanStep(id="loop", action="noop", depends_on=("loop",)),))
    with pytest.raises(ValueError, match="dependency cycle"):
        await WorkflowEngine().run_plan(cyclic, actions=actions, store=MemoryWorkflowCheckpointStore(), context=owner)


@pytest.mark.anyio
async def test_revisions_preserve_running_reservations_and_refresh_ready_steps(
    owner: AgentContext, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered, release = anyio.Event(), anyio.Event()
    observed: list[str] = []

    async def collect() -> str:
        observed.append("collect")
        entered.set()
        await release.wait()
        return "receipt"

    actions = {
        "collect": WorkflowAction(tool=Tool(collect), version="1", side_effecting=False),
        "inspect": WorkflowAction(tool=Tool(lambda receipt: receipt.upper()), version="1", side_effecting=False),
    }
    initial = WorkflowPlan(name="orders", steps=(WorkflowPlanStep(id="collect", action="collect"),))
    planned = msgspec.structs.replace(
        initial,
        steps=(
            *initial.steps,
            WorkflowPlanStep(
                id="inspect",
                action="inspect",
                depends_on=("collect",),
                bindings={"receipt": WorkflowOutputBinding(step_id="collect")},
            ),
        ),
    )
    path = tmp_path / "concurrent.sqlite"
    store = SQLiteWorkflowCheckpointStore(path)
    peer_store = SQLiteWorkflowCheckpointStore(path)
    engine = WorkflowEngine()
    peer = WorkflowEngine()
    results: list[WorkflowPlanCheckpoint] = []

    async def execute() -> None:
        results.append(await engine.run_plan(initial, actions=actions, store=store, context=owner, run_id="orders"))

    async with anyio.create_task_group() as group:
        group.start_soon(execute)
        await entered.wait()
        running = await peer.resume_plan("orders", actions=actions, store=peer_store, context=owner)
        assert running.status == "running"
        reservation = running.reservations["collect"]
        expiration = reservation.lease_expires_at
        assert expiration is not None
        with monkeypatch.context() as clock:
            clock.setattr(workflow_plan, "time", SimpleNamespace(time=lambda: expiration + 1))
            with pytest.raises(ValueError, match="dispatch must stop"):
                await peer.reconcile_plan(
                    "orders",
                    "collect",
                    idempotency_key=reservation.idempotency_key,
                    outcome="not_applied",
                    store=peer_store,
                    context=owner,
                    worker_stopped=True,
                )
        revised = await peer.revise_plan(
            "orders", planned, actions=actions, store=peer_store, context=owner, expected_revision=1
        )
        assert revised.revision == 2
        assert revised.reservations["collect"] == reservation
        with pytest.raises(ValueError, match="revision changed"):
            await peer.revise_plan(
                "orders", planned, actions=actions, store=peer_store, context=owner, expected_revision=1
            )
        release.set()

    assert observed == ["collect"]
    assert results[0].status == "completed"
    assert results[0].node_outputs["inspect"] == "RECEIPT"
    await store.aclose()
    await peer_store.aclose()


@pytest.mark.anyio
async def test_cancelled_approved_action_remains_uncertain(owner: AgentContext) -> None:
    entered = anyio.Event()

    async def submit() -> None:
        entered.set()
        await anyio.sleep_forever()

    actions = {
        "submit": WorkflowAction(tool=Tool(submit, requires_confirmation=True), version="1", side_effecting=False)
    }
    plan = WorkflowPlan(name="send", steps=(WorkflowPlanStep(id="submit", action="submit"),))
    store = MemoryWorkflowCheckpointStore()
    gate = AsyncConfirmationGate()
    engine = WorkflowEngine()
    pending = await engine.run_plan(
        plan, actions=actions, store=store, context=owner, confirmation_gate=gate, run_id="cancel"
    )
    token = pending.reservations["submit"].confirmation_token
    assert token is not None and await gate.approve(token, owner_id="orders:alice")

    async def dispatch() -> None:
        with pytest.raises(anyio.get_cancelled_exc_class()):
            await engine.resume_plan("cancel", actions=actions, store=store, context=owner, confirmation_gate=gate)

    with anyio.fail_after(2):
        async with anyio.create_task_group() as group:
            group.start_soon(dispatch)
            await entered.wait()
            owner.cancellation_token.cancel()
    stored = await store.load("orders:alice", "cancel")
    assert stored is not None
    checkpoint = WorkflowPlanCheckpoint.from_stored(stored)
    assert checkpoint.status == "reconciliation_required"
    assert checkpoint.reservations["submit"].status == "uncertain"


@pytest.mark.anyio
async def test_live_updates_resolve_owner_and_run_and_delivery_failure_is_advisory(owner: AgentContext) -> None:
    rooms: dict[tuple[str, str], LiveStateRoom] = {}

    async def unavailable(channel: str, payload: bytes) -> None:
        raise RuntimeError("Disconnected")

    def room_for(owner_id: str, run_id: str) -> LiveStateRoom:
        key = (owner_id, run_id)
        if key not in rooms:
            rooms[key] = LiveStateRoom(
                channel=f"{owner_id}/{run_id}", state=WorkflowLiveState(), publish_fn=unavailable
            )
        return rooms[key]

    def who(context: AgentContext) -> str | None:
        return context.identity.user_id

    actions = {"who": WorkflowAction(tool=Tool(who), version="1", side_effecting=False)}
    plan = WorkflowPlan(name="owners", steps=(WorkflowPlanStep(id="view", action="who"),))
    store = MemoryWorkflowCheckpointStore()
    engine = WorkflowEngine(plan_live_room=room_for)
    bob = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="orders"))
    for context in (owner, bob):
        checkpoint = await engine.run_plan(plan, actions=actions, store=store, context=context, run_id="same")
        assert checkpoint.status == "completed"

    alice_room = rooms[("orders:alice", "same")]
    bob_room = rooms[("orders:bob", "same")]
    assert alice_room.published_frames and bob_room.published_frames
    assert isinstance(alice_room.state, WorkflowLiveState)
    assert isinstance(bob_room.state, WorkflowLiveState)
    assert alice_room.state.node_outputs == {"view": "alice"}
    assert bob_room.state.node_outputs == {"view": "bob"}


@pytest.mark.anyio
async def test_expired_reservation_requires_explicit_worker_recovery(owner: AgentContext, tmp_path: Path) -> None:
    dispatched: list[str] = []

    def submit() -> None:
        dispatched.append("started")

    actions = {"submit": WorkflowAction(tool=Tool(submit), version="1")}
    plan = WorkflowPlan(name="send", steps=(WorkflowPlanStep(id="submit", action="submit"),))
    store = SQLiteWorkflowCheckpointStore(tmp_path / "recovery.sqlite")
    checkpoint = WorkflowPlanCheckpoint(
        run_id="crash",
        workflow_name=plan.name,
        plan=plan,
        action_versions={"submit": "1"},
        reservations={
            "submit": WorkflowReservation(
                idempotency_key="recorded-dispatch-key",
                status="running",
                attempt_id="terminated-worker-attempt",
                lease_expires_at=0,
            )
        },
    )
    assert await store.compare_and_swap("orders:alice", "crash", None, *checkpoint.to_stored())

    engine = WorkflowEngine()
    recovered = await engine.resume_plan("crash", actions=actions, store=store, context=owner)
    assert recovered.status == "reconciliation_required"
    assert dispatched == []
    with pytest.raises(ValueError, match="dispatch must stop"):
        await engine.reconcile_plan(
            "crash",
            "submit",
            idempotency_key="recorded-dispatch-key",
            outcome="completed",
            store=store,
            context=owner,
        )
    resolved = await engine.reconcile_plan(
        "crash",
        "submit",
        idempotency_key="recorded-dispatch-key",
        outcome="completed",
        output="already sent",
        worker_stopped=True,
        store=store,
        context=owner,
    )
    assert resolved.status == "completed"
    assert resolved.node_outputs == {"submit": "already sent"}
    assert dispatched == []
    await store.aclose()


@pytest.mark.anyio
async def test_other_gate_preserves_live_approval_in_shared_store(owner: AgentContext, tmp_path: Path) -> None:
    dispatched: list[str] = []

    def submit() -> None:
        dispatched.append("started")

    actions = {"submit": WorkflowAction(tool=Tool(submit), version="1")}
    plan = WorkflowPlan(name="send", steps=(WorkflowPlanStep(id="submit", action="submit"),))
    store = SQLiteWorkflowCheckpointStore(tmp_path / "shared.sqlite")
    issuing_gate, other_gate = AsyncConfirmationGate(), AsyncConfirmationGate()
    engine = WorkflowEngine()
    checkpoint = await engine.run_plan(
        plan, actions=actions, store=store, context=owner, confirmation_gate=issuing_gate, run_id="send"
    )
    token = checkpoint.reservations["submit"].confirmation_token
    assert token is not None and await issuing_gate.approve(token, owner_id="orders:alice")

    other = await WorkflowEngine().resume_plan(
        "send", actions=actions, store=store, context=owner, confirmation_gate=other_gate
    )
    assert other == checkpoint
    assert dispatched == []
    resolved = await engine.resume_plan(
        "send", actions=actions, store=store, context=owner, confirmation_gate=issuing_gate
    )
    assert resolved.status == "completed"
    assert dispatched == ["started"]
    await store.aclose()


@pytest.mark.anyio
async def test_plan_run_loads_once_and_writes_twice_per_step(owner: AgentContext) -> None:
    plan, actions = linear_plan("linear", 20)
    store = CountingStore()
    result = await WorkflowEngine().run_plan(plan, actions=actions, store=store, context=owner, run_id="linear")
    assert result.status == "completed"
    assert result.node_outputs == {f"s{index:02d}": index for index in range(20)}
    assert store.loads == 0
    assert store.swaps <= 2 * 20 + 1
    stored = await store.inner.load("orders:alice", "linear")
    assert stored is not None
    assert stored.revision == store.swaps
    assert WorkflowPlanCheckpoint.from_stored(stored) == result


@pytest.mark.anyio
async def test_plan_document_is_written_only_when_the_plan_changes(owner: AgentContext) -> None:
    base_plan, base_actions = linear_plan("documented", 5)
    gated_step = WorkflowPlanStep(id="s04", action="confirm_echo", depends_on=("s03",), arguments={"value": 4})
    plan = WorkflowPlan(name="documented", steps=base_plan.steps[:-1] + (gated_step,))
    actions = {**base_actions, "confirm_echo": WorkflowAction(tool=Tool(lambda value: value), version="1")}
    gate = AsyncConfirmationGate()
    store = CountingStore()
    engine = WorkflowEngine()
    result = await engine.run_plan(
        plan, actions=actions, store=store, context=owner, confirmation_gate=gate, run_id="documented"
    )
    assert result.status == "approval_required"
    assert store.swaps == 10
    assert len(store.plans) == 1
    assert decode_json(store.plans[0]) == {
        "plan": decode_json(encode_json_bytes(plan)),
        "action_versions": dict.fromkeys([*result.node_outputs, *result.reservations], "1"),
    }
    for state in store.states:
        assert decode_json(state).keys().isdisjoint({"plan", "action_versions", "node_outputs"})

    extended_plan, _ = linear_plan("documented", 7)
    longer = WorkflowPlan(name="documented", steps=plan.steps + extended_plan.steps[5:])
    revised = await engine.revise_plan("documented", longer, actions=actions, store=store, context=owner)
    assert revised.revision == 2
    assert len(store.plans) == 2
    ticket = revised.reservations["s04"].confirmation_token
    assert ticket is not None
    assert await gate.approve(ticket, owner_id="orders:alice")
    finished = await engine.resume_plan(
        "documented", actions=actions, store=store, context=owner, confirmation_gate=gate
    )
    assert finished.status == "completed"
    assert finished.plan == longer
    assert finished.node_outputs == {f"s{index:02d}": index for index in range(7)}
    assert len(store.plans) == 2
    stored = await store.inner.load("orders:alice", "documented")
    assert stored is not None
    assert stored.plan == store.plans[1]
    assert WorkflowPlanCheckpoint.from_stored(stored) == finished
    assert WorkflowPlanCheckpoint.from_bytes(finished.to_bytes()) == finished


@pytest.mark.anyio
async def test_resume_loads_once_when_nothing_is_ready(owner: AgentContext) -> None:
    notified: list[str] = []

    def room_for(owner_id: str, run_id: str) -> None:
        notified.append(run_id)

    plan, actions = linear_plan("finished", 3)
    store = CountingStore()
    engine = WorkflowEngine(plan_live_room=room_for)
    result = await engine.run_plan(plan, actions=actions, store=store, context=owner, run_id="finished")
    assert result.status == "completed"
    assert len(notified) == store.swaps
    store.loads = store.swaps = 0
    notified.clear()

    assert await engine.resume_plan("finished", actions=actions, store=store, context=owner) == result
    assert (store.loads, store.swaps, notified) == (1, 0, [])


@pytest.mark.anyio
@pytest.mark.parametrize("lost_swap", [2, 3, 6, 7], ids=["reserve", "outcome", "last-reserve", "last-outcome"])
async def test_lost_swap_reloads_once(owner: AgentContext, lost_swap: int) -> None:
    plan, actions = linear_plan("contended", 3)
    store = CountingStore()
    store.lose_swap = lost_swap
    result = await WorkflowEngine().run_plan(plan, actions=actions, store=store, context=owner, run_id="contended")
    assert result.status == "completed"
    assert result.node_outputs == {"s00": 0, "s01": 1, "s02": 2}
    assert store.loads == 1
    assert store.swaps == 2 * 3 + 2
    stored = await store.inner.load("orders:alice", "contended")
    assert stored is not None
    assert WorkflowPlanCheckpoint.from_stored(stored) == result


@pytest.mark.anyio
async def test_live_updates_publish_committed_checkpoint_without_loading(owner: AgentContext) -> None:
    published: list[bytes] = []

    async def publish(channel: str, payload: bytes) -> None:
        published.append(payload)

    room = LiveStateRoom(channel="orders:alice/live", state=WorkflowLiveState(), publish_fn=publish)
    plan, actions = linear_plan("live", 3)
    store = CountingStore()
    engine = WorkflowEngine(plan_live_room=lambda owner_id, run_id: room)
    result = await engine.run_plan(plan, actions=actions, store=store, context=owner, run_id="live")
    assert store.loads == 0
    assert published
    assert isinstance(room.state, WorkflowLiveState)
    assert room.state.run_id == "live"
    assert room.state.status == result.status == "completed"
    assert room.state.revision == 1
    assert room.state.active_nodes == []
    assert room.state.completed_nodes == ["s00", "s01", "s02"]
    assert room.state.node_outputs == {"s00": 0, "s01": 1, "s02": 2}


def test_engine_notifies_from_two_event_loops(owner: AgentContext, caplog: pytest.LogCaptureFixture) -> None:
    rooms: dict[str, LiveStateRoom] = {}
    rooms_lock = threading.Lock()
    start = threading.Barrier(2)
    results: dict[str, WorkflowPlanCheckpoint | BaseException] = {}

    async def publish(channel: str, payload: bytes) -> None:
        await asyncio.sleep(0.001)

    def room_for(owner_id: str, run_id: str) -> LiveStateRoom:
        with rooms_lock:
            if run_id not in rooms:
                rooms[run_id] = LiveStateRoom(channel=run_id, state=WorkflowLiveState(), publish_fn=publish)
            return rooms[run_id]

    plan, actions = linear_plan("loops", 10)
    store = MemoryWorkflowCheckpointStore()
    engine = WorkflowEngine(plan_live_room=room_for)

    def run(run_id: str) -> None:
        context = AgentContext(identity=owner.identity)
        start.wait(timeout=30)
        results[run_id] = asyncio.run(
            engine.run_plan(plan, actions=actions, store=store, context=context, run_id=run_id)
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(run, run_id) for run_id in ("first", "second")]
        for fut in futures:
            fut.result(timeout=120)
    for run_id in ("first", "second"):
        result = results[run_id]
        assert isinstance(result, WorkflowPlanCheckpoint), result
        assert result.status == "completed"
        state = rooms[run_id].state
        assert isinstance(state, WorkflowLiveState)
        assert state.status == "completed"
        assert len(state.completed_nodes) == 10
    assert "Workflow progress notification" not in caplog.text


def test_plan_checkpoint_round_trips_through_typed_decode() -> None:
    plan = WorkflowPlan(
        name="orders",
        steps=(
            WorkflowPlanStep(id="find", action="lookup", arguments={"limit": 2, "filters": {"open": True}}),
            WorkflowPlanStep(
                id="inspect",
                action="inspect",
                depends_on=("find",),
                bindings={
                    "order_id": WorkflowOutputBinding(step_id="find", path=("orders", 0, "lines", 1, "id")),
                    "all": WorkflowOutputBinding(step_id="find"),
                },
            ),
            WorkflowPlanStep(id="send", action="submit", depends_on=("inspect",)),
            WorkflowPlanStep(id="audit", action="submit", depends_on=("find",)),
        ),
    )
    checkpoint = WorkflowPlanCheckpoint(
        run_id="typed",
        workflow_name=plan.name,
        status="reconciliation_required",
        completed_nodes=("find",),
        failed_nodes=("audit",),
        skipped_nodes=(),
        node_outputs={"find": {"orders": [{"lines": [{"id": "a"}, {"id": "b", "qty": 1.5}], "tags": None}]}},
        context_state={"attempts": [1, 2], "nested": {"ok": True}},
        plan=plan,
        revision=3,
        action_versions={"lookup": "1", "inspect": "2", "submit": "1"},
        reservations={
            "inspect": WorkflowReservation(
                idempotency_key="key-inspect", status="running", attempt_id="attempt-1", lease_expires_at=12.5
            ),
            "send": WorkflowReservation(
                idempotency_key="key-send",
                status="approval_required",
                confirmation_token="ticket",
                approval_expires_at_unix_ms=1_700_000_000_000,
            ),
        },
        errors={"audit": "Lost acknowledgement"},
    )
    encoded = checkpoint.to_bytes()

    restored = WorkflowPlanCheckpoint.from_bytes(encoded)
    assert type(restored) is WorkflowPlanCheckpoint
    assert restored == checkpoint
    assert restored.to_bytes() == encoded
    assert restored.plan.steps[1].bindings["order_id"].path == ("orders", 0, "lines", 1, "id")
    assert restored.completed_nodes == ("find",)

    minimal = WorkflowPlanCheckpoint.from_bytes(
        b'{"run_id":"m","workflow_name":"orders","plan":{"name":"orders","steps":[{"id":"find","action":"lookup"}]}}'
    )
    assert minimal == WorkflowPlanCheckpoint(
        run_id="m",
        workflow_name="orders",
        plan=WorkflowPlan(name="orders", steps=(WorkflowPlanStep(id="find", action="lookup"),)),
    )

    document = decode_json(encoded)
    document["plan"]["steps"][0]["retries"] = 3
    with pytest.raises(msgspec.ValidationError, match="retries"):
        WorkflowPlanCheckpoint.from_bytes(encode_json_bytes(document))
    with pytest.raises(msgspec.DecodeError):
        WorkflowPlanCheckpoint.from_bytes(encoded[:-1])


def test_plan_tree_checkpoint_bytes_are_stable() -> None:
    tree = PlanTree(root_goal="Ship the order")
    tree.add_step("collect", "Collect items", metadata={"priority": 1})
    tree.add_step("pack", depends_on=("collect",), assigned_agent="packer")
    tree.mark_completed("collect", output={"items": ["a", "b"]})

    encoded = tree.to_checkpoint_bytes()
    assert decode_json(encoded) == {
        "rootId": "root",
        "nodes": [
            {
                "id": "root",
                "title": "Ship the order",
                "description": "",
                "parent_id": None,
                "depends_on": [],
                "assigned_agent": None,
                "status": "running",
                "output": None,
                "children": ["collect", "pack"],
                "metadata": {},
            },
            {
                "id": "collect",
                "title": "Collect items",
                "description": "",
                "parent_id": "root",
                "depends_on": [],
                "assigned_agent": None,
                "status": "completed",
                "output": {"items": ["a", "b"]},
                "children": [],
                "metadata": {"priority": 1},
            },
            {
                "id": "pack",
                "title": "pack",
                "description": "",
                "parent_id": "root",
                "depends_on": ["collect"],
                "assigned_agent": "packer",
                "status": "pending",
                "output": None,
                "children": [],
                "metadata": {},
            },
        ],
    }

    restored = PlanTree.from_checkpoint_bytes(encoded)
    assert restored.root_id == tree.root_id
    assert restored.list_nodes() == tree.list_nodes()
    assert restored.to_checkpoint_bytes() == encoded
    assert [node.id for node in restored.ready_nodes()] == ["pack"]

    defaulted = PlanTree.from_checkpoint_bytes(b'{"nodes":[{"id":"only","title":"Only"}]}')
    assert defaulted.root_id == "root"
    assert defaulted.list_nodes() == [PlanNode(id="only", title="Only")]
    assert PlanTree.from_checkpoint_bytes(b"{}").list_nodes() == []


def fan_out_plan(
    name: str, size: int, tool: Tool, *, side_effecting: bool = False
) -> tuple[WorkflowPlan, dict[str, WorkflowAction]]:
    """Build `size` independent steps that all call `tool` with their own index."""
    steps = tuple(
        WorkflowPlanStep(id=f"p{index:02d}", action="work", arguments={"value": index}) for index in range(size)
    )
    actions = {"work": WorkflowAction(tool=tool, version="1", side_effecting=side_effecting)}
    return WorkflowPlan(name=name, steps=steps), actions


@pytest.mark.anyio
async def test_ready_steps_dispatch_concurrently(owner: AgentContext) -> None:
    events: list[tuple[str, int]] = []
    all_entered = anyio.Event()

    async def work(value: int) -> int:
        events.append(("enter", value))
        if len(events) == 10:
            all_entered.set()
        await all_entered.wait()
        events.append(("exit", value))
        return value

    plan, actions = fan_out_plan("parallel", 10, Tool(work))
    with anyio.fail_after(2.0):
        result = await WorkflowEngine().run_plan(
            plan, actions=actions, store=MemoryWorkflowCheckpointStore(), context=owner, run_id="parallel"
        )
    assert result.status == "completed"
    assert result.node_outputs == {f"p{index:02d}": index for index in range(10)}
    assert [kind for kind, _ in events[:10]] == ["enter"] * 10


@pytest.mark.anyio
async def test_ready_steps_share_one_reservation_write(owner: AgentContext) -> None:
    async def work(value: int) -> int:
        await anyio.sleep(0)
        return value

    plan, actions = fan_out_plan("batched", 10, Tool(work))
    store = CountingStore()
    result = await WorkflowEngine().run_plan(plan, actions=actions, store=store, context=owner, run_id="batched")
    assert result.status == "completed"
    assert store.loads == 0
    assert store.swaps == 12
    reserved = decode_json(store.states[1])["reservations"]
    assert sorted(reserved) == [f"p{index:02d}" for index in range(10)]
    assert {record["status"] for record in reserved.values()} == {"running"}


@pytest.mark.anyio
async def test_round_size_is_capped_and_leases_start_at_reservation(owner: AgentContext) -> None:
    release = anyio.Event()
    active: list[int] = []
    peak = 0

    async def work(value: int) -> int:
        nonlocal peak
        active.append(value)
        peak = max(peak, len(active))
        await release.wait()
        active.remove(value)
        return value

    plan, actions = fan_out_plan("capped", 5, Tool(work))
    store = MemoryWorkflowCheckpointStore()
    results: list[WorkflowPlanCheckpoint] = []

    async def execute() -> None:
        engine = WorkflowEngine(max_concurrent_steps=2)
        results.append(await engine.run_plan(plan, actions=actions, store=store, context=owner, run_id="capped"))

    async with anyio.create_task_group() as group:
        group.start_soon(execute)
        with anyio.fail_after(2):
            while len(active) < 2:
                await anyio.sleep(0.001)
        stored = await store.load("orders:alice", "capped")
        assert stored is not None
        running = WorkflowPlanCheckpoint.from_stored(stored)
        assert sorted(running.reservations) == ["p00", "p01"]
        for reservation in running.reservations.values():
            assert reservation.status == "running"
            assert reservation.lease_expires_at is not None
            assert not workflow_plan._dispatch_lease_expired(reservation)
        release.set()

    assert peak == 2
    assert results[0].status == "completed"
    assert results[0].node_outputs == {f"p{index:02d}": index for index in range(5)}


@pytest.mark.anyio
async def test_diamond_plan_runs_fan_out_in_parallel_and_joins(owner: AgentContext) -> None:
    order: list[str] = []
    left_entered, right_entered = anyio.Event(), anyio.Event()

    async def left(seed: int) -> int:
        order.append("left")
        left_entered.set()
        with anyio.fail_after(2):
            await right_entered.wait()
        return seed + 1

    async def right(seed: int) -> int:
        order.append("right")
        right_entered.set()
        with anyio.fail_after(2):
            await left_entered.wait()
        return seed * 10

    def start() -> int:
        order.append("start")
        return 4

    def join(a: int, b: int) -> int:
        order.append("join")
        return a + b

    functions: dict[str, Callable[..., Any]] = {"start": start, "left": left, "right": right, "join": join}
    actions = {
        name: WorkflowAction(tool=Tool(function), version="1", side_effecting=False)
        for name, function in functions.items()
    }
    plan = WorkflowPlan(
        name="diamond",
        steps=(
            WorkflowPlanStep(id="a", action="start"),
            WorkflowPlanStep(
                id="b", action="left", depends_on=("a",), bindings={"seed": WorkflowOutputBinding(step_id="a")}
            ),
            WorkflowPlanStep(
                id="c", action="right", depends_on=("a",), bindings={"seed": WorkflowOutputBinding(step_id="a")}
            ),
            WorkflowPlanStep(
                id="d",
                action="join",
                depends_on=("b", "c"),
                bindings={"a": WorkflowOutputBinding(step_id="b"), "b": WorkflowOutputBinding(step_id="c")},
            ),
        ),
    )
    result = await WorkflowEngine().run_plan(
        plan, actions=actions, store=MemoryWorkflowCheckpointStore(), context=owner, run_id="diamond"
    )
    assert result.status == "completed"
    assert order[0] == "start" and order[-1] == "join"
    assert sorted(order[1:3]) == ["left", "right"]
    assert result.node_outputs == {"a": 4, "b": 5, "c": 40, "d": 45}


@pytest.mark.anyio
async def test_failed_sibling_does_not_stop_parallel_steps(owner: AgentContext) -> None:
    async def work(value: int) -> int:
        await anyio.sleep(0.01)
        if value == 1:
            raise RuntimeError("Broken step")
        return value

    plan, actions = fan_out_plan("siblings", 3, Tool(work))
    plan = msgspec.structs.replace(
        plan,
        steps=(*plan.steps, WorkflowPlanStep(id="after", action="work", depends_on=("p01",), arguments={"value": 9})),
    )
    result = await WorkflowEngine().run_plan(
        plan, actions=actions, store=MemoryWorkflowCheckpointStore(), context=owner, run_id="siblings"
    )
    assert result.status == "failed"
    assert result.failed_nodes == ("p01",)
    assert result.node_outputs == {"p00": 0, "p02": 2}
    assert result.skipped_nodes == ("after",)
    assert result.errors == {"p01": "RuntimeError"}


@pytest.mark.anyio
async def test_approval_step_does_not_block_ready_siblings(owner: AgentContext) -> None:
    gated_calls: list[int] = []

    def gated(value: int) -> int:
        gated_calls.append(value)
        return value

    actions = {
        "free": WorkflowAction(tool=Tool(lambda value: value), version="1", side_effecting=False),
        "gated": WorkflowAction(tool=Tool(gated, requires_confirmation=True), version="1", side_effecting=False),
    }
    plan = WorkflowPlan(
        name="mixed",
        steps=(
            WorkflowPlanStep(id="first", action="free", arguments={"value": 1}),
            WorkflowPlanStep(id="held", action="gated", arguments={"value": 2}),
            WorkflowPlanStep(id="second", action="free", arguments={"value": 3}),
        ),
    )
    store = CountingStore()
    result = await WorkflowEngine().run_plan(
        plan, actions=actions, store=store, context=owner, confirmation_gate=AsyncConfirmationGate(), run_id="mixed"
    )
    assert result.status == "approval_required"
    assert result.node_outputs == {"first": 1, "second": 3}
    assert result.reservations["held"].status == "approval_required"
    assert gated_calls == []
    assert store.swaps == 4


@pytest.mark.anyio
async def test_cancellation_marks_every_running_sibling(owner: AgentContext) -> None:
    entered: list[int] = []

    async def submit(value: int) -> None:
        entered.append(value)
        await anyio.sleep_forever()

    plan, actions = fan_out_plan("cancelled", 2, Tool(submit), side_effecting=True)
    store = MemoryWorkflowCheckpointStore()
    gate = AsyncConfirmationGate()
    engine = WorkflowEngine()
    pending = await engine.run_plan(
        plan, actions=actions, store=store, context=owner, confirmation_gate=gate, run_id="cancelled"
    )
    assert pending.status == "approval_required"
    for reservation in pending.reservations.values():
        assert reservation.confirmation_token is not None
        assert await gate.approve(reservation.confirmation_token, owner_id="orders:alice")

    async def dispatch() -> None:
        with pytest.raises(anyio.get_cancelled_exc_class()):
            await engine.resume_plan("cancelled", actions=actions, store=store, context=owner, confirmation_gate=gate)

    with anyio.fail_after(2):
        async with anyio.create_task_group() as group:
            group.start_soon(dispatch)
            while len(entered) < 2:
                await anyio.sleep(0.001)
            owner.cancellation_token.cancel()
    stored = await store.load("orders:alice", "cancelled")
    assert stored is not None
    checkpoint = WorkflowPlanCheckpoint.from_stored(stored)
    assert checkpoint.status == "reconciliation_required"
    assert {step_id: record.status for step_id, record in checkpoint.reservations.items()} == {
        "p00": "uncertain",
        "p01": "uncertain",
    }


@pytest.mark.anyio
async def test_prepare_error_surfaces_after_earlier_steps_finish(owner: AgentContext) -> None:
    plan, actions = fan_out_plan("versions", 2, Tool(lambda value: value))
    store = MemoryWorkflowCheckpointStore()
    checkpoint = WorkflowPlanCheckpoint(
        run_id="versions", workflow_name=plan.name, plan=plan, action_versions={"p00": "1", "p01": "0"}
    )
    assert await store.compare_and_swap("orders:alice", "versions", None, *checkpoint.to_stored())
    with pytest.raises(ValueError, match="changed version"):
        await WorkflowEngine().resume_plan("versions", actions=actions, store=store, context=owner)
    stored = await store.load("orders:alice", "versions")
    assert stored is not None
    finished = WorkflowPlanCheckpoint.from_stored(stored)
    assert finished.node_outputs == {"p00": 0}
    assert finished.reservations == {}


@pytest.mark.parametrize("limit", [0, -1])
def test_max_concurrent_steps_must_be_positive(limit: int) -> None:
    with pytest.raises(ValueError, match="max_concurrent_steps"):
        WorkflowEngine(max_concurrent_steps=limit)


@pytest.mark.anyio
async def test_plantree_decomposition_and_checkpoint() -> None:
    """Verify hierarchical task decomposition, readiness, and checkpoint round-trip."""
    tree = PlanTree(root_id="goal_project")
    root = PlanNode(id="goal_project", title="Build Web Application", description="Root goal")
    tree.add_node(root)

    subtask_db = PlanNode(id="task_db", title="Setup Database Schema")
    subtask_api = PlanNode(id="task_api", title="Implement REST Endpoints", depends_on=("task_db",))
    subtask_ui = PlanNode(id="task_ui", title="Implement Frontend Views", depends_on=("task_api",))

    tree.expand_subtasks("goal_project", (subtask_db, subtask_api, subtask_ui))

    ready = tree.ready_nodes()
    assert len(ready) == 1
    assert ready[0].id == "task_db"

    tree.mark_running("task_db")
    tree.mark_completed("task_db", output={"tables": ["users", "orders"]})

    ready2 = tree.ready_nodes()
    assert len(ready2) == 1
    assert ready2[0].id == "task_api"

    checkpoint_bytes = tree.to_checkpoint_bytes()
    restored_tree = PlanTree.from_checkpoint_bytes(checkpoint_bytes)
    assert restored_tree.root_id == "goal_project"
    restored_node = restored_tree.get_node("task_db")
    assert restored_node is not None
    assert restored_node.status == "completed"
    assert restored_node.output == {"tables": ["users", "orders"]}

    wf = tree.to_workflow()
    assert len(wf.nodes) >= 3
    assert len(wf.edges) == 2

    ergonomic = PlanTree(root_goal="Fulfill enterprise order")
    validate = ergonomic.add_step("validate-inventory", description="Verify warehouse stock")
    ship = ergonomic.add_step("create-shipment", description="Book carrier label", depends_on=(validate.id,))
    assert validate.parent_id == "root"
    assert ship.depends_on == ("validate-inventory",)
    assert [node.id for node in ergonomic.ready_nodes()] == ["validate-inventory"]

    ergonomic.mark_completed("validate-inventory", output={"ok": True})
    assert [node.id for node in ergonomic.ready_nodes()] == ["create-shipment"]

    ergonomic.mark_completed("create-shipment", output={"shipped": True})
    root_after = ergonomic.get_node("root")
    assert root_after is not None and root_after.status == "completed"
    assert ergonomic.ready_nodes() == []

    ergonomic_wf = ergonomic.to_workflow()
    assert set(ergonomic_wf.nodes) == {"validate-inventory", "create-shipment"}
    assert [(edge.source_name, edge.target_name) for edge in ergonomic_wf.edges] == [
        ("validate-inventory", "create-shipment")
    ]
    ergonomic_ctx = await WorkflowEngine().run(ergonomic_wf)
    assert ergonomic_ctx.get_output("validate-inventory") == "Executed validate-inventory"
    assert ergonomic_ctx.get_output("create-shipment") == "Executed create-shipment"

    declarative = Workflow(
        name="order-fulfillment",
        nodes=(
            FunctionNode(lambda ctx: {"ok": True}, name="validate"),
            FunctionNode(
                lambda ctx: {"shipped": ctx.get_output("validate")["ok"]},
                name="ship",
            ),
        ),
        edges=(Edge(source="validate", target="ship"),),
    )
    dec_ctx = await WorkflowEngine().run(declarative)
    assert dec_ctx.get_output("ship") == {"shipped": True}


@pytest.mark.anyio
async def test_shared_cache_approval_across_engines_and_lost_swap(owner: AgentContext) -> None:
    """Two engines sharing a CacheConfirmationStore consume a single approval once even after a lost CAS swap."""
    calls: list[str] = []

    async def execute_action(value: str) -> str:
        calls.append(value)
        return f"done:{value}"

    shared_cache = SyncCacheStore("memory://")
    gate_a = AsyncConfirmationGate(store=CacheConfirmationStore(shared_cache))
    gate_b = AsyncConfirmationGate(store=CacheConfirmationStore(shared_cache))
    engine_a = WorkflowEngine()
    engine_b = WorkflowEngine()
    store = CountingStore()
    actions = {"act": WorkflowAction(tool=Tool(execute_action, name="act"), version="1", side_effecting=True)}
    plan = WorkflowPlan(
        name="shared_approval",
        steps=(WorkflowPlanStep(id="step1", action="act", arguments={"value": "alpha"}),),
    )

    paused = await engine_a.run_plan(
        plan, actions=actions, store=store, context=owner, confirmation_gate=gate_a, run_id="shared-run"
    )
    assert paused.status == "approval_required"
    token = paused.reservations["step1"].confirmation_token
    assert token is not None
    assert await gate_b.approve(token, owner_id="orders:alice")

    store.lose_swap = 3
    completed = await engine_b.resume_plan(
        "shared-run", actions=actions, store=store, context=owner, confirmation_gate=gate_b
    )
    assert completed.status == "completed"
    assert completed.node_outputs == {"step1": "done:alpha"}
    assert calls == ["alpha"]
    assert store.loads >= 1

    ticket = await gate_a.get_ticket(token)
    assert ticket is not None
    assert ticket.status == "consumed"
    assert not await gate_a.consume_call_approval(
        token,
        tool_name="act",
        arguments={"value": "alpha"},
        owner_id="orders:alice",
        scope=("workflow", "shared-run", paused.reservations["step1"].idempotency_key),
    )
    shared_cache.close()


@pytest.mark.anyio
async def test_lost_swap_rejects_uncommitted_proposal_tickets(owner: AgentContext) -> None:
    """When a round fails to commit its reservation, proposed confirmation tickets are rejected via areject."""
    issued_tokens: list[str] = []

    class TrackingGate(AsyncConfirmationGate):
        async def request_confirmation(self, *args: Any, **kwargs: Any) -> Any:
            ticket = await super().request_confirmation(*args, **kwargs)
            issued_tokens.append(ticket.token)
            return ticket

    class ExhaustedCasStore(CountingStore):
        async def compare_and_swap(
            self,
            owner_id: str,
            run_id: str,
            expected_revision: int | None,
            state: bytes,
            outputs: Mapping[str, bytes] | None = None,
            plan: bytes | None = None,
            *,
            ttl_seconds: float | None = None,
        ) -> bool:
            if expected_revision is not None:
                self.swaps += 1
                return False
            return await super().compare_and_swap(
                owner_id,
                run_id,
                expected_revision,
                state,
                outputs,
                plan,
                ttl_seconds=ttl_seconds,
            )

    store = ExhaustedCasStore()
    gate = TrackingGate()
    actions = {"act": WorkflowAction(tool=Tool(lambda: "ok", name="act"), version="1", side_effecting=True)}
    plan = WorkflowPlan(name="reject_proposals", steps=(WorkflowPlanStep(id="step1", action="act"),))

    with pytest.raises(RuntimeError, match="compare_and_swap retry limit exceeded"):
        await WorkflowEngine().run_plan(
            plan, actions=actions, store=store, context=owner, confirmation_gate=gate, run_id="reject-run"
        )

    assert len(issued_tokens) == 17
    first_ticket = await gate.get_ticket(issued_tokens[0])
    last_ticket = await gate.get_ticket(issued_tokens[-1])
    assert first_ticket is not None and first_ticket.status == "rejected"
    assert last_ticket is not None and last_ticket.status == "rejected"

    retry_store = CountingStore()
    retry_store.lose_swap = 2
    retry_gate = TrackingGate()
    issued_tokens.clear()
    paused = await WorkflowEngine().run_plan(
        plan, actions=actions, store=retry_store, context=owner, confirmation_gate=retry_gate, run_id="retry-prop"
    )
    assert paused.status == "approval_required"
    assert len(issued_tokens) == 2
    rejected_ticket = await retry_gate.get_ticket(issued_tokens[0])
    active_ticket = await retry_gate.get_ticket(issued_tokens[1])
    assert rejected_ticket is not None and rejected_ticket.status == "rejected"
    assert active_ticket is not None and active_ticket.status == "pending"
    assert paused.reservations["step1"].confirmation_token == issued_tokens[1]


@pytest.mark.anyio
async def test_plantree_to_workflow_compiles_executors_and_rejects_invalid_graph() -> None:
    """PlanTree.to_workflow compiles leaf nodes/edges, preserves executor precedence, and validates deps."""
    single_tree = PlanTree(root_id="solo")
    single_tree.add_node(PlanNode(id="only", title="Only step", assigned_agent="helper"))
    single_wf = single_tree.to_workflow(agents={"helper": Agent(name="helper")})
    assert single_wf.name == "workflow_solo"
    assert list(single_wf.nodes) == ["only"]
    assert single_wf.edges == ()
    single_ctx = await WorkflowEngine().run(single_wf)
    assert single_ctx.get_output("only") == "Executed only with helper"

    dep_tree = PlanTree(root_id="custom")
    dep_tree.add_step("fetch", "Fetch")
    dep_tree.add_step("transform", "Transform", depends_on=("fetch",))
    exec_wf = dep_tree.to_workflow(
        agents={"unused": Agent(name="unused")},
        executors={
            "fetch": lambda ctx: {"rows": [1, 2]},
            "transform": lambda ctx: sum(ctx.get_output("fetch")["rows"]),
        },
    )
    assert set(exec_wf.nodes) == {"fetch", "transform"}
    assert [(edge.source_name, edge.target_name) for edge in exec_wf.edges] == [("fetch", "transform")]
    exec_ctx = await WorkflowEngine().run(exec_wf)
    assert exec_ctx.get_output("transform") == 3

    with pytest.raises(ValueError, match="No workflow executor registered"):
        dep_tree.to_workflow(executors={"fetch": lambda ctx: 1})

    bad_unknown = PlanTree(root_id="bad_unknown")
    bad_unknown.add_node(PlanNode(id="leaf", title="Leaf", depends_on=("missing",)))
    with pytest.raises(ValueError, match="unknown or non-leaf"):
        bad_unknown.to_workflow()

    bad_non_leaf = PlanTree(root_goal="Parent goal")
    bad_non_leaf.add_step("child", "Child")
    bad_non_leaf.add_node(PlanNode(id="late", title="Late", parent_id="root", depends_on=("root",)))
    with pytest.raises(ValueError, match="unknown or non-leaf"):
        bad_non_leaf.to_workflow()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("raw_response", "expect_valid"),
    [
        ('{"steps":[{"id":"find","action":"lookup"}]}', True),
        ('```json\n{"steps":[{"id":"find","action":"lookup"}]}\n```', True),
        ('```\n{"steps":[{"id":"find","action":"lookup"}]}\n```', True),
        ('Here is your plan:\n```json\n{"steps":[{"id":"find","action":"lookup"}]}\n```', False),
        ('{"steps":[{"id":"find","action":"lookup"}]}\nDone.', False),
        ('{"steps":[{"id":"find","action":"lookup"}],"extra":1}', False),
        ('{"steps":[{"id":"find","action":"lookup","unexpected":true}]}', False),
    ],
    ids=[
        "raw-json",
        "exact-json-fence",
        "exact-plain-fence",
        "prose-before-fence",
        "prose-after-json",
        "unknown-top-level-key",
        "invalid-step-field",
    ],
)
async def test_workflow_planner_structured_schema_prompt_and_validation(
    owner: AgentContext,
    raw_response: str,
    expect_valid: bool,
) -> None:
    """WorkflowPlanner includes WorkflowPlanDraft schema in prompt, copies schema safely, and parses strictly."""
    schema_copy = WorkflowPlanner.output_schema()
    assert schema_copy == WORKFLOW_PLAN_OUTPUT_SCHEMA
    assert WorkflowPlanDraft.__struct_config__.gc is True
    assert WorkflowPlanDraft.__struct_config__.forbid_unknown_fields is True
    schema_copy["title"] = "mutated"
    assert WorkflowPlanner.output_schema() == WORKFLOW_PLAN_OUTPUT_SCHEMA

    captured_requests: list[TurnRequest] = []

    class RecordingRuntime(AgentRuntime):
        async def run_turn(
            self,
            request: TurnRequest,
            context: AgentContext | None = None,
            **kwargs: Any,
        ) -> Any:
            captured_requests.append(request)
            return await super().run_turn(request, context=context, **kwargs)

    actions = {"lookup": WorkflowAction(tool=Tool(lambda: "ok"), version="1", side_effecting=False)}
    planner = WorkflowPlanner(
        RecordingRuntime(Agent(name="planner"), model_provider=PlanningModel(raw_response)),
        actions,
    )

    if expect_valid:
        plan = await planner.create_plan("Lookup order", name="orders", context=owner)
        assert plan.name == "orders"
        assert len(plan.steps) == 1
        assert plan.steps[0].id == "find"
    else:
        with pytest.raises(ValueError):
            await planner.create_plan("Lookup order", name="orders", context=owner)

    assert len(captured_requests) == 1
    assert "output_schema" in captured_requests[0].prompt
    assert "WorkflowPlanDraft" in captured_requests[0].prompt
    assert captured_requests[0].metadata == {}


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["create", "revise"])
async def test_workflow_planner_sets_native_generation_options(mode: str) -> None:
    """WorkflowPlanner passes native GenerationOptions without duplicating output_schema in TurnRequest metadata."""
    caller_metadata = {"trace_id": "plan-trace-1"}
    owner_context = AgentContext(
        identity=CallerIdentity(user_id="alice", tenant_id="orders"),
        metadata=dict(caller_metadata),
    )
    captured_requests: list[TurnRequest] = []
    captured_provider_contexts: list[AgentContext | None] = []

    class RecordingModel(PlanningModel):
        async def stream_chat(
            self,
            messages: Any,
            tools: Any,
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            captured_provider_contexts.append(context)
            async for delta in super().stream_chat(messages, tools, system_instruction, context=context):
                yield delta

    class RecordingRuntime(AgentRuntime):
        async def run_turn(
            self,
            request: TurnRequest,
            context: AgentContext | None = None,
            **kwargs: Any,
        ) -> Any:
            captured_requests.append(request)
            return await super().run_turn(request, context=context, **kwargs)

    actions = {"lookup": WorkflowAction(tool=Tool(lambda: "ok"), version="1", side_effecting=False)}
    model = RecordingModel('{"steps":[{"id":"find","action":"lookup"}]}')
    planner = WorkflowPlanner(RecordingRuntime(Agent(name="planner"), model_provider=model), actions)

    if mode == "create":
        plan = await planner.create_plan("Lookup order", name="orders", context=owner_context)
    else:
        initial = WorkflowPlan(name="orders", steps=(WorkflowPlanStep(id="seed", action="lookup"),))
        checkpoint = WorkflowPlanCheckpoint(
            run_id="order-run-1",
            workflow_name="orders",
            plan=initial,
            completed_nodes=("seed",),
        )
        plan = await planner.revise_plan("Revise order", checkpoint, context=owner_context)

    assert plan.name == "orders"
    assert len(captured_requests) == 1
    expected_options = GenerationOptions(output_schema=WORKFLOW_PLAN_OUTPUT_SCHEMA)
    assert captured_requests[0].generation_options == expected_options
    assert captured_requests[0].metadata == {}
    assert owner_context.metadata == caller_metadata
    assert len(captured_provider_contexts) == 1
    provider_ctx = captured_provider_contexts[0]
    assert provider_ctx is not None
    assert provider_ctx.metadata["trace_id"] == "plan-trace-1"
    assert provider_ctx.metadata[GENERATION_OPTIONS_CONTEXT_KEY] == expected_options
