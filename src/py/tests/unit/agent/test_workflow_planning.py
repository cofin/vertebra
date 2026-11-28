"""Public contracts for model-authored, durable agent workflows."""

from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import anyio
import msgspec
import pytest

from vertebra.agent import workflow as workflow_module
from vertebra.agent.agents import Agent
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.schema import Tool
from vertebra.agent.planning import WorkflowPlanner
from vertebra.agent.runtime import AgentRuntime, ConfirmationGate, ModelDelta
from vertebra.agent.workflow import (
    WorkflowAction,
    WorkflowEngine,
    WorkflowLiveState,
    WorkflowOutputBinding,
    WorkflowPlan,
    WorkflowPlanCheckpoint,
    WorkflowPlanStep,
    WorkflowReservation,
)
from vertebra.agent.workflow_store import MemoryWorkflowCheckpointStore, SQLiteWorkflowCheckpointStore
from vertebra.framework.live import LiveStateRoom


class PlanningModel:
    def __init__(self, text: str) -> None:
        self.text = text

    async def stream_chat(self, *args: Any, **kwargs: Any) -> AsyncIterator[ModelDelta]:
        yield ModelDelta(event_type="delta", text=self.text)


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
    gate = ConfirmationGate()
    engine = WorkflowEngine()
    pending = await engine.run_plan(
        plan, actions=actions, store=store, context=owner, confirmation_gate=gate, run_id="send"
    )
    assert pending.status == "approval_required"
    assert not keys
    ticket = pending.reservations["send"].confirmation_token
    assert ticket is not None
    assert gate.approve(ticket, owner_id="orders:alice")

    uncertain = await WorkflowEngine().resume_plan(
        "send", actions=actions, store=SQLiteWorkflowCheckpointStore(path), context=owner, confirmation_gate=gate
    )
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
            clock.setattr(workflow_module, "time", SimpleNamespace(time=lambda: expiration + 1))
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
    gate = ConfirmationGate()
    engine = WorkflowEngine()
    pending = await engine.run_plan(
        plan, actions=actions, store=store, context=owner, confirmation_gate=gate, run_id="cancel"
    )
    token = pending.reservations["submit"].confirmation_token
    assert token is not None and gate.approve(token, owner_id="orders:alice")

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
    checkpoint = WorkflowPlanCheckpoint.from_bytes(stored)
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
    assert await store.compare_and_swap("orders:alice", "crash", None, checkpoint.to_bytes())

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


@pytest.mark.anyio
async def test_other_gate_preserves_live_approval_in_shared_store(owner: AgentContext, tmp_path: Path) -> None:
    dispatched: list[str] = []

    def submit() -> None:
        dispatched.append("started")

    actions = {"submit": WorkflowAction(tool=Tool(submit), version="1")}
    plan = WorkflowPlan(name="send", steps=(WorkflowPlanStep(id="submit", action="submit"),))
    store = SQLiteWorkflowCheckpointStore(tmp_path / "shared.sqlite")
    issuing_gate, other_gate = ConfirmationGate(), ConfirmationGate()
    engine = WorkflowEngine()
    checkpoint = await engine.run_plan(
        plan, actions=actions, store=store, context=owner, confirmation_gate=issuing_gate, run_id="send"
    )
    token = checkpoint.reservations["submit"].confirmation_token
    assert token is not None and issuing_gate.approve(token, owner_id="orders:alice")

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
