"""Unit tests for Workflow DAG execution, LiveState deltas, and checkpoint resumption."""

import asyncio
from collections.abc import Mapping
from datetime import UTC, datetime
from enum import Enum
from typing import Any, cast

import msgspec
import pytest

from vertebra.agent import AgentContext, CallerIdentity, Tool, Workflow, WorkflowContext, WorkflowEngine
from vertebra.agent.confirmation import AsyncConfirmationGate
from vertebra.agent.workflow import (
    Edge,
    FunctionNode,
    WorkflowAction,
    WorkflowCheckpoint,
    WorkflowLiveState,
    WorkflowOutputBinding,
    WorkflowPlan,
    WorkflowPlanCheckpoint,
    WorkflowPlanStep,
    WorkflowReservation,
    _topology,
)
from vertebra.agent.workflow import engine as workflow_engine_mod
from vertebra.agent.workflow import graph as workflow_graph_mod
from vertebra.agent.workflow_store import MemoryWorkflowCheckpointStore, StoredCheckpoint
from vertebra.framework.realtime.live import LiveStateRoom
from vertebra.utils.concurrency import TaskGroup
from vertebra.utils.serializers import decode_json, encode_json_bytes


async def test_dynamic_workflow_waves_and_cycle_refusal() -> None:
    """Verify graph Workflow execution, unknown endpoint refusal, and unconditional cycle refusal."""
    with pytest.raises(ValueError, match="unconditional cycle"):
        Workflow(
            name="bad_cycle",
            edges=(Edge(source="stepB", target="stepA"), Edge(source="stepA", target="stepB")),
            nodes=(
                FunctionNode(lambda ctx: "A", name="stepA"),
                FunctionNode(lambda ctx: "B", name="stepB"),
            ),
        )

    with pytest.raises(ValueError, match="unknown source"):
        Workflow(
            name="missing_dep",
            edges=(Edge(source="nonexistent", target="stepX"),),
            nodes=(FunctionNode(lambda ctx: "X", name="stepX"),),
        )

    execution_order: list[str] = []

    async def step_fetch(ctx: WorkflowContext) -> int:
        execution_order.append("fetch")
        ctx.set("raw_data", 100)
        return 100

    async def step_clean(ctx: WorkflowContext) -> int:
        execution_order.append("clean")
        val = int(ctx.get("raw_data"))
        cleaned = val * 2
        ctx.set("cleaned_data", cleaned)
        return cleaned

    async def step_validate(ctx: WorkflowContext) -> bool:
        execution_order.append("validate")
        return True

    async def step_export(ctx: WorkflowContext) -> str:
        execution_order.append("export")
        return f"Exported: {ctx.get('cleaned_data')}"

    valid_wf = Workflow(
        name="data_pipeline",
        nodes=(
            FunctionNode(step_fetch, name="fetch"),
            FunctionNode(step_clean, name="clean"),
            FunctionNode(step_validate, name="validate"),
            FunctionNode(step_export, name="export"),
        ),
        edges=(
            Edge(source="fetch", target="clean"),
            Edge(source="fetch", target="validate"),
            Edge(source="clean", target="export"),
            Edge(source="validate", target="export"),
        ),
    )

    engine = WorkflowEngine()
    ctx = await engine.run(valid_wf)

    assert "fetch" in execution_order
    assert "clean" in execution_order
    assert "validate" in execution_order
    assert "export" in execution_order
    assert execution_order[0] == "fetch"
    assert execution_order[-1] == "export"
    assert ctx.get_output("export") == "Exported: 200"


async def test_workflow_live_state_delta_broadcasting() -> None:
    """Verify real-time Hybrid Logical Clock StateDeltaFrame broadcasting to LiveStateRoom."""
    live_state = WorkflowLiveState()
    room = LiveStateRoom(channel="workflow:stream", state=live_state)
    engine = WorkflowEngine(live_room=room)

    async def fast_step(ctx: WorkflowContext) -> str:
        return "done_fast"

    wf = Workflow(name="monitored_workflow", nodes=(FunctionNode(fast_step, name="step1"),))
    ctx = await engine.run(wf)

    assert ctx.get_output("step1") == "done_fast"
    assert len(room.published_frames) > 0


def test_workflow_engine_store_ttl_default_and_explicit() -> None:
    """WorkflowEngine computes default store_ttl_seconds from run_timeout_seconds with 24h minimum."""
    default_engine = WorkflowEngine()
    assert default_engine.store_ttl_seconds == 86_400
    long_engine = WorkflowEngine(run_timeout_seconds=90_000.5)
    assert long_engine.store_ttl_seconds == 90_001 + 3_600
    explicit_engine = WorkflowEngine(store_ttl_seconds=120)
    assert explicit_engine.store_ttl_seconds == 120
    with pytest.raises(TypeError):
        cast("Any", WorkflowEngine)(watchdog_interval=10.0)


@pytest.mark.parametrize("terminal_status", ["completed", "failed", "cancelled"])
async def test_workflow_engine_resume_skips_terminal_checkpoints(terminal_status: str) -> None:
    """Resuming a terminal WorkflowCheckpoint returns immediately without executing pending steps."""
    ran: list[str] = []
    wf = Workflow("demo", nodes=(FunctionNode(lambda ctx: ran.append("step1"), name="step1"),))
    checkpoint = WorkflowCheckpoint(run_id="r1", workflow_name="demo", status=terminal_status)
    engine = WorkflowEngine()
    ctx = await engine.resume_run(wf, checkpoint)
    assert ran == []
    assert ctx.run_id == "r1"


class _WorkflowOutcomeKind(Enum):
    READY = "ready"


class _WorkflowPayload(msgspec.Struct, frozen=True):
    kind: _WorkflowOutcomeKind
    recorded_at: datetime
    nested: dict[str, list[int]]


@pytest.mark.parametrize(
    ("struct_type", "expected_gc"),
    [
        (WorkflowCheckpoint, True),
        (WorkflowAction, True),
        (WorkflowPlanStep, True),
        (WorkflowPlan, True),
        (WorkflowPlanCheckpoint, True),
        (WorkflowOutputBinding, False),
        (WorkflowReservation, False),
    ],
)
def test_workflow_struct_gc_configuration(struct_type: type[msgspec.Struct], expected_gc: bool) -> None:
    """Cyclic-capable workflow structs enable GC while strictly acyclic structs keep gc=False."""
    assert struct_type.__struct_config__.gc is expected_gc


@pytest.mark.parametrize(
    ("output_factory", "expected"),
    [
        (
            lambda: _WorkflowPayload(
                kind=_WorkflowOutcomeKind.READY,
                recorded_at=datetime(2026, 4, 5, 6, 7, 8, tzinfo=UTC),
                nested={"values": [1, 2]},
            ),
            {
                "kind": "ready",
                "recorded_at": "2026-04-05T06:07:08Z",
                "nested": {"values": [1, 2]},
            },
        ),
        (
            lambda: datetime(2026, 4, 5, 6, 7, 8, tzinfo=UTC),
            "2026-04-05T06:07:08Z",
        ),
        (
            lambda: _WorkflowOutcomeKind.READY,
            "ready",
        ),
    ],
    ids=["struct", "datetime", "enum"],
)
async def test_workflow_plan_step_output_normalization_uses_json_builtins(
    output_factory: Any,
    expected: Any,
) -> None:
    """WorkflowEngine.run_plan normalizes step outputs into detached JSON-compatible builtins."""
    source_output = output_factory()

    async def produce() -> Any:
        return source_output

    store = MemoryWorkflowCheckpointStore()
    context = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    actions = {
        "produce": WorkflowAction(tool=Tool(produce, name="produce"), version="1", side_effecting=False),
    }
    plan = WorkflowPlan(
        name="normalize_outputs",
        steps=(WorkflowPlanStep(id="step1", action="produce"),),
    )

    checkpoint = await WorkflowEngine().run_plan(
        plan,
        actions=actions,
        store=store,
        context=context,
        run_id="run-normalize",
    )
    assert checkpoint.status == "completed"
    normalized = checkpoint.node_outputs["step1"]
    assert normalized == expected
    if isinstance(source_output, _WorkflowPayload):
        normalized["nested"]["values"].append(99)
        assert source_output.nested["values"] == [1, 2]


@pytest.mark.parametrize(
    ("recovery_factory", "expected"),
    [
        (
            lambda: _WorkflowPayload(
                kind=_WorkflowOutcomeKind.READY,
                recorded_at=datetime(2026, 4, 5, 6, 7, 8, tzinfo=UTC),
                nested={"items": [3, 4]},
            ),
            {
                "kind": "ready",
                "recorded_at": "2026-04-05T06:07:08Z",
                "nested": {"items": [3, 4]},
            },
        ),
        (
            lambda: datetime(2026, 4, 5, 6, 7, 8, tzinfo=UTC),
            "2026-04-05T06:07:08Z",
        ),
        (
            lambda: _WorkflowOutcomeKind.READY,
            "ready",
        ),
    ],
    ids=["struct", "datetime", "enum"],
)
async def test_workflow_reconcile_plan_normalizes_recovered_outputs(
    recovery_factory: Any,
    expected: Any,
) -> None:
    """Blocked-reservation recovery converts recovered outputs to detached JSON-compatible builtins."""

    async def unstable_submit() -> dict[str, Any]:
        raise RuntimeError("upstream timeout")

    store = MemoryWorkflowCheckpointStore()
    gate = AsyncConfirmationGate()
    context = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    actions = {
        "submit": WorkflowAction(tool=Tool(unstable_submit, name="submit"), version="1", side_effecting=True),
    }
    plan = WorkflowPlan(
        name="recover_outputs",
        steps=(WorkflowPlanStep(id="send", action="submit"),),
    )

    engine = WorkflowEngine()
    pending = await engine.run_plan(
        plan,
        actions=actions,
        store=store,
        context=context,
        confirmation_gate=gate,
        run_id="run-recover",
    )
    assert pending.status == "approval_required"
    ticket_token = pending.reservations["send"].confirmation_token
    assert ticket_token is not None
    assert await gate.approve(ticket_token, owner_id="acme:alice") is True

    blocked = await engine.resume_plan(
        "run-recover",
        actions=actions,
        store=store,
        context=context,
        confirmation_gate=gate,
    )
    assert blocked.status == "reconciliation_required"
    idempotency_key = blocked.reservations["send"].idempotency_key

    source_output = recovery_factory()
    recovered = await engine.reconcile_plan(
        "run-recover",
        "send",
        idempotency_key=idempotency_key,
        outcome="completed",
        output=source_output,
        store=store,
        context=context,
    )
    assert recovered.status == "completed"
    normalized = recovered.node_outputs["send"]
    assert normalized == expected
    if isinstance(source_output, _WorkflowPayload):
        normalized["nested"]["items"].append(99)
        assert source_output.nested["items"] == [3, 4]


class _FailingCasStore:
    """Checkpoint store wrapper that fails compare-and-swap updates after insert."""

    def __init__(self, *, fail_updates_remaining: int | None = None) -> None:
        self.inner = MemoryWorkflowCheckpointStore()
        self.fail_updates_remaining = fail_updates_remaining
        self.swap_attempts = 0
        self.pruned_ages: list[float] = []
        self.recorded_ttls: list[float | None] = []

    async def load(self, owner_id: str, run_id: str) -> StoredCheckpoint | None:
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
        self.swap_attempts += 1
        self.recorded_ttls.append(ttl_seconds)
        if expected_revision is not None and (self.fail_updates_remaining is None or self.fail_updates_remaining > 0):
            if self.fail_updates_remaining is not None:
                self.fail_updates_remaining -= 1
            return False
        return await self.inner.compare_and_swap(
            owner_id,
            run_id,
            expected_revision,
            state,
            outputs,
            plan,
            ttl_seconds=ttl_seconds,
        )

    async def prune_expired(self, *, max_age_seconds: float, now_ms: int | None = None) -> int:
        self.pruned_ages.append(max_age_seconds)
        return await self.inner.prune_expired(max_age_seconds=max_age_seconds, now_ms=now_ms)


class _BrokenPruneStore(MemoryWorkflowCheckpointStore):
    """Store whose best-effort prune_expired raises an error."""

    async def prune_expired(self, *, max_age_seconds: float, now_ms: int | None = None) -> int:
        raise OSError("prune unavailable")


@pytest.mark.parametrize("mode", ["run", "resume_run"])
async def test_workflow_engine_run_timeout_raises_for_imperative_runs(mode: str) -> None:
    """WorkflowEngine.run_timeout_seconds enforces an overall TimeoutError on run and resume_run."""

    async def slow_step(ctx: WorkflowContext) -> str:
        await asyncio.sleep(0.5)
        return "done"

    wf = Workflow("slow_imperative", nodes=(FunctionNode(slow_step, name="slow"),))
    engine = WorkflowEngine(run_timeout_seconds=0.05)

    with pytest.raises(TimeoutError):
        if mode == "run":
            await engine.run(wf)
        else:
            checkpoint = WorkflowCheckpoint(
                run_id="r-slow",
                workflow_name="slow_imperative",
                status="running",
                ready=("slow",),
            )
            await engine.resume_run(wf, checkpoint)


@pytest.mark.parametrize("mode", ["run_plan", "resume_plan"])
async def test_workflow_engine_run_timeout_raises_for_plan_runs(mode: str) -> None:
    """WorkflowEngine.run_timeout_seconds enforces TimeoutError on run_plan and resume_plan."""

    async def slow_action() -> str:
        await asyncio.sleep(0.5)
        return "done"

    store = MemoryWorkflowCheckpointStore()
    context = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    actions = {"slow": WorkflowAction(tool=Tool(slow_action, name="slow"), version="1", side_effecting=False)}
    plan = WorkflowPlan(name="slow_plan", steps=(WorkflowPlanStep(id="s1", action="slow"),))
    engine = WorkflowEngine(run_timeout_seconds=0.05)

    if mode == "run_plan":
        with pytest.raises(TimeoutError):
            await engine.run_plan(plan, actions=actions, store=store, context=context, run_id="plan-slow")
        return

    checkpoint = WorkflowPlanCheckpoint(
        run_id="plan-resume-slow",
        workflow_name=plan.name,
        plan=plan,
        action_versions={"s1": "1"},
    )
    assert await store.compare_and_swap("acme:alice", "plan-resume-slow", None, *checkpoint.to_stored())
    with pytest.raises(TimeoutError):
        await engine.resume_plan("plan-resume-slow", actions=actions, store=store, context=context)


async def test_workflow_engine_max_concurrent_steps_bounds_wave_parallelism() -> None:
    """WorkflowEngine.max_concurrent_steps caps concurrent node execution across ready roots."""
    active = 0
    peak_active = 0

    async def parallel_step(ctx: WorkflowContext) -> int:
        nonlocal active, peak_active
        active += 1
        peak_active = max(peak_active, active)
        await asyncio.sleep(0.02)
        active -= 1
        return peak_active

    wf = Workflow(
        "bounded_parallel",
        nodes=tuple(FunctionNode(parallel_step, name=f"s{idx}") for idx in range(6)),
    )

    ctx = await WorkflowEngine(max_concurrent_steps=2).run(wf)
    assert len(ctx.completed_nodes) == 6
    assert peak_active <= 2


async def test_workflow_engine_resume_run_rejects_mismatched_workflow_name() -> None:
    """WorkflowEngine.resume_run raises ValueError when checkpoint.workflow_name differs from workflow.name."""
    wf = Workflow("expected_workflow", nodes=(FunctionNode(lambda ctx: "ok", name="step1"),))
    checkpoint = WorkflowCheckpoint(run_id="r-mismatch", workflow_name="other_workflow", status="completed")

    with pytest.raises(ValueError, match="does not match workflow"):
        await WorkflowEngine().resume_run(wf, checkpoint)


@pytest.mark.parametrize("initial_state", ["active", "paused_approval"])
async def test_cancel_plan_transitions_to_cancelled_and_clears_approvals(initial_state: str) -> None:
    """cancel_plan marks active or paused plans cancelled, clears approval reservations, and stays idempotent."""
    entered = asyncio.Event()
    release = asyncio.Event()

    async def hold() -> str:
        entered.set()
        await release.wait()
        return "held"

    async def side_effect() -> str:
        return "sent"

    store = MemoryWorkflowCheckpointStore()
    gate = AsyncConfirmationGate()
    context = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    actions = {
        "hold": WorkflowAction(tool=Tool(hold, name="hold"), version="1", side_effecting=False),
        "send": WorkflowAction(tool=Tool(side_effect, name="send"), version="1", side_effecting=True),
    }
    engine = WorkflowEngine()

    if initial_state == "paused_approval":
        plan = WorkflowPlan(name="cancel_test", steps=(WorkflowPlanStep(id="send", action="send"),))
        paused = await engine.run_plan(
            plan, actions=actions, store=store, context=context, confirmation_gate=gate, run_id="run-cancel"
        )
        assert paused.status == "approval_required"
        assert "send" in paused.reservations

        cancelled = await engine.cancel_plan("run-cancel", store=store, context=context, reason="user cancelled")
        assert cancelled.status == "cancelled"
        assert cancelled.reservations == {}
        assert cancelled.context_state["cancellation_reason"] == "user cancelled"
    else:
        plan = WorkflowPlan(name="cancel_active", steps=(WorkflowPlanStep(id="hold", action="hold"),))
        results: list[WorkflowPlanCheckpoint] = []

        async def execute() -> None:
            results.append(
                await engine.run_plan(plan, actions=actions, store=store, context=context, run_id="run-active-cancel")
            )

        async with TaskGroup() as tg:
            tg.start_soon(execute)
            await entered.wait()
            cancelled = await engine.cancel_plan("run-active-cancel", store=store, context=context, reason="stopped")
            assert cancelled.status == "cancelled"
            assert "hold" in cancelled.reservations
            release.set()

        assert results[0].status == "cancelled"

    idempotent = await engine.cancel_plan(
        "run-cancel" if initial_state == "paused_approval" else "run-active-cancel",
        store=store,
        context=context,
        reason="ignored second reason",
    )
    assert idempotent.status == "cancelled"


@pytest.mark.parametrize("terminal_status", ["completed", "failed", "cancelled"])
async def test_revise_plan_rejects_terminal_plans(terminal_status: str) -> None:
    """revise_plan raises ValueError for completed, failed, and cancelled plans."""
    store = MemoryWorkflowCheckpointStore()
    context = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    actions = {"noop": WorkflowAction(tool=Tool(lambda: "ok", name="noop"), version="1", side_effecting=False)}
    plan = WorkflowPlan(name="terminal_plan", steps=(WorkflowPlanStep(id="s1", action="noop"),))
    revised_plan = WorkflowPlan(
        name="terminal_plan",
        steps=(WorkflowPlanStep(id="s1", action="noop"), WorkflowPlanStep(id="s2", action="noop")),
    )
    checkpoint = WorkflowPlanCheckpoint(
        run_id=f"run-{terminal_status}",
        workflow_name="terminal_plan",
        status=terminal_status,
        plan=plan,
        action_versions={"s1": "1"},
        completed_nodes=("s1",) if terminal_status == "completed" else (),
        failed_nodes=("s1",) if terminal_status == "failed" else (),
    )
    assert await store.compare_and_swap("acme:alice", checkpoint.run_id, None, *checkpoint.to_stored())

    engine = WorkflowEngine()
    preserved = await engine.cancel_plan(checkpoint.run_id, store=store, context=context)
    assert preserved.status == terminal_status

    with pytest.raises(ValueError, match="terminal status"):
        await engine.revise_plan(checkpoint.run_id, revised_plan, actions=actions, store=store, context=context)


async def test_cas_retry_exhaustion_raises_runtime_error() -> None:
    """Exhausting CAS retries in _PlanRun._commit and advance raises RuntimeError instead of looping forever."""
    store = _FailingCasStore()
    context = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    actions = {"noop": WorkflowAction(tool=Tool(lambda: "ok", name="noop"), version="1", side_effecting=False)}
    plan = WorkflowPlan(name="cas_fail", steps=(WorkflowPlanStep(id="s1", action="noop"),))
    engine = WorkflowEngine()

    with pytest.raises(RuntimeError, match="compare_and_swap retry limit exceeded"):
        await engine.run_plan(plan, actions=actions, store=store, context=context, run_id="run-cas-fail")

    assert store.swap_attempts == 18

    store.swap_attempts = 0
    with pytest.raises(RuntimeError, match="compare_and_swap retry limit exceeded"):
        await engine.cancel_plan("run-cas-fail", store=store, context=context)

    assert store.swap_attempts == 17


async def test_lost_cas_swap_preserves_approval_ticket_and_crash_recovery_handles_token() -> None:
    """Lost CAS swaps do not burn single-use tickets, and recovery handles recorded tokens idempotently."""
    calls: list[str] = []

    async def execute_action(value: str) -> str:
        calls.append(value)
        return f"ran:{value}"

    store = _FailingCasStore(fail_updates_remaining=0)
    gate = AsyncConfirmationGate()
    context = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    actions = {
        "act": WorkflowAction(tool=Tool(execute_action, name="act"), version="1", side_effecting=True),
    }
    plan = WorkflowPlan(
        name="safe_approval",
        steps=(WorkflowPlanStep(id="step1", action="act", arguments={"value": "first"}),),
    )
    engine = WorkflowEngine()

    paused = await engine.run_plan(
        plan, actions=actions, store=store, context=context, confirmation_gate=gate, run_id="run-cas-approval"
    )
    assert paused.status == "approval_required"
    ticket_token = paused.reservations["step1"].confirmation_token
    assert ticket_token is not None
    assert await gate.approve(ticket_token, owner_id="acme:alice")

    store.fail_updates_remaining = 2
    completed = await engine.resume_plan(
        "run-cas-approval", actions=actions, store=store, context=context, confirmation_gate=gate
    )
    assert completed.status == "completed"
    assert completed.node_outputs["step1"] == "ran:first"
    assert calls == ["first"]
    ticket = await gate.get_ticket(ticket_token)
    assert ticket is not None
    assert ticket.status == "consumed"

    crash_store = MemoryWorkflowCheckpointStore()
    crash_gate = AsyncConfirmationGate()
    crash_plan = WorkflowPlan(
        name="crash_approval",
        steps=(WorkflowPlanStep(id="step1", action="act", arguments={"value": "second"}),),
    )
    crash_paused = await engine.run_plan(
        crash_plan,
        actions=actions,
        store=crash_store,
        context=context,
        confirmation_gate=crash_gate,
        run_id="run-crash-approval",
    )
    crash_token = crash_paused.reservations["step1"].confirmation_token
    assert crash_token is not None
    assert await crash_gate.approve(crash_token, owner_id="acme:alice")
    crashed_checkpoint = msgspec.structs.replace(
        crash_paused,
        status="running",
        reservations={
            "step1": WorkflowReservation(
                idempotency_key=crash_paused.reservations["step1"].idempotency_key,
                status="running",
                attempt_id="crashed-before-consume",
                confirmation_token=crash_token,
                lease_expires_at=0.0,
            )
        },
    )
    assert await crash_store.compare_and_swap("acme:alice", "run-crash-approval", 2, *crashed_checkpoint.to_stored())

    needs_reconcile = await engine.resume_plan(
        "run-crash-approval", actions=actions, store=crash_store, context=context, confirmation_gate=crash_gate
    )
    assert needs_reconcile.status == "reconciliation_required"
    assert calls == ["first"]

    finalized = await engine.reconcile_plan(
        "run-crash-approval",
        "step1",
        idempotency_key=crash_paused.reservations["step1"].idempotency_key,
        outcome="completed",
        output="recovered-output",
        worker_stopped=True,
        store=crash_store,
        context=context,
    )
    assert finalized.status == "completed"
    assert finalized.node_outputs["step1"] == "recovered-output"
    assert calls == ["first"]


async def test_store_ttl_prunes_expired_best_effort() -> None:
    """WorkflowEngine calls store.prune_expired best-effort using store_ttl_seconds."""
    store = _FailingCasStore(fail_updates_remaining=0)
    context = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    actions = {"noop": WorkflowAction(tool=Tool(lambda: "ok", name="noop"), version="1", side_effecting=False)}
    plan = WorkflowPlan(name="ttl_plan", steps=(WorkflowPlanStep(id="s1", action="noop"),))
    engine = WorkflowEngine(store_ttl_seconds=45)

    done = await engine.run_plan(plan, actions=actions, store=store, context=context, run_id="run-ttl")
    assert done.status == "completed"
    assert store.pruned_ages == [45]

    resumed = await engine.resume_plan("run-ttl", actions=actions, store=store, context=context)
    assert resumed.status == "completed"
    assert store.pruned_ages == [45, 45]

    broken_store = _BrokenPruneStore()
    broken_done = await engine.run_plan(
        plan, actions=actions, store=broken_store, context=context, run_id="run-ttl-err"
    )
    assert broken_done.status == "completed"
    assert store.recorded_ttls == [45, 45, 45]


async def test_store_ttl_evicts_expired_runs_with_injected_clock() -> None:
    """Advancing an injected clock past store_ttl_seconds evicts expired runs while keeping fresh runs."""
    now = 100.0
    store = MemoryWorkflowCheckpointStore(clock=lambda: now)
    context = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    actions = {"noop": WorkflowAction(tool=Tool(lambda: "ok", name="noop"), version="1", side_effecting=False)}
    plan = WorkflowPlan(name="ttl_clock", steps=(WorkflowPlanStep(id="s1", action="noop"),))
    engine = WorkflowEngine(store_ttl_seconds=30)

    old_done = await engine.run_plan(plan, actions=actions, store=store, context=context, run_id="run-old")
    assert old_done.status == "completed"

    now = 120.0
    fresh_done = await engine.run_plan(plan, actions=actions, store=store, context=context, run_id="run-fresh")
    assert fresh_done.status == "completed"
    assert await store.load("acme:alice", "run-old") is not None

    now = 135.0
    resumed = await engine.resume_plan("run-fresh", actions=actions, store=store, context=context)
    assert resumed.status == "completed"
    assert await store.load("acme:alice", "run-old") is None
    assert await store.load("acme:alice", "run-fresh") is not None


async def test_cancel_plan_retains_uncertain_reservations_and_prevents_approval_revival() -> None:
    """cancel_plan keeps uncertain reservations, clears approval_required, and prevents revival on resume."""
    dispatched: list[str] = []

    def side_effect() -> str:
        dispatched.append("ran")
        return "ok"

    store = MemoryWorkflowCheckpointStore()
    gate = AsyncConfirmationGate()
    context = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    actions = {"send": WorkflowAction(tool=Tool(side_effect, name="send"), version="1", side_effecting=True)}
    plan = WorkflowPlan(
        name="mixed_cancel",
        steps=(
            WorkflowPlanStep(id="s_uncertain", action="send"),
            WorkflowPlanStep(id="s_approval", action="send"),
        ),
    )
    checkpoint = WorkflowPlanCheckpoint(
        run_id="run-mixed-cancel",
        workflow_name=plan.name,
        status="reconciliation_required",
        plan=plan,
        action_versions={"s_uncertain": "1", "s_approval": "1"},
        reservations={
            "s_uncertain": WorkflowReservation(idempotency_key="k1", status="uncertain", attempt_id="a1"),
            "s_approval": WorkflowReservation(
                idempotency_key="k2",
                status="approval_required",
                confirmation_token="tok-2",
            ),
        },
    )
    assert await store.compare_and_swap("acme:alice", "run-mixed-cancel", None, *checkpoint.to_stored())

    engine = WorkflowEngine()
    cancelled = await engine.cancel_plan("run-mixed-cancel", store=store, context=context, reason="abort")
    assert cancelled.status == "cancelled"
    assert list(cancelled.reservations) == ["s_uncertain"]
    assert cancelled.reservations["s_uncertain"].status == "uncertain"
    assert cancelled.context_state["cancellation_reason"] == "abort"

    resumed = await engine.resume_plan(
        "run-mixed-cancel", actions=actions, store=store, context=context, confirmation_gate=gate
    )
    assert resumed == cancelled
    assert dispatched == []


@pytest.mark.parametrize(
    ("case_kind", "expect_valid"),
    [
        ("whitespace", True),
        ("legacy_combined", True),
        ("duplicate_field", False),
        ("non_object_state", False),
        ("non_object_plan", False),
        ("strict_revision_type", False),
    ],
)
def test_workflow_plan_checkpoint_from_stored_handles_documents_and_rejects_ambiguity(
    case_kind: str,
    expect_valid: bool,
) -> None:
    """WorkflowPlanCheckpoint.from_stored decodes valid split/legacy documents and rejects conflicts or invalid JSON."""
    plan = WorkflowPlan(name="decode_plan", steps=(WorkflowPlanStep(id="s1", action="noop"),))
    checkpoint = WorkflowPlanCheckpoint(
        run_id="run-decode",
        workflow_name="decode_plan",
        status="completed",
        completed_nodes=("s1",),
        node_outputs={"s1": {"ok": True}},
        plan=plan,
        action_versions={"s1": "1"},
    )
    state_bytes, output_bytes, plan_bytes = checkpoint.to_stored()
    assert plan_bytes is not None

    if case_kind == "whitespace":
        stored = StoredCheckpoint(
            revision=1,
            state=b"  \n" + state_bytes + b" \t ",
            outputs=output_bytes,
            plan=b" \t" + plan_bytes + b"\n ",
        )
    elif case_kind == "legacy_combined":
        stored = StoredCheckpoint(
            revision=1,
            state=checkpoint.to_bytes(),
            outputs=output_bytes,
            plan=b"",
        )
    elif case_kind == "duplicate_field":
        stored = StoredCheckpoint(
            revision=1,
            state=encode_json_bytes({"run_id": "run-decode", "workflow_name": "decode_plan", "plan": plan}),
            outputs=output_bytes,
            plan=plan_bytes,
        )
    elif case_kind == "non_object_state":
        stored = StoredCheckpoint(revision=1, state=b"[]", outputs={}, plan=plan_bytes)
    elif case_kind == "non_object_plan":
        stored = StoredCheckpoint(revision=1, state=state_bytes, outputs={}, plan=b"[]")
    else:
        stored = StoredCheckpoint(
            revision=1,
            state=encode_json_bytes({"run_id": "run-decode", "workflow_name": "decode_plan", "revision": "1"}),
            outputs=output_bytes,
            plan=plan_bytes,
        )

    if expect_valid:
        decoded = WorkflowPlanCheckpoint.from_stored(stored)
        assert decoded == checkpoint
    else:
        with pytest.raises(msgspec.ValidationError):
            WorkflowPlanCheckpoint.from_stored(stored)


async def test_live_notification_publishes_node_errors() -> None:
    """_PlanRun._notify populates WorkflowLiveState.node_errors from checkpoint.errors."""

    async def fail_step() -> str:
        raise ValueError("boom")

    room = LiveStateRoom(channel="acme:alice/run-err", state=WorkflowLiveState())
    store = MemoryWorkflowCheckpointStore()
    context = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    actions = {"fail": WorkflowAction(tool=Tool(fail_step, name="fail"), version="1", side_effecting=False)}
    plan = WorkflowPlan(name="live_errors", steps=(WorkflowPlanStep(id="bad", action="fail"),))
    engine = WorkflowEngine(plan_live_room=lambda _owner_id, _run_id: room)

    failed = await engine.run_plan(plan, actions=actions, store=store, context=context, run_id="run-err")
    assert failed.status == "failed"
    assert failed.errors == {"bad": "dispatch:tool_failed:failed"}
    assert isinstance(room.state, WorkflowLiveState)
    assert room.state.node_errors == {"bad": "dispatch:tool_failed:failed"}
    assert room.state.failed_nodes == ["bad"]
    assert room.state.skipped_nodes == []


async def test_workflow_plan_validates_static_mixed_and_bound_arguments_before_dispatch() -> None:
    """Validate static literals at plan time and resolved bound values before invoking consumer tools."""
    from vertebra.agent.workflow._schema import compile_response_schema, validate_json_schema

    rich_schema: dict[str, Any] = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$defs": {
            "Mode": {"type": "string", "enum": ["fast", "safe"]},
        },
        "type": "object",
        "required": ["count", "mode", "tags", "email"],
        "additionalProperties": False,
        "properties": {
            "count": {"type": "integer", "minimum": 1, "maximum": 10},
            "mode": {"$ref": "#/$defs/Mode"},
            "tags": {"type": "array", "items": {"type": "string", "minLength": 2}, "minItems": 1, "uniqueItems": True},
            "email": {"type": "string", "format": "email", "pattern": r"^[^@]+@example\.test$"},
        },
    }
    compiled = compile_response_schema(rich_schema)
    assert compiled is not None
    validate_json_schema(
        {"count": 3, "mode": "fast", "tags": ["ab", "cd"], "email": "a@example.test"},
        compiled,
    )
    with pytest.raises(ValueError):
        validate_json_schema(
            {"count": True, "mode": "fast", "tags": ["ab"], "email": "a@example.test"},
            compiled,
        )
    with pytest.raises(ValueError):
        validate_json_schema(
            {"count": 3, "mode": "fast", "tags": ["ab", "ab"], "email": "a@example.test"},
            compiled,
        )

    called: list[dict[str, Any]] = []

    async def produce(bad: bool = False) -> dict[str, Any]:
        return {"count": True if bad else 4}

    async def consume(count: int, mode: str, tags: list[str], email: str) -> str:
        called.append({"count": count, "mode": mode, "tags": tags, "email": email})
        return f"{mode}:{count}"

    produce_tool = Tool(produce, name="produce")
    consume_tool = Tool(consume, name="consume")
    consume_tool.input_schema = rich_schema
    actions = {
        "produce": WorkflowAction(tool=produce_tool, version="1", side_effecting=False),
        "consume": WorkflowAction(tool=consume_tool, version="1", side_effecting=False),
    }
    ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))

    bad_literal_plan = WorkflowPlan(
        name="bad_literal",
        steps=(
            WorkflowPlanStep(id="p", action="produce"),
            WorkflowPlanStep(
                id="c",
                action="consume",
                depends_on=("p",),
                arguments={"mode": "invalid", "tags": ["ab"], "email": "a@example.test"},
                bindings={"count": WorkflowOutputBinding(step_id="p", path=("count",))},
            ),
        ),
    )
    with pytest.raises(ValueError, match="Workflow step 'c' has invalid action arguments") as literal_err:
        bad_literal_plan.validate(actions, ctx)
    assert "invalid" not in str(literal_err.value).lower().replace("invalid action arguments", "")

    bad_bound_plan = WorkflowPlan(
        name="bad_bound",
        steps=(
            WorkflowPlanStep(id="p", action="produce", arguments={"bad": True}),
            WorkflowPlanStep(
                id="c",
                action="consume",
                depends_on=("p",),
                arguments={"mode": "fast", "tags": ["ab"], "email": "a@example.test"},
                bindings={"count": WorkflowOutputBinding(step_id="p", path=("count",))},
            ),
        ),
    )
    engine = WorkflowEngine()
    with pytest.raises(ValueError, match="Workflow step 'c' has invalid action arguments"):
        await engine.run_plan(bad_bound_plan, actions=actions, store=MemoryWorkflowCheckpointStore(), context=ctx)
    assert called == []

    good_plan = WorkflowPlan(
        name="good_mixed",
        steps=(
            WorkflowPlanStep(id="p", action="produce", arguments={"bad": False}),
            WorkflowPlanStep(
                id="c",
                action="consume",
                depends_on=("p",),
                arguments={"mode": "safe", "tags": ["ok"], "email": "user@example.test"},
                bindings={"count": WorkflowOutputBinding(step_id="p", path=("count",))},
            ),
        ),
    )
    done = await engine.run_plan(good_plan, actions=actions, store=MemoryWorkflowCheckpointStore(), context=ctx)
    assert done.status == "completed"
    assert done.node_outputs["c"] == "safe:4"
    assert len(called) == 1


async def test_workflow_step_deadlines_and_sanitized_failure_codes(caplog: pytest.LogCaptureFixture) -> None:
    """Step timeout_seconds validates, round-trips, enforces deadline, and keeps private markers out of logs/state."""
    for bad_timeout in (True, False, 0, -1.0, float("nan"), float("inf")):
        with pytest.raises(ValueError):
            WorkflowPlanStep(id="s", action="a", timeout_seconds=bad_timeout)

    legacy_encoded = msgspec.json.encode({"id": "s1", "action": "a"})
    decoded_legacy = msgspec.json.decode(legacy_encoded, type=WorkflowPlanStep)
    assert decoded_legacy.timeout_seconds is None

    timed_step = WorkflowPlanStep(id="s2", action="a", timeout_seconds=1.5)
    assert msgspec.json.decode(msgspec.json.encode(timed_step), type=WorkflowPlanStep) == timed_step

    async def slow_tool() -> str:
        await asyncio.sleep(5.0)
        return "never"

    async def secret_fail_tool() -> str:
        raise RuntimeError("PRIVATE_SECRET_MARKER_999")

    room = LiveStateRoom(channel="acme:alice/run-sanitized", state=WorkflowLiveState())
    ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    actions = {
        "slow": WorkflowAction(
            tool=Tool(slow_tool, name="slow", timeout_seconds=10.0), version="1", side_effecting=False
        ),
        "boom": WorkflowAction(tool=Tool(secret_fail_tool, name="boom"), version="1", side_effecting=False),
    }
    engine = WorkflowEngine(plan_live_room=lambda _owner_id, _run_id: room)

    with caplog.at_level("DEBUG"):
        timeout_plan = WorkflowPlan(
            name="timeout_wf",
            steps=(WorkflowPlanStep(id="t1", action="slow", timeout_seconds=0.05),),
        )
        timed_out = await engine.run_plan(
            timeout_plan,
            actions=actions,
            store=MemoryWorkflowCheckpointStore(),
            context=ctx,
            run_id="run-timeout",
        )
        assert timed_out.status == "failed"
        assert timed_out.errors == {"t1": "dispatch:timeout:failed"}

        fail_plan = WorkflowPlan(
            name="secret_fail_wf",
            steps=(WorkflowPlanStep(id="f1", action="boom"),),
        )
        failed = await engine.run_plan(
            fail_plan,
            actions=actions,
            store=MemoryWorkflowCheckpointStore(),
            context=ctx,
            run_id="run-sanitized",
        )
        assert failed.status == "failed"
        assert failed.errors == {"f1": "dispatch:tool_failed:failed"}
        assert isinstance(room.state, WorkflowLiveState)
        assert room.state.node_errors == {"f1": "dispatch:tool_failed:failed"}

    assert "PRIVATE_SECRET_MARKER_999" not in caplog.text
    assert "PRIVATE_SECRET_MARKER_999" not in str(failed.errors)
    assert "PRIVATE_SECRET_MARKER_999" not in str(room.state.node_errors)


async def test_graph_workflow_live_state_broadcasts_failed_and_skipped_nodes() -> None:
    """WorkflowEngine._publish_live_state broadcasts failed_nodes and skipped_nodes."""
    from vertebra.agent.workflow import RouteResult

    room = LiveStateRoom(channel="live-fail-skip", state=WorkflowLiveState())

    async def start_node(ctx: WorkflowContext) -> RouteResult:
        return RouteResult(route="fail", output="go")

    async def skipped_branch(ctx: WorkflowContext) -> str:
        return "never"

    async def fail_branch(ctx: WorkflowContext) -> None:
        raise RuntimeError("boom")

    n0 = FunctionNode(start_node, name="start")
    n1 = FunctionNode(skipped_branch, name="skip_branch")
    n2 = FunctionNode(fail_branch, name="fail_branch")
    wf = Workflow(
        "fail_skip_wf",
        nodes=(n0, n1, n2),
        edges=[
            Edge(source="start", target="skip_branch", route="skip"),
            Edge(source="start", target="fail_branch", route="fail"),
        ],
    )
    engine = WorkflowEngine(live_room=room)
    result = await engine.run(wf, run_id="run-fs")
    assert result.status == "failed"
    assert isinstance(room.state, WorkflowLiveState)
    assert room.state.failed_nodes == ["fail_branch"]
    assert room.state.skipped_nodes == ["skip_branch"]


async def test_sqlspec_session_store_propagates_non_integrity_errors() -> None:
    """SQLSpecSessionStore._write_sql_session only swallows integrity/constraint errors on insert."""
    from vertebra.agent.agents import AgentMessage
    from vertebra.agent.sessions.sql import SQLSpecSessionStore

    select_calls = 0

    class _FailingDriver:
        async def select_one_or_none(self, sql: str, params: dict[str, Any]) -> None:
            nonlocal select_calls
            select_calls += 1

        async def execute(self, sql: str, params: dict[str, Any]) -> Any:
            raise RuntimeError("transient connection failure")

    store = SQLSpecSessionStore(cast("Any", _FailingDriver()))
    with pytest.raises(RuntimeError, match="transient connection failure"):
        await store.save("alice", "s1", [AgentMessage(role="user", content="hi")])
    assert select_calls == 1


@pytest.mark.parametrize("bad_value", [float("nan"), float("inf"), float("-inf")])
@pytest.mark.parametrize(
    "schema",
    [
        {"minimum": 0, "maximum": 10},
        {"exclusiveMinimum": 0},
        {"exclusiveMaximum": 10},
        {},
    ],
)
def test_validate_json_schema_rejects_non_finite_floats_without_type(
    bad_value: float,
    schema: dict[str, Any],
) -> None:
    """validate_json_schema rejects NaN and infinities even when schema omits 'type'."""
    from vertebra.agent.workflow._schema import validate_json_schema

    with pytest.raises(ValueError, match="finite"):
        validate_json_schema(bad_value, schema)


async def test_hundred_node_dag_zero_frame_key_json_decodes(monkeypatch: pytest.MonkeyPatch) -> None:
    """100-node DAG executes with zero frame-key JSON decodes and resumed snapshots rebuild latest_by_node."""
    decode_calls = 0

    def counting_decode(data: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal decode_calls
        decode_calls += 1
        return decode_json(data, *args, **kwargs)

    monkeypatch.setattr(workflow_engine_mod, "decode_json", counting_decode)
    monkeypatch.setattr(workflow_graph_mod, "decode_json", counting_decode)

    async def inc(ctx: WorkflowContext, val: int) -> int:
        return val + 1

    nodes = tuple(FunctionNode(inc, name=f"n{i}") for i in range(100))
    edges = tuple(Edge(source=f"n{i}", target=f"n{i + 1}") for i in range(99))
    wf = Workflow(name="dag_100", nodes=nodes, edges=edges)
    engine = WorkflowEngine()

    ctx = await engine.run(wf, input=0)
    assert ctx.status == "completed"
    assert ctx.last_output == 100
    assert decode_calls == 0

    checkpoint = engine.to_checkpoint(ctx)
    plain_frames = {k: dict(v) for k, v in checkpoint.frames.items()}
    rebuilt = WorkflowContext(
        run_id=checkpoint.run_id,
        workflow_name=checkpoint.workflow_name,
        frames=plain_frames,
    )
    assert ((), "n99") in rebuilt.latest_by_node
    latest = _topology.find_latest_node_frame(rebuilt.frames, (), "n99")
    assert latest is not None
    assert latest[0] == 1


def test_build_local_context_copy_on_write_branch_isolation() -> None:
    """Sibling local contexts snapshot parent containers and never bleed writes across branches."""
    parent = WorkflowContext(
        run_id="run-cow",
        workflow_name="wf-cow",
        state={"shared": 1},
        node_outputs={"start": "ok"},
        completed_nodes={"start"},
        active_routes={"start": ["branch_a", "branch_b"]},
    )
    branch_a = _topology.build_local_context(parent)
    branch_b = _topology.build_local_context(parent)

    assert type(branch_a.state) is dict
    assert type(branch_a.completed_nodes) is set
    assert branch_a.get("shared") == 1
    assert branch_b.get("shared") == 1
    assert "start" in branch_a.completed_nodes

    branch_a.set("only_a", True)
    branch_a.set("shared", 2)
    branch_a.completed_nodes.add("a_done")
    branch_a.active_routes["start"].append("extra")

    got_b = branch_b.active_routes.get("start")
    assert got_b is not None
    got_b.append("only_b")
    parent.state["after"] = 99
    parent.completed_nodes.add("parent_after")

    assert branch_a.active_routes["start"] == ["branch_a", "branch_b", "extra"]
    assert branch_b.active_routes["start"] == ["branch_a", "branch_b", "only_b"]
    assert parent.active_routes["start"] == ["branch_a", "branch_b"]
    assert parent.state == {"shared": 1, "after": 99}
    assert branch_b.state == {"shared": 1}
    assert "only_a" not in branch_b.state
    assert "a_done" not in parent.completed_nodes
    assert "a_done" not in branch_b.completed_nodes
    assert "parent_after" not in branch_a.completed_nodes


async def test_concurrent_live_room_runs_preserve_per_run_state() -> None:
    """Two concurrent runs sharing one live_room keep isolated per-run WorkflowLiveState snapshots."""
    room = LiveStateRoom(channel="workflow:concurrent", state=WorkflowLiveState())
    engine = WorkflowEngine(live_room=room)
    entered = asyncio.Event()
    release = asyncio.Event()
    seen: list[str] = []

    async def slow_step(ctx: WorkflowContext, tag: str) -> str:
        seen.append(tag)
        if len(seen) == 2:
            entered.set()
        await release.wait()
        return f"done:{tag}"

    wf = Workflow(name="concurrent_live", nodes=(FunctionNode(slow_step, name="step"),))

    async def release_when_ready() -> None:
        await entered.wait()
        release.set()

    res_a, res_b, _ = await asyncio.gather(
        engine.run(wf, input="A", run_id="run-a"),
        engine.run(wf, input="B", run_id="run-b"),
        release_when_ready(),
    )
    assert res_a.status == "completed"
    assert res_b.status == "completed"
    state_a = engine.live_state_for("run-a")
    state_b = engine.live_state_for("run-b")
    assert state_a is not None
    assert state_b is not None
    assert state_a is not state_b
    assert state_a.run_id == "run-a"
    assert state_b.run_id == "run-b"
    assert state_a.node_outputs == {"step": "done:A"}
    assert state_b.node_outputs == {"step": "done:B"}


def test_frame_store_order_popitem_ior_and_context_coercion() -> None:
    """_FrameStore keeps insertion order, updates indexes on popitem and |=, and WorkflowContext coerces frames."""
    store = workflow_graph_mod.FrameStore()
    k1 = '[[],"a",1,null]'
    k2 = '[[],"b",1,null]'
    k3 = '[[],"a",2,null]'
    store[k1] = {"status": "done"}
    store |= {k2: {"status": "running"}, k3: {"status": "done"}}

    assert [key for key, _parsed, _val in store.iter_path(())] == [k1, k2, k3]
    latest_a = store.latest_for_node((), "a")
    assert latest_a is not None
    assert latest_a[0] == 2

    popped_key, _ = store.popitem()
    assert popped_key == k3
    assert k3 not in store.parsed_keys
    assert [key for key, _parsed, _val in store.iter_path(())] == [k1, k2]
    reverted_a = store.latest_for_node((), "a")
    assert reverted_a is not None
    assert reverted_a[0] == 1

    ctx = WorkflowContext(run_id="r-coerce", workflow_name="wf-coerce")
    ctx.frames = {k1: {"status": "done"}}
    assert isinstance(ctx.frames, workflow_graph_mod.FrameStore)
    assert ctx.latest_by_node[((), "a")][1] == k1


def test_workflow_engine_max_live_states_lru_and_cross_loop() -> None:
    """WorkflowEngine evicts oldest live states past max_live_states and works across separate event loops."""
    with pytest.raises(ValueError, match="max_live_states"):
        WorkflowEngine(max_live_states=0)

    room = LiveStateRoom(channel="workflow:lru", state=WorkflowLiveState())
    engine = WorkflowEngine(live_room=room, max_live_states=2)

    async def echo(_ctx: WorkflowContext, val: str) -> str:
        return val

    wf = Workflow(name="lru_wf", nodes=(FunctionNode(echo, name="echo"),))

    ctx_r1 = asyncio.run(engine.run(wf, input="1", run_id="r1"))
    asyncio.run(engine.run(wf, input="2", run_id="r2"))
    assert engine.live_state_for("r1") is not None
    assert engine.live_state_for("r2") is not None

    asyncio.run(engine._publish_live_state(ctx_r1, revision=2))
    asyncio.run(engine.run(wf, input="3", run_id="r3"))
    assert engine.live_state_for("r2") is None
    assert engine.live_state_for("r1") is not None
    assert engine.live_state_for("r3") is not None


async def test_cancelled_run_cas_conflict_re_raises_cancelled_error() -> None:
    """A CAS conflict while committing cancellation cleanup never masks asyncio.CancelledError."""
    started = asyncio.Event()
    never_done = asyncio.Event()

    async def hang_step(ctx: WorkflowContext) -> str:
        started.set()
        await never_done.wait()
        return "never"

    class _ConflictOnCancelStore(MemoryWorkflowCheckpointStore):
        def __init__(self) -> None:
            super().__init__()
            self.fail_cas = False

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
            if self.fail_cas:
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

    store = _ConflictOnCancelStore()
    engine = WorkflowEngine(store=store)
    wf = Workflow(name="cancel_cas", nodes=(FunctionNode(hang_step, name="hang"),))
    caller_ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))

    task = asyncio.create_task(engine.run(wf, run_id="run-cancel-cas", context=caller_ctx))
    await started.wait()
    store.fail_cas = True
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_workflow_engine_adopts_room_state_and_assigns_run_id_under_lock() -> None:
    """Adopted room.state receives run_id while _workflow_lock is held and is not re-adopted by another run."""
    engine_ref: list[WorkflowEngine] = []
    observed: list[tuple[str, bool]] = []

    class _ObservedLiveState(WorkflowLiveState):
        def __setattr__(self, name: str, value: Any) -> None:
            if name == "run_id" and engine_ref:
                observed.append((str(value), engine_ref[0]._workflow_lock.locked()))
            super().__setattr__(name, value)

    initial = _ObservedLiveState()
    room = LiveStateRoom(channel="workflow:adopt", state=initial)
    engine = WorkflowEngine(live_room=room, max_live_states=1)
    engine_ref.append(engine)

    ctx_r1 = WorkflowContext(run_id="r1", workflow_name="adopt_wf")
    ctx_r2 = WorkflowContext(run_id="r2", workflow_name="adopt_wf")
    ctx_r3 = WorkflowContext(run_id="r3", workflow_name="adopt_wf")

    await engine._publish_live_state(ctx_r1, revision=1)
    assert engine.live_state_for("r1") is initial
    assert initial.run_id == "r1"
    assert observed == [("r1", True)]

    await engine._publish_live_state(ctx_r2, revision=1)
    assert engine.live_state_for("r1") is None
    assert engine.live_state_for("r2") is not initial

    room.state = initial
    await engine._publish_live_state(ctx_r3, revision=1)
    assert engine.live_state_for("r3") is not initial
    assert initial.run_id == "r1"

    room.state = initial
    await engine._publish_live_state(ctx_r1, revision=2)
    assert engine.live_state_for("r1") is initial
    assert observed == [("r1", True), ("r1", True)]
