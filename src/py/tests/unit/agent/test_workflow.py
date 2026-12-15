"""Unit tests for Workflow DAG execution, LiveState deltas, and checkpoint resumption."""

from datetime import UTC, datetime
from enum import Enum
from typing import Any

import msgspec
import pytest

from vertebra.agent import (
    AgentContext,
    CallerIdentity,
    ConfirmationGate,
    Tool,
    Workflow,
    WorkflowAction,
    WorkflowCheckpoint,
    WorkflowContext,
    WorkflowEngine,
    WorkflowLiveState,
    WorkflowOutputBinding,
    WorkflowPlan,
    WorkflowPlanCheckpoint,
    WorkflowPlanStep,
    WorkflowReservation,
    WorkflowStep,
    WorkflowStepResult,
)
from vertebra.agent.workflow_store import MemoryWorkflowCheckpointStore
from vertebra.framework.realtime.live import LiveStateRoom


@pytest.mark.anyio
async def test_dynamic_workflow_waves_and_cycle_refusal() -> None:
    """Verify Workflow topological wave execution and cycle refusal."""
    cyclic_wf = Workflow(name="bad_cycle")
    cyclic_wf.add_step("stepA", lambda ctx: "A", depends_on=("stepB",))
    cyclic_wf.add_step("stepB", lambda ctx: "B", depends_on=("stepA",))

    with pytest.raises(RuntimeError, match="Cycle detected"):
        cyclic_wf.topological_waves()

    missing_wf = Workflow(name="missing_dep")
    missing_wf.add_step("stepX", lambda ctx: "X", depends_on=("nonexistent",))

    with pytest.raises(ValueError, match="Unknown dependency"):
        missing_wf.topological_waves()

    valid_wf = Workflow(name="data_pipeline")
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

    valid_wf.add_step("fetch", step_fetch)
    valid_wf.add_step("clean", step_clean, depends_on=("fetch",))
    valid_wf.add_step("validate", step_validate, depends_on=("fetch",))
    valid_wf.add_step("export", step_export, depends_on=("clean", "validate"))

    engine = WorkflowEngine()
    ctx = await engine.run(valid_wf)

    assert "fetch" in execution_order
    assert "clean" in execution_order
    assert "validate" in execution_order
    assert "export" in execution_order
    assert execution_order[0] == "fetch"
    assert execution_order[-1] == "export"
    assert ctx.get_output("export") == "Exported: 200"


@pytest.mark.anyio
async def test_workflow_live_state_delta_broadcasting() -> None:
    """Verify real-time Hybrid Logical Clock StateDeltaFrame broadcasting to LiveStateRoom."""
    live_state = WorkflowLiveState()
    room = LiveStateRoom(channel="workflow:stream", state=live_state)
    engine = WorkflowEngine(live_room=room)

    wf = Workflow(name="monitored_workflow")

    async def fast_step(ctx: WorkflowContext) -> str:
        return "done_fast"

    wf.add_step("step1", fast_step)
    ctx = await engine.run(wf)

    assert ctx.get_output("step1") == "done_fast"
    assert len(room.published_frames) > 0


def test_workflow_engine_store_ttl_default_and_explicit() -> None:
    """WorkflowEngine computes default store_ttl_seconds from run_timeout_seconds and watchdog_interval."""
    default_engine = WorkflowEngine()
    assert default_engine.store_ttl_seconds == 86_400
    long_engine = WorkflowEngine(run_timeout_seconds=90_000.5, watchdog_interval=1000.2)
    assert long_engine.store_ttl_seconds == 90_001 + 4_001
    explicit_engine = WorkflowEngine(store_ttl_seconds=120)
    assert explicit_engine.store_ttl_seconds == 120


@pytest.mark.anyio
@pytest.mark.parametrize("terminal_status", ["completed", "failed", "cancelled"])
async def test_workflow_engine_resume_skips_terminal_checkpoints(terminal_status: str) -> None:
    """Resuming a terminal WorkflowCheckpoint returns immediately without executing pending steps."""
    ran: list[str] = []
    wf = Workflow("demo")
    wf.add_step("step1", lambda ctx: ran.append("step1"))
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
        (WorkflowStepResult, True),
        (WorkflowCheckpoint, True),
        (WorkflowAction, True),
        (WorkflowPlanStep, True),
        (WorkflowPlan, True),
        (WorkflowPlanCheckpoint, True),
        (WorkflowStep, True),
        (WorkflowOutputBinding, False),
        (WorkflowReservation, False),
    ],
)
def test_workflow_struct_gc_configuration(struct_type: type[msgspec.Struct], expected_gc: bool) -> None:
    """Cyclic-capable workflow structs enable GC while strictly acyclic structs keep gc=False."""
    assert struct_type.__struct_config__.gc is expected_gc


@pytest.mark.anyio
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


@pytest.mark.anyio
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
    gate = ConfirmationGate()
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
    assert gate.approve(ticket_token, owner_id="acme:alice") is True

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
