"""Unit tests for Workflow DAG execution, LiveState deltas, and checkpoint resumption."""

import pytest

from vertebra.agent import (
    Workflow,
    WorkflowCheckpoint,
    WorkflowContext,
    WorkflowEngine,
    WorkflowLiveState,
)
from vertebra.framework.live import LiveStateRoom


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
