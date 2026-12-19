"""Unit tests for the event-driven graph workflow scheduler, replay, retries, and interrupts."""

import contextlib
from typing import Any

import anyio
import pytest

from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.agent.workflow.graph import (
    DEFAULT_ROUTE,
    Edge,
    RequestInput,
    RetryConfig,
    RouteResult,
    Workflow,
    WorkflowCheckpoint,
    WorkflowContext,
)
from vertebra.agent.workflow.nodes import JoinNode, node
from vertebra.agent.workflow.plan import WorkflowEngine
from vertebra.agent.workflow.scheduler import drive, validate_json_schema
from vertebra.telemetry.otel import SpanExporter


def _checkpoint_from_ctx(ctx: WorkflowContext) -> WorkflowCheckpoint:
    return WorkflowCheckpoint(
        run_id=ctx.run_id,
        workflow_name=ctx.workflow_name,
        status=ctx.status,
        completed_nodes=tuple(sorted(ctx.completed_nodes)),
        failed_nodes=tuple(sorted(ctx.failed_nodes)),
        skipped_nodes=tuple(sorted(ctx.skipped_nodes)),
        node_outputs=dict(ctx.node_outputs),
        context_state=dict(ctx.state),
        pending_interrupts=tuple(ctx.pending_interrupts.values()),
        resume_inputs=dict(ctx.resume_inputs),
        node_errors=dict(ctx.node_errors),
        node_visits=dict(ctx.node_visits),
        active_routes={k: list(v) for k, v in ctx.active_routes.items()},
        replay_log=dict(ctx.replay_log),
        input=ctx.input,
        last_output=ctx.last_output,
        ready=ctx.ready,
        frames={k: dict(v) for k, v in ctx.frames.items()},
    )


def _ctx_from_checkpoint(checkpoint: WorkflowCheckpoint) -> WorkflowContext:
    return WorkflowContext(
        run_id=checkpoint.run_id,
        workflow_name=checkpoint.workflow_name,
        status="running",
        state=dict(checkpoint.context_state),
        node_outputs=dict(checkpoint.node_outputs),
        completed_nodes=set(checkpoint.completed_nodes),
        failed_nodes=set(checkpoint.failed_nodes),
        skipped_nodes=set(checkpoint.skipped_nodes),
        resume_inputs=dict(checkpoint.resume_inputs),
        pending_interrupts={item.interrupt_id: item for item in checkpoint.pending_interrupts},
        node_errors=dict(checkpoint.node_errors),
        node_visits=dict(checkpoint.node_visits),
        active_routes={k: list(v) for k, v in checkpoint.active_routes.items()},
        replay_log=dict(checkpoint.replay_log),
        input=checkpoint.input,
        last_output=checkpoint.last_output,
        ready=checkpoint.ready,
        frames=checkpoint.frames,
    )


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("selected_route", "expected_ran", "expected_skipped", "expected_join_output"),
    [
        ("fast", {"start", "slow_sibling", "router", "fast_a", "fast_b", "merge"}, {"other_a"}, {"fast_b": "b_ok"}),
        (
            "unknown",
            {"start", "slow_sibling", "router", "other_a", "merge"},
            {"fast_a", "fast_b"},
            {"other_a": "other_ok"},
        ),
    ],
    ids=["selected-fast-branch-skips-other", "unmatched-route-hits-default-and-skips-fast-chain"],
)
async def test_scheduler_diamond_skip_and_unblocked_sibling(
    selected_route: str,
    expected_ran: set[str],
    expected_skipped: set[str],
    expected_join_output: dict[str, str],
) -> None:
    """Fast branch and diamond JoinNode complete without waiting on an unrelated blocked sibling."""
    events: list[str] = []
    release_slow = anyio.Event()
    join_done = anyio.Event()

    @node
    async def start(ctx: WorkflowContext) -> str:
        events.append("start")
        return selected_route

    @node
    async def slow_sibling(ctx: WorkflowContext) -> str:
        await release_slow.wait()
        events.append("slow_sibling")
        return "slow_done"

    @node
    async def router(ctx: WorkflowContext, route_name: str) -> RouteResult:
        events.append("router")
        return RouteResult(route=route_name, output="payload")

    @node
    async def fast_a(ctx: WorkflowContext, payload: str) -> str:
        events.append("fast_a")
        return f"a:{payload}"

    @node
    async def fast_b(ctx: WorkflowContext, val: str) -> str:
        events.append("fast_b")
        return "b_ok"

    @node
    async def other_a(ctx: WorkflowContext, payload: str) -> str:
        events.append("other_a")
        return "other_ok"

    async def reduce_join(arrivals: Any, ctx: WorkflowContext) -> dict[str, Any]:
        events.append("merge")
        join_done.set()
        release_slow.set()
        return dict(arrivals)

    merge = JoinNode("merge", mode="all", reducer=reduce_join)

    wf = Workflow(
        "diamond_skip",
        (
            Edge(source=start, target=slow_sibling),
            Edge(source=start, target=router),
            Edge(source=router, target=fast_a, route="fast"),
            Edge(source=fast_a, target=fast_b),
            Edge(source=fast_b, target=merge),
            Edge(source=router, target=other_a, route=DEFAULT_ROUTE),
            Edge(source=other_a, target=merge),
        ),
    )

    commits: list[tuple[str, tuple[str, ...]]] = []

    async def record_commit(ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
        commits.append((ctx.status, changed))

    ctx = WorkflowContext("run-diamond", wf.name)
    await drive(WorkflowEngine(), wf, ctx, commit=record_commit)

    assert join_done.is_set()
    assert ctx.status == "completed"
    assert ctx.completed_nodes == expected_ran
    assert ctx.skipped_nodes == expected_skipped
    assert ctx.node_outputs["merge"] == expected_join_output
    assert events.index("merge") < events.index("slow_sibling")
    assert commits[-1][0] == "completed"


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("trigger_all_unreachable", "expected_status", "expected_join_ran"),
    [
        (False, "completed", True),
        (True, "completed", False),
    ],
    ids=["any-join-fires-on-first-arrival", "any-join-skips-when-all-unreachable"],
)
async def test_scheduler_join_any_semantics(
    trigger_all_unreachable: bool,
    expected_status: str,
    expected_join_ran: bool,
) -> None:
    """JoinNode(mode='any') fires once on first arrival or skips when all incoming edges are unreachable."""
    join_calls = 0
    release_branch_b = anyio.Event()

    @node
    async def gate(ctx: WorkflowContext) -> RouteResult:
        if trigger_all_unreachable:
            return RouteResult(route="skip_all", output=None)
        return RouteResult(route="go", output="seed")

    @node
    async def branch_a(ctx: WorkflowContext, val: str) -> str:
        return f"fast:{val}"

    @node
    async def branch_b(ctx: WorkflowContext, val: str) -> str:
        await release_branch_b.wait()
        return f"slow:{val}"

    @node
    async def sink(ctx: WorkflowContext, val: str) -> str:
        release_branch_b.set()
        return val

    def count_join(arrivals: Any, ctx: WorkflowContext) -> dict[str, Any]:
        nonlocal join_calls
        join_calls += 1
        return dict(arrivals)

    join_any = JoinNode("join_any", mode="any", reducer=count_join)

    wf = Workflow(
        "join_any_wf",
        (
            Edge(source=gate, target=branch_a, route="go"),
            Edge(source=gate, target=branch_b, route="go"),
            Edge(source=branch_a, target=join_any),
            Edge(source=branch_b, target=join_any),
            Edge(source=join_any, target=sink, route=None),
        ),
    )

    async def noop_commit(ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
        return None

    ctx = WorkflowContext("run-any", wf.name)
    await drive(WorkflowEngine(), wf, ctx, commit=noop_commit)

    assert ctx.status == expected_status
    if expected_join_ran:
        assert join_calls == 1
        assert ctx.node_outputs["join_any"] == {"branch_a": "fast:seed"}
    else:
        assert join_calls == 0
        assert "join_any" in ctx.skipped_nodes
        assert "sink" in ctx.skipped_nodes


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("max_node_visits", "expected_status", "expected_join_history"),
    [
        (10, "completed", [{"left": "iter1:L"}, {"right": "iter2:R"}]),
        (2, "failed", [{"left": "iter1:L"}, {"right": "iter2:R"}]),
    ],
    ids=["loop-resets-arrivals-and-exits", "loop-exceeding-visit-cap-fails"],
)
async def test_scheduler_routed_loop_arrival_reset_and_visit_cap(
    max_node_visits: int,
    expected_status: str,
    expected_join_history: list[dict[str, str]],
) -> None:
    """Routed loops clear JoinNode arrival buffers per iteration and enforce max_node_visits."""
    join_history: list[dict[str, str]] = []
    loop_count = 0

    @node
    async def init(ctx: WorkflowContext) -> str:
        return "start"

    @node
    async def loop_head(ctx: WorkflowContext, inp: str) -> RouteResult:
        nonlocal loop_count
        loop_count += 1
        route = "left" if loop_count == 1 else "right"
        return RouteResult(route=route, output=f"iter{loop_count}")

    @node
    async def left(ctx: WorkflowContext, tag: str) -> str:
        return f"{tag}:L"

    @node
    async def right(ctx: WorkflowContext, tag: str) -> str:
        return f"{tag}:R"

    def record_join(arrivals: Any, ctx: WorkflowContext) -> dict[str, str]:
        snapshot = dict(arrivals)
        join_history.append(snapshot)
        return snapshot

    join_loop = JoinNode("join_loop", mode="all", reducer=record_join)

    @node
    async def check(ctx: WorkflowContext, merged: dict[str, str]) -> RouteResult:
        if loop_count < 2 or max_node_visits == 2:
            return RouteResult(route="retry", output="again")
        return RouteResult(route="done", output=merged)

    @node
    async def done(ctx: WorkflowContext, final: dict[str, str]) -> dict[str, str]:
        return final

    wf = Workflow(
        "routed_loop",
        (
            Edge(source=init, target=loop_head),
            Edge(source=loop_head, target=left, route="left"),
            Edge(source=loop_head, target=right, route="right"),
            Edge(source=left, target=join_loop),
            Edge(source=right, target=join_loop),
            Edge(source=join_loop, target=check),
            Edge(source=check, target=loop_head, route="retry"),
            Edge(source=check, target=done, route="done"),
        ),
        max_node_visits=max_node_visits,
    )

    async def noop_commit(ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
        return None

    ctx = WorkflowContext("run-loop", wf.name)
    await drive(WorkflowEngine(), wf, ctx, commit=noop_commit)

    assert ctx.status == expected_status
    assert join_history == expected_join_history
    if expected_status == "completed":
        assert ctx.node_outputs["done"] == {"right": "iter2:R"}
        assert ctx.node_visits["loop_head"] == 2
    else:
        assert "loop_head" in ctx.failed_nodes
        assert "max_node_visits" in ctx.node_errors["loop_head"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("input_payload", "max_parallel_workers", "engine_limit", "expected_output", "expected_peak"),
    [
        ([5, 4, 3, 2, 1, 0], 2, 16, [10, 8, 6, 4, 2, 0], 2),
        ([1, 2, 3, 4, 5, 6], None, 2, [2, 4, 6, 8, 10, 12], 2),
        ([], 2, 16, [], 0),
        ("abc", 2, 16, "scalar:abc", 1),
    ],
    ids=["node-worker-limit-two", "engine-limit-two", "empty-sequence", "str-runs-once-not-fanned"],
)
async def test_scheduler_parallel_worker_bounds_and_order(
    input_payload: Any,
    max_parallel_workers: int | None,
    engine_limit: int,
    expected_output: Any,
    expected_peak: int,
) -> None:
    """parallel_worker=True bounds concurrent workers and preserves exact input ordering."""
    active = 0
    peak = 0

    @node(parallel_worker=True, max_parallel_workers=max_parallel_workers)
    async def map_node(ctx: WorkflowContext, item: Any) -> Any:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await anyio.sleep(0.01 if isinstance(item, int) else 0.0)
        active -= 1
        if isinstance(item, int):
            return item * 2
        return f"scalar:{item}"

    wf = Workflow("parallel_map", nodes=(map_node,))

    async def noop_commit(ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
        return None

    ctx = WorkflowContext("run-map", wf.name, input=input_payload)
    await drive(WorkflowEngine(max_concurrent_steps=engine_limit), wf, ctx, commit=noop_commit)

    assert ctx.status == "completed"
    assert ctx.node_outputs["map_node"] == expected_output
    assert peak <= expected_peak


@pytest.mark.anyio
async def test_scheduler_dynamic_run_node_guards_and_duplicate_id_rejection() -> None:
    """ctx.run_node rejects inactive calls, rerun_on_resume=False parents, and duplicate run_ids."""
    outside_ctx = WorkflowContext("outside", "wf")
    with pytest.raises(RuntimeError, match="outside an active WorkflowEngine"):
        await outside_ctx.run_node("child")

    @node
    async def helper(ctx: WorkflowContext, val: Any) -> Any:
        return val

    @node(rerun_on_resume=False)
    async def non_rerunnable(ctx: WorkflowContext) -> Any:
        return await ctx.run_node(helper, "x")

    wf_non_rerunnable = Workflow("guard_wf", nodes=(non_rerunnable,))

    async def noop_commit(ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
        return None

    ctx1 = WorkflowContext("run-g1", wf_non_rerunnable.name)
    await drive(WorkflowEngine(), wf_non_rerunnable, ctx1, commit=noop_commit)
    assert ctx1.status == "failed"
    assert "rerun_on_resume=True" in ctx1.node_errors["non_rerunnable"]

    @node(rerun_on_resume=True)
    async def duplicate_id_parent(ctx: WorkflowContext) -> Any:
        await ctx.run_node(helper, 1, run_id="same")
        return await ctx.run_node(helper, 2, run_id="same")

    wf_dup = Workflow("dup_id_wf", nodes=(duplicate_id_parent,))
    ctx2 = WorkflowContext("run-g2", wf_dup.name)
    await drive(WorkflowEngine(), wf_dup, ctx2, commit=noop_commit)
    assert ctx2.status == "failed"
    assert "Duplicate ctx.run_node run_id" in ctx2.node_errors["duplicate_id_parent"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("use_as_output", "use_sub_branch", "expected_parent_output", "expected_state_leaked"),
    [
        (True, True, "child_out", False),
        (False, False, None, True),
    ],
    ids=["use-as-output-with-sub-branch", "plain-none-without-sub-branch"],
)
async def test_scheduler_dynamic_run_node_replay_and_pause_resume(
    use_as_output: bool,
    use_sub_branch: bool,
    expected_parent_output: str | None,
    expected_state_leaked: bool,
) -> None:
    """Pause after child1 persists replay_log so resume replays child1 without re-invoking it."""
    child1_calls = 0
    child2_calls = 0

    @node
    async def child1(ctx: WorkflowContext, val: str) -> str:
        nonlocal child1_calls
        child1_calls += 1
        ctx.set("child1_wrote", True)
        return f"c1:{val}"

    @node
    async def child2(ctx: WorkflowContext, val: str) -> Any:
        nonlocal child2_calls
        child2_calls += 1
        return RequestInput(interrupt_id="ask_child2", message="Proceed?", response_schema=str)

    @node(rerun_on_resume=True)
    async def parent(ctx: WorkflowContext) -> Any:
        first = await ctx.run_node(child1, "seed", use_sub_branch=use_sub_branch)
        second = await ctx.run_node(child2, first, use_as_output=use_as_output)
        ctx.set("after_child2", second)
        return None if use_as_output else None

    wf = Workflow("replay_wf", nodes=(parent,))
    snapshots: list[WorkflowCheckpoint] = []

    async def recording_commit(ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
        snapshots.append(WorkflowCheckpoint.from_bytes(_checkpoint_from_ctx(ctx).to_bytes()))

    ctx = WorkflowContext("run-replay", wf.name)
    await drive(WorkflowEngine(), wf, ctx, commit=recording_commit)

    assert ctx.status == "paused"
    assert child1_calls == 1
    assert child2_calls == 1
    assert len(snapshots) >= 1
    paused_cp = snapshots[-1]
    assert paused_cp.status == "paused"
    assert len(paused_cp.replay_log) == 1
    assert len(paused_cp.pending_interrupts) == 1
    assert paused_cp.pending_interrupts[0].interrupt_id == "ask_child2"

    resumed_ctx = _ctx_from_checkpoint(paused_cp)
    resumed_ctx.pending_interrupts.pop("ask_child2", None)
    resumed_ctx.resume_inputs["ask_child2"] = "child_out"

    await drive(WorkflowEngine(), wf, resumed_ctx, commit=recording_commit)

    assert resumed_ctx.status == "completed"
    assert child1_calls == 1
    assert child2_calls == 1
    assert resumed_ctx.node_outputs["parent"] == expected_parent_output
    assert resumed_ctx.state.get("after_child2") == "child_out"
    assert ("child1_wrote" in resumed_ctx.state) is expected_state_leaked


@pytest.mark.anyio
async def test_scheduler_dynamic_run_node_recorded_failure_and_visit_cap() -> None:
    """Recorded dynamic failures re-raise as RuntimeError on replay and dynamic loops respect max_node_visits."""
    target_calls = 0

    @node
    async def flaky_child(ctx: WorkflowContext, fail_flag: bool) -> str:
        nonlocal target_calls
        target_calls += 1
        if fail_flag:
            raise ValueError("child exploded")
        return "ok"

    @node
    async def pause_child(ctx: WorkflowContext) -> RequestInput:
        return RequestInput(interrupt_id="p_after_err", message="continue?")

    @node(rerun_on_resume=True)
    async def caller(ctx: WorkflowContext) -> str:
        with contextlib.suppress(ValueError):
            await ctx.run_node(flaky_child, True)
        ans = await ctx.run_node(pause_child)
        return f"done:{ans}"

    wf = Workflow("err_replay", nodes=(caller,))
    saved: list[WorkflowCheckpoint] = []

    async def save_commit(ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
        saved.append(_checkpoint_from_ctx(ctx))

    ctx = WorkflowContext("run-err-rep", wf.name)
    await drive(WorkflowEngine(), wf, ctx, commit=save_commit)
    assert ctx.status == "paused"
    assert target_calls == 1

    resumed = _ctx_from_checkpoint(saved[-1])
    resumed.pending_interrupts.pop("p_after_err", None)
    resumed.resume_inputs["p_after_err"] = "yes"

    @node(name="caller", rerun_on_resume=True)
    async def caller_reraising(ctx: WorkflowContext) -> str:
        try:
            await ctx.run_node(flaky_child, True)
        except RuntimeError as exc:
            ans = await ctx.run_node(pause_child)
            return f"caught:{exc}:{ans}"
        return "unexpected"

    wf2 = Workflow("err_replay", nodes=(caller_reraising,))
    await drive(WorkflowEngine(), wf2, resumed, commit=save_commit)
    assert resumed.status == "completed"
    assert target_calls == 1
    assert resumed.node_outputs["caller"].startswith("caught:child exploded:yes")

    @node(rerun_on_resume=True)
    async def visit_hog(ctx: WorkflowContext) -> str:
        await ctx.run_node(flaky_child, False)
        await ctx.run_node(flaky_child, False)
        return str(await ctx.run_node(flaky_child, False))

    wf_cap = Workflow("dyn_cap", nodes=(visit_hog,), max_node_visits=2)
    cap_ctx = WorkflowContext("run-cap", wf_cap.name)
    await drive(WorkflowEngine(), wf_cap, cap_ctx, commit=save_commit)
    assert cap_ctx.status == "failed"
    assert "max_node_visits" in cap_ctx.node_errors["visit_hog"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("retry_cfg", "fail_count", "expected_status", "expected_attempts"),
    [
        (RetryConfig(max_attempts=3, initial_delay=0.001, max_delay=0.01), 2, "completed", 3),
        (
            RetryConfig(
                max_attempts=4,
                initial_delay=0.001,
                should_retry=lambda exc, attempt: attempt < 2,
                get_retry_delay=lambda exc, attempt: 0.0,
            ),
            3,
            "failed",
            2,
        ),
        (None, 1, "failed", 1),
    ],
    ids=["flaky-recovers-in-place", "should-retry-stops-early", "no-retry-runs-once"],
)
async def test_scheduler_retries_and_sibling_isolation(
    retry_cfg: RetryConfig | None,
    fail_count: int,
    expected_status: str,
    expected_attempts: int,
) -> None:
    """Retrying a flaky node runs in place without cancelling healthy sibling tasks."""
    flaky_attempts = 0
    sibling_finished = False

    @node(retry_config=retry_cfg)
    async def flaky_step(ctx: WorkflowContext) -> str:
        nonlocal flaky_attempts
        flaky_attempts += 1
        if flaky_attempts <= fail_count:
            raise ValueError(f"boom {flaky_attempts}")
        return "recovered"

    @node
    async def healthy_sibling(ctx: WorkflowContext) -> str:
        nonlocal sibling_finished
        await anyio.sleep(0.01)
        sibling_finished = True
        return "sibling_ok"

    wf = Workflow("retry_wf", nodes=(flaky_step, healthy_sibling), start=(flaky_step, healthy_sibling))

    async def noop_commit(ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
        return None

    ctx = WorkflowContext("run-retry", wf.name)
    await drive(WorkflowEngine(), wf, ctx, commit=noop_commit)

    assert flaky_attempts == expected_attempts
    assert sibling_finished is True
    assert ctx.node_outputs["healthy_sibling"] == "sibling_ok"
    assert ctx.status == expected_status


@pytest.mark.anyio
async def test_scheduler_per_node_timeout_enforced_per_attempt() -> None:
    """node.timeout_seconds times out slow attempts and can recover on a faster retry attempt."""
    attempts = 0

    @node(
        timeout_seconds=0.02,
        retry_config=RetryConfig(max_attempts=2, initial_delay=0.0),
    )
    async def timed_step(ctx: WorkflowContext) -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            await anyio.sleep(0.2)
        return "fast_retry_ok"

    wf = Workflow("timeout_retry", nodes=(timed_step,))

    async def noop_commit(ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
        return None

    ctx = WorkflowContext("run-timeout", wf.name)
    await drive(WorkflowEngine(), wf, ctx, commit=noop_commit)

    assert attempts == 2
    assert ctx.status == "completed"
    assert ctx.node_outputs["timed_step"] == "fast_retry_ok"


@pytest.mark.anyio
async def test_scheduler_capacity_one_nested_workflow_and_dynamic_child() -> None:
    """Nested Workflow and dynamic ctx.run_node execute without deadlock at capacity=1 and bubble RequestInput."""

    @node
    async def leaf_child(ctx: WorkflowContext, val: str) -> str:
        return f"leaf:{val}"

    @node(rerun_on_resume=True)
    async def inner_step(ctx: WorkflowContext, val: Any) -> Any:
        leaf_res = await ctx.run_node(leaf_child, str(val))
        return f"inner:{leaf_res}"

    @node
    async def inner_ask(ctx: WorkflowContext, val: str) -> Any:
        return RequestInput(interrupt_id="nested_ask", message="Approve nested?", payload={"val": val})

    child_wf = Workflow(
        "nested_wf",
        (Edge(source=inner_step, target=inner_ask),),
        max_concurrency=1,
    )

    @node(rerun_on_resume=True)
    async def outer_caller(ctx: WorkflowContext) -> Any:
        return await ctx.run_node(child_wf, "hello")

    parent_wf = Workflow(
        "outer_wf",
        nodes=(outer_caller,),
        max_concurrency=1,
    )

    saved: list[WorkflowCheckpoint] = []

    async def save_commit(ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
        saved.append(WorkflowCheckpoint.from_bytes(_checkpoint_from_ctx(ctx).to_bytes()))

    ctx = WorkflowContext("run-cap1", parent_wf.name)
    await drive(WorkflowEngine(max_concurrent_steps=1), parent_wf, ctx, commit=save_commit)

    assert ctx.status == "paused"
    assert "nested_ask" in ctx.pending_interrupts

    resumed_ctx = _ctx_from_checkpoint(saved[-1])
    resumed_ctx.pending_interrupts.pop("nested_ask", None)
    resumed_ctx.resume_inputs["nested_ask"] = "approved_nested"
    await drive(WorkflowEngine(max_concurrent_steps=1), parent_wf, resumed_ctx, commit=save_commit)
    assert resumed_ctx.status == "completed"
    assert resumed_ctx.node_outputs["outer_caller"] == "approved_nested"

    @node
    async def after_nested(ctx: WorkflowContext, val: Any) -> str:
        return f"after:{val}"

    @node
    async def simple_inner_a(ctx: WorkflowContext, val: Any) -> Any:
        return RequestInput(interrupt_id="sub_pause", message="Input?")

    @node
    async def simple_inner_b(ctx: WorkflowContext, val: Any) -> str:
        return f"done_b:{val}"

    sub_wf = Workflow("sub_wf", (Edge(source=simple_inner_a, target=simple_inner_b),), max_concurrency=1)

    @node(rerun_on_resume=True)
    async def outer_dyn(ctx: WorkflowContext) -> Any:
        return await ctx.run_node(leaf_child, "one")

    top_wf = Workflow(
        "top_wf",
        (
            Edge(source=outer_dyn, target=sub_wf),
            Edge(source=sub_wf, target=after_nested),
        ),
        max_concurrency=1,
    )

    top_saved: list[WorkflowCheckpoint] = []

    async def top_commit(c: WorkflowContext, changed: tuple[str, ...]) -> None:
        top_saved.append(WorkflowCheckpoint.from_bytes(_checkpoint_from_ctx(c).to_bytes()))

    top_ctx = WorkflowContext("run-top-cap1", top_wf.name)
    await drive(WorkflowEngine(max_concurrent_steps=1), top_wf, top_ctx, commit=top_commit)
    assert top_ctx.status == "paused"
    assert "sub_pause" in top_ctx.pending_interrupts

    resumed_top = _ctx_from_checkpoint(top_saved[-1])
    resumed_top.pending_interrupts.pop("sub_pause", None)
    resumed_top.resume_inputs["sub_pause"] = "go_b"
    await drive(WorkflowEngine(max_concurrent_steps=1), top_wf, resumed_top, commit=top_commit)

    assert resumed_top.status == "completed"
    assert resumed_top.node_outputs["after_nested"] == "after:done_b:go_b"


@pytest.mark.anyio
async def test_scheduler_tick_isolation_graph_order_and_bool_int_routes() -> None:
    """Simultaneous tick completions apply state in graph order, coalesce commit, and keep bool != int."""
    gate = anyio.Event()

    @node
    async def first_in_graph(ctx: WorkflowContext) -> str:
        await gate.wait()
        ctx.set("shared", "from_first")
        ctx.set("only_first", 1)
        return "f"

    @node
    async def second_in_graph(ctx: WorkflowContext) -> str:
        gate.set()
        ctx.set("shared", "from_second")
        ctx.set("only_second", 2)
        return "s"

    @node
    async def bool_router(ctx: WorkflowContext) -> RouteResult:
        return RouteResult(route=True, output="bool_payload")

    @node
    async def int_target(ctx: WorkflowContext, val: Any) -> Any:
        return f"int:{val}"

    @node
    async def bool_target(ctx: WorkflowContext, val: Any) -> Any:
        return f"bool:{val}"

    wf = Workflow(
        "order_and_routes",
        (
            Edge(source=bool_router, target=int_target, route=1),
            Edge(source=bool_router, target=bool_target, route=True),
        ),
        nodes=(first_in_graph, second_in_graph, bool_router, int_target, bool_target),
        start=(first_in_graph, second_in_graph, bool_router),
    )

    commit_batches: list[tuple[str, tuple[str, ...]]] = []

    async def track_commit(ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
        commit_batches.append((ctx.status, changed))

    ctx = WorkflowContext("run-order", wf.name)
    await drive(WorkflowEngine(), wf, ctx, commit=track_commit)

    assert ctx.status == "completed"
    assert ctx.state["shared"] == "from_second"
    assert ctx.state["only_first"] == 1
    assert ctx.state["only_second"] == 2
    assert "bool_target" in ctx.completed_nodes
    assert ctx.node_outputs["bool_target"] == "bool:bool_payload"
    assert "int_target" in ctx.skipped_nodes
    assert ctx.active_routes["bool_router"] == ["bool_target"]
    assert len(commit_batches) <= 3


@pytest.mark.anyio
async def test_scheduler_parallel_worker_pause_and_resume_preserves_finished_items() -> None:
    """Paused parallel_worker skips already-finished items on resume and preserves order."""
    calls: dict[str, int] = {"a": 0, "b": 0, "c": 0}

    @node(parallel_worker=True, max_parallel_workers=1)
    async def worker(ctx: WorkflowContext, item: str) -> Any:
        calls[item] += 1
        if item == "b":
            return RequestInput(interrupt_id="ask_b", message="Value for b?")
        ctx.set(f"done_{item}", True)
        return f"out:{item}"

    wf = Workflow("pw_pause", nodes=(worker,))
    saved: list[WorkflowCheckpoint] = []

    async def save_commit(ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
        saved.append(WorkflowCheckpoint.from_bytes(_checkpoint_from_ctx(ctx).to_bytes()))

    ctx = WorkflowContext("run-pw-pause", wf.name, input=["a", "b", "c"])
    await drive(WorkflowEngine(), wf, ctx, commit=save_commit)

    assert ctx.status == "paused"
    assert calls == {"a": 1, "b": 1, "c": 0}
    assert "ask_b" in ctx.pending_interrupts

    resumed = _ctx_from_checkpoint(saved[-1])
    resumed.pending_interrupts.pop("ask_b", None)
    resumed.resume_inputs["ask_b"] = "resolved_b"
    await drive(WorkflowEngine(), wf, resumed, commit=save_commit)

    assert resumed.status == "completed"
    assert calls == {"a": 1, "b": 1, "c": 1}
    assert resumed.node_outputs["worker"] == ["out:a", "resolved_b", "out:c"]
    assert resumed.state["done_a"] is True
    assert resumed.state["done_c"] is True


@pytest.mark.anyio
async def test_scheduler_plain_output_start_backedge_and_telemetry_spans() -> None:
    """Plain outputs route only to unconditional edges, start nodes ignore back-edges, and spans record."""
    exporter = SpanExporter()
    telemetry = AgentTelemetryRecorder(span_exporter=exporter)
    seen_inputs: list[Any] = []

    @node
    async def head(ctx: WorkflowContext, val: Any) -> Any:
        seen_inputs.append(val)
        return f"plain:{len(seen_inputs)}"

    @node
    async def uncond_next(ctx: WorkflowContext, val: str) -> RouteResult:
        if len(seen_inputs) < 2:
            return RouteResult(route="again", output="loop_payload")
        return RouteResult(route="finish", output=val)

    @node
    async def cond_skipped(ctx: WorkflowContext, val: Any) -> str:
        return "never"

    @node
    async def tail(ctx: WorkflowContext, val: str) -> str:
        return f"end:{val}"

    wf = Workflow(
        "plain_and_start_loop",
        (
            Edge(source=head, target=uncond_next),
            Edge(source=head, target=cond_skipped, route="never_taken"),
            Edge(source=uncond_next, target=head, route="again"),
            Edge(source=uncond_next, target=tail, route="finish"),
        ),
        start=head,
    )

    async def noop_commit(ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
        return None

    ctx = WorkflowContext("run-plain-telem", wf.name, input="initial_seed")
    await drive(WorkflowEngine(telemetry=telemetry), wf, ctx, commit=noop_commit)

    assert ctx.status == "completed"
    assert seen_inputs == ["initial_seed", "loop_payload"]
    assert ctx.node_outputs["tail"] == "end:plain:2"
    assert "cond_skipped" in ctx.skipped_nodes
    span_nodes = {span.attributes.get("vertebra.workflow.node") for span in exporter.get_spans()}
    assert {"head", "uncond_next", "tail"}.issubset(span_nodes)


@pytest.mark.parametrize("mode", ["direct_cycle", "deep_overflow", "valid_recursive"])
def test_validate_json_schema_handles_cyclic_refs_and_depth(mode: str) -> None:
    """validate_json_schema raises ValueError on direct cyclic $ref or excess depth and accepts bounded recursion."""
    if mode == "direct_cycle":
        schema = {
            "$defs": {"Self": {"$ref": "#/$defs/Self"}},
            "$ref": "#/$defs/Self",
        }
        with pytest.raises(ValueError, match="(?i)cyclic"):
            validate_json_schema("x", schema)
        return

    linked_schema = {
        "$defs": {
            "Node": {
                "type": "object",
                "properties": {
                    "val": {"type": "integer"},
                    "next": {"$ref": "#/$defs/Node"},
                },
                "required": ["val"],
            }
        },
        "$ref": "#/$defs/Node",
    }

    if mode == "valid_recursive":
        validate_json_schema({"val": 1, "next": {"val": 2, "next": {"val": 3}}}, linked_schema)
        return

    deep: dict[str, Any] = {"val": 0}
    for idx in range(70):
        deep = {"val": idx + 1, "next": deep}
    with pytest.raises(ValueError, match="depth"):
        validate_json_schema(deep, linked_schema)


@pytest.mark.anyio
async def test_scheduler_enforces_nested_max_concurrency_and_propagates_parallel_worker_errors() -> None:
    """Nested Workflow.max_concurrency caps concurrency and parallel worker exceptions precede sibling interrupts."""
    active = 0
    peak = 0

    @node
    async def inner_a(ctx: WorkflowContext) -> int:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await anyio.sleep(0.02)
        active -= 1
        return 1

    @node
    async def inner_b(ctx: WorkflowContext) -> int:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await anyio.sleep(0.02)
        active -= 1
        return 2

    nested_wf = Workflow(
        "nested_capped",
        nodes=(inner_a, inner_b),
        start=(inner_a, inner_b),
        max_concurrency=1,
    )
    outer_wf = Workflow("outer", nodes=(nested_wf,), max_concurrency=4)

    async def noop_commit(ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
        return None

    ctx = WorkflowContext("run-nested-cap", outer_wf.name)
    await drive(WorkflowEngine(), outer_wf, ctx, commit=noop_commit)
    assert ctx.status == "completed"
    assert peak == 1

    @node(parallel_worker=True, max_parallel_workers=2)
    async def worker_mixed(ctx: WorkflowContext, item: str) -> Any:
        if item == "interrupt_me":
            return RequestInput(interrupt_id="int-1", message="need input")
        raise RuntimeError("parallel worker failure")

    err_wf = Workflow("parallel_err_over_interrupt", nodes=(worker_mixed,))
    err_ctx = WorkflowContext("run-par-err", err_wf.name, input=["interrupt_me", "boom_me"])
    await drive(WorkflowEngine(), err_wf, err_ctx, commit=noop_commit)
    assert err_ctx.status == "failed"
    assert "parallel worker failure" in err_ctx.node_errors["worker_mixed"]
