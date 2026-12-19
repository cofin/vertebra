"""Behavior tests for event-driven WorkflowEngine, durable restart, HITL schemas, and isolation."""

import enum
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import anyio
import msgspec
import pytest

from vertebra.agent.confirmation import AsyncConfirmationGate
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.schema import Tool
from vertebra.agent.workflow.engine import WorkflowEngine
from vertebra.agent.workflow.graph import (
    Edge,
    RequestInput,
    RetryConfig,
    RouteResult,
    Workflow,
    WorkflowCheckpoint,
    WorkflowContext,
    WorkflowLiveState,
)
from vertebra.agent.workflow.nodes import JoinNode, node
from vertebra.agent.workflow.plan import WorkflowAction, WorkflowPlan, WorkflowPlanStep
from vertebra.agent.workflow_store import (
    CacheWorkflowCheckpointStore,
    MemoryWorkflowCheckpointStore,
    SQLiteWorkflowCheckpointStore,
    StoredCheckpoint,
    WorkflowCheckpointStore,
)
from vertebra.cache import AsyncCacheStore
from vertebra.framework.realtime.live import LiveStateRoom, StateDeltaFrame


class _DecisionKind(enum.Enum):
    APPROVE = "approve"
    REJECT = "reject"


class _LineItem(msgspec.Struct, frozen=True):
    sku: str
    qty: int


class _ApprovalReply(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    decision: _DecisionKind
    items: list[_LineItem]
    note: str | None = None


class _RunInput(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    topic: str
    count: int


class _CountingStore:
    """Wrapper tracking load and compare_and_swap calls around a checkpoint store."""

    def __init__(self, inner: WorkflowCheckpointStore) -> None:
        self.inner = inner
        self.cas_calls = 0
        self.load_calls = 0

    async def load(self, owner_id: str, run_id: str) -> StoredCheckpoint | None:
        self.load_calls += 1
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
        self.cas_calls += 1
        return await self.inner.compare_and_swap(
            owner_id,
            run_id,
            expected_revision,
            state,
            outputs,
            plan,
            ttl_seconds=ttl_seconds,
        )


class _AsyncBarrier:
    """Simple async rendezvous barrier built on anyio.Event."""

    def __init__(self, parties: int) -> None:
        self._remaining = parties
        self._event = anyio.Event()

    async def wait(self) -> None:
        self._remaining -= 1
        if self._remaining <= 0:
            self._event.set()
        else:
            await self._event.wait()


class _BarrierSwapSQLiteStore(SQLiteWorkflowCheckpointStore):
    """SQLite store pausing at an _AsyncBarrier right before non-insert compare_and_swap."""

    def __init__(self, path: Path, barrier: _AsyncBarrier, target_revision: int) -> None:
        super().__init__(path)
        self._barrier = barrier
        self._target_revision = target_revision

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
        if expected_revision == self._target_revision:
            await self._barrier.wait()
        return await super().compare_and_swap(
            owner_id,
            run_id,
            expected_revision,
            state,
            outputs,
            plan,
            ttl_seconds=ttl_seconds,
        )


def _owner_context(user_id: str = "alice", tenant_id: str = "acme") -> AgentContext:
    return AgentContext(identity=CallerIdentity(user_id=user_id, tenant_id=tenant_id))


def _build_hitl_workflow() -> Workflow:
    @node
    async def ask_approval(ctx: WorkflowContext, seed: Any) -> RequestInput:
        return RequestInput(
            interrupt_id="approval_gate",
            message="Confirm order",
            payload={"seed": seed},
            response_schema=_ApprovalReply,
        )

    @node
    async def finalize(ctx: WorkflowContext, reply: dict[str, Any]) -> str:
        return f"{reply['decision']}:{len(reply['items'])}"

    return Workflow("hitl_order", (Edge(source=ask_approval, target=finalize),))


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("case_kind", "response_payload", "expected_exc", "use_init_workflows"),
    [
        (
            "valid_init_workflows",
            {"decision": "approve", "items": [{"sku": "A1", "qty": 2}], "note": "ok"},
            None,
            True,
        ),
        (
            "valid_register_workflow",
            _ApprovalReply(decision=_DecisionKind.REJECT, items=[_LineItem(sku="B2", qty=1)]),
            None,
            False,
        ),
        (
            "invalid_missing_required",
            {"decision": "approve"},
            ValueError,
            True,
        ),
        (
            "invalid_enum_value",
            {"decision": "maybe", "items": []},
            ValueError,
            True,
        ),
        (
            "invalid_additional_property",
            {"decision": "approve", "items": [], "extra": 1},
            ValueError,
            True,
        ),
        (
            "invalid_nested_item_type",
            {"decision": "approve", "items": [{"sku": "A1", "qty": "two"}]},
            ValueError,
            True,
        ),
        (
            "unknown_interrupt_id",
            {"decision": "approve", "items": []},
            ValueError,
            True,
        ),
        (
            "missing_run_id",
            {"decision": "approve", "items": []},
            KeyError,
            True,
        ),
        (
            "unregistered_workflow",
            {"decision": "approve", "items": []},
            KeyError,
            False,
        ),
    ],
)
async def test_engine_hitl_pause_schema_registration_and_resume(
    case_kind: str,
    response_payload: Any,
    expected_exc: type[Exception] | None,
    use_init_workflows: bool,
) -> None:
    """WorkflowEngine validates HITL schemas, resolves registered workflows across instances, and preserves revisions on failure."""
    shared_cache = AsyncCacheStore("memory://", key_prefix="vtb:test:hitl:")
    store_a = CacheWorkflowCheckpointStore(shared_cache, key_prefix="vtb:test:hitl:")
    store_b = CacheWorkflowCheckpointStore(shared_cache, key_prefix="vtb:test:hitl:")
    owner_ctx = _owner_context()
    owner_key = owner_ctx.identity.owner_key()
    assert owner_key is not None

    wf = _build_hitl_workflow()
    engine_a = WorkflowEngine(store=store_a)
    try:
        paused_ctx = await engine_a.run(wf, input="order-1", run_id="run-hitl-1", context=owner_ctx)
        assert paused_ctx.status == "paused"
        assert "approval_gate" in paused_ctx.pending_interrupts

        before_stored = await store_a.load(owner_key, "run-hitl-1")
        assert before_stored is not None
        before_rev = before_stored.revision

        if case_kind == "unregistered_workflow":
            engine_b = WorkflowEngine(store=store_b)
        elif use_init_workflows:
            engine_b = WorkflowEngine(store=store_b, workflows=[wf])
        else:
            engine_b = WorkflowEngine(store=store_b)
            engine_b.register_workflow(wf)

        target_run_id = "missing-run" if case_kind == "missing_run_id" else "run-hitl-1"
        target_intr_id = "wrong-intr" if case_kind == "unknown_interrupt_id" else "approval_gate"

        if expected_exc is not None:
            with pytest.raises(expected_exc):
                await engine_b.resume(target_run_id, target_intr_id, response_payload, context=owner_ctx)
            after_stored = await store_b.load(owner_key, "run-hitl-1")
            assert after_stored is not None
            assert after_stored.revision == before_rev
        else:
            resumed_ctx = await engine_b.resume(target_run_id, target_intr_id, response_payload, context=owner_ctx)
            assert resumed_ctx.status == "completed"
            expected_out = "approve:1" if case_kind == "valid_init_workflows" else "reject:1"
            assert resumed_ctx.node_outputs["finalize"] == expected_out
    finally:
        await store_a.aclose()
        await store_b.aclose()
        await shared_cache.aclose()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("bad_schema", "expected_fragment"),
    [
        ({"type": "string", "minLength": 3}, "Unsupported interrupt response_schema constraint"),
        ({"$ref": "#/$defs/MissingType"}, "Unresolved interrupt response_schema $ref"),
        ({"$ref": "https://example.com/schema.json"}, "Unsupported or external"),
    ],
    ids=["unsupported-constraint", "unresolved-ref", "external-ref"],
)
async def test_engine_rejects_invalid_interrupt_schemas_before_pausing(
    bad_schema: dict[str, Any],
    expected_fragment: str,
) -> None:
    """Unsupported constraints or unresolved $ref on RequestInput fail before pausing."""

    @node
    async def bad_ask(ctx: WorkflowContext) -> RequestInput:
        return RequestInput(interrupt_id="bad_intr", message="Input?", response_schema=bad_schema)

    wf = Workflow("bad_schema_wf", nodes=(bad_ask,))
    store = MemoryWorkflowCheckpointStore()
    owner_ctx = _owner_context()
    engine = WorkflowEngine(store=store)

    ctx = await engine.run(wf, run_id="run-bad-schema", context=owner_ctx)
    assert ctx.status == "failed"
    assert ctx.pending_interrupts == {}
    assert expected_fragment in ctx.node_errors["bad_ask"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("schema_kind", "bad_input", "good_input"),
    [
        ("struct", {"topic": "ai", "count": "bad"}, _RunInput(topic="ai", count=3)),
        (
            "json_schema",
            {"topic": "ai"},
            {"topic": "ai", "count": 3},
        ),
    ],
    ids=["msgspec-struct-schema", "json-schema-dict"],
)
async def test_engine_validates_workflow_input_schema_and_rejects_duplicate_definitions(
    schema_kind: str,
    bad_input: Any,
    good_input: Any,
) -> None:
    """Workflow.input_schema validates inputs before execution and registry rejects distinct definitions with same name."""
    schema: type[Any] | dict[str, Any] = (
        _RunInput
        if schema_kind == "struct"
        else {
            "type": "object",
            "properties": {"topic": {"type": "string"}, "count": {"type": "integer"}},
            "required": ["topic", "count"],
            "additionalProperties": False,
        }
    )

    @node
    async def echo(ctx: WorkflowContext, inp: Any) -> Any:
        return inp.topic if isinstance(inp, _RunInput) else inp["topic"]

    wf1 = Workflow("validated_wf", nodes=(echo,), input_schema=schema)
    wf2 = Workflow("validated_wf", nodes=(echo,), input_schema=schema)

    engine = WorkflowEngine()
    with pytest.raises(ValueError, match="distinct definition"):
        WorkflowEngine(workflows=[wf1, wf2])

    with pytest.raises(ValueError):
        await engine.run(wf1, input=bad_input)

    with pytest.raises(ValueError, match="distinct definition"):
        engine.register_workflow(wf2)

    ok_ctx = await engine.run(wf1, input=good_input)
    assert ok_ctx.status == "completed"
    assert ok_ctx.node_outputs["echo"] == "ai"


@pytest.mark.anyio
@pytest.mark.parametrize("use_async_callback", [False, True], ids=["sync-progress", "async-progress"])
async def test_engine_on_progress_callbacks_for_run_and_resume(use_async_callback: bool) -> None:
    """on_progress fires after each node completion and upon RequestInput pause during run and resume."""
    events: list[tuple[str, str]] = []

    def sync_cb(node_name: str, ctx: WorkflowContext) -> None:
        events.append((node_name, ctx.status))

    async def async_cb(node_name: str, ctx: WorkflowContext) -> None:
        await anyio.sleep(0)
        events.append((node_name, ctx.status))

    callback = async_cb if use_async_callback else sync_cb

    @node
    async def step1(ctx: WorkflowContext) -> str:
        return "s1"

    @node
    async def ask(ctx: WorkflowContext, val: str) -> RequestInput:
        return RequestInput(interrupt_id="p1", message="Continue?", response_schema=str)

    @node
    async def step2(ctx: WorkflowContext, val: str) -> str:
        return f"s2:{val}"

    wf = Workflow("progress_wf", (Edge(source=step1, target=ask), Edge(source=ask, target=step2)))
    engine = WorkflowEngine()
    paused = await engine.run(wf, run_id="run-prog", on_progress=callback)
    assert paused.status == "paused"
    assert events == [("step1", "running"), ("ask", "paused")]

    events.clear()
    done = await engine.resume("run-prog", "p1", "go", on_progress=callback)
    assert done.status == "completed"
    assert done.node_outputs["step2"] == "s2:go"
    assert events == [("ask", "running"), ("step2", "completed")]


@pytest.mark.anyio
@pytest.mark.parametrize("cancel_mode", ["cancel_scope", "cancellation_token"])
async def test_engine_task_cancellation_writes_cancelled_and_clears_interrupts(cancel_mode: str) -> None:
    """Graph cancellation records cancelled status in a shielded commit, clears interrupts, and propagates."""
    entered = anyio.Event()
    store = MemoryWorkflowCheckpointStore()
    owner_ctx = _owner_context()
    owner_key = owner_ctx.identity.owner_key()
    assert owner_key is not None

    @node
    async def ask_first(ctx: WorkflowContext) -> RequestInput:
        return RequestInput(interrupt_id="stale_intr", message="Wait")

    @node
    async def hang_after(ctx: WorkflowContext, val: Any) -> str:
        entered.set()
        await anyio.sleep(5)
        return "never"

    wf = Workflow("cancel_wf", (Edge(source=ask_first, target=hang_after),))
    engine = WorkflowEngine(store=store)
    paused = await engine.run(wf, run_id="run-cancel-graph", context=owner_ctx)
    assert paused.status == "paused"

    if cancel_mode == "cancel_scope":

        async def _trigger_cancel(scope: anyio.CancelScope) -> None:
            await entered.wait()
            scope.cancel()

        with anyio.CancelScope() as scope:
            async with anyio.create_task_group() as tg:
                tg.start_soon(_trigger_cancel, scope)
                await engine.resume("run-cancel-graph", "stale_intr", "ok", context=owner_ctx)
    else:

        async def _trigger_token() -> None:
            await entered.wait()
            owner_ctx.cancellation_token.cancel("abort")

        with pytest.raises(anyio.get_cancelled_exc_class()):
            async with anyio.create_task_group() as tg:
                tg.start_soon(_trigger_token)
                await engine.resume("run-cancel-graph", "stale_intr", "ok", context=owner_ctx)

    stored = await store.load(owner_key, "run-cancel-graph")
    assert stored is not None
    persisted = WorkflowCheckpoint.from_bytes(stored.state)
    assert persisted.status == "cancelled"
    assert persisted.pending_interrupts == ()


@pytest.mark.anyio
async def test_engine_timeout_coalesced_parallel_cas_and_live_state_frames() -> None:
    """Timeout persists failed __workflow__ error; 4 parallel completions coalesce CAS; LiveState includes routes, interrupts, and errors."""
    room = LiveStateRoom(channel="wf:live", state=WorkflowLiveState())

    @node
    async def slow_node(ctx: WorkflowContext) -> str:
        await anyio.sleep(1.0)
        return "never"

    timeout_wf = Workflow("timeout_wf", nodes=(slow_node,))
    timeout_store = MemoryWorkflowCheckpointStore()
    timeout_engine = WorkflowEngine(store=timeout_store, live_room=room, run_timeout_seconds=0.05)
    owner_ctx = _owner_context()
    owner_key = owner_ctx.identity.owner_key()
    assert owner_key is not None

    with pytest.raises(TimeoutError):
        await timeout_engine.run(timeout_wf, run_id="run-timeout", context=owner_ctx)

    stored_timeout = await timeout_store.load(owner_key, "run-timeout")
    assert stored_timeout is not None
    cp_timeout = WorkflowCheckpoint.from_bytes(stored_timeout.state)
    assert cp_timeout.status == "failed"
    assert "__workflow__" in cp_timeout.node_errors
    assert isinstance(room.state, WorkflowLiveState)
    assert room.state.status == "failed"
    assert "__workflow__" in room.state.node_errors

    barrier = _AsyncBarrier(4)

    @node
    async def p1(ctx: WorkflowContext) -> int:
        await barrier.wait()
        return 1

    @node
    async def p2(ctx: WorkflowContext) -> int:
        await barrier.wait()
        return 2

    @node
    async def p3(ctx: WorkflowContext) -> int:
        await barrier.wait()
        return 3

    @node
    async def p4(ctx: WorkflowContext) -> int:
        await barrier.wait()
        return 4

    parallel_wf = Workflow("parallel_four", nodes=(p1, p2, p3, p4), start=(p1, p2, p3, p4))
    counting_store = _CountingStore(MemoryWorkflowCheckpointStore())
    parallel_engine = WorkflowEngine(store=counting_store)
    p_ctx = await parallel_engine.run(parallel_wf, run_id="run-p4", context=owner_ctx)
    assert p_ctx.status == "completed"
    assert p_ctx.completed_nodes == {"p1", "p2", "p3", "p4"}
    assert counting_store.cas_calls == 2

    live_room = LiveStateRoom(channel="wf:routes", state=WorkflowLiveState())

    @node
    async def router(ctx: WorkflowContext) -> RouteResult:
        return RouteResult(route="branch", output="payload")

    @node
    async def ask_branch(ctx: WorkflowContext, val: str) -> RequestInput:
        return RequestInput(interrupt_id="live_intr", message="Approve?")

    @node
    async def fail_next(ctx: WorkflowContext, val: str) -> str:
        raise ValueError("downstream failure")

    live_wf = Workflow(
        "live_wf",
        (
            Edge(source=router, target=ask_branch, route="branch"),
            Edge(source=ask_branch, target=fail_next),
        ),
    )
    live_engine = WorkflowEngine(live_room=live_room)
    paused_live = await live_engine.run(live_wf, run_id="run-live-1")
    assert paused_live.status == "paused"
    assert isinstance(live_room.state, WorkflowLiveState)
    assert live_room.state.active_routes == {"router": ["ask_branch"]}
    assert len(live_room.state.pending_interrupts) == 1
    assert live_room.state.pending_interrupts[0]["interrupt_id"] == "live_intr"

    failed_live = await live_engine.resume("run-live-1", "live_intr", "go")
    assert failed_live.status == "failed"
    assert live_room.state.node_errors == {"fail_next": "downstream failure"}
    assert len(live_room.published_frames) >= 2
    decoded_frames = [StateDeltaFrame.decode(raw) for raw in live_room.published_frames]
    assert all(frame.state_id == live_room.state.state_id for frame in decoded_frames)


@pytest.mark.anyio
@pytest.mark.parametrize("backend", ["sqlite", "cache"])
async def test_engine_restart_after_nested_parallel_interruption(tmp_path: Path, backend: str) -> None:
    """Reopening SQLite or separate cache handles resumes nested parallel interruptions without repeating completed peers."""
    counts = {"fast": 0, "inner_done": 0}

    @node
    async def dispatch(ctx: WorkflowContext) -> RouteResult:
        return RouteResult(route="parallel", output="seed")

    @node
    async def fast_peer(ctx: WorkflowContext, val: str) -> str:
        counts["fast"] += 1
        ctx.set("fast_ran", True)
        return f"fast:{val}"

    @node
    async def inner_done(ctx: WorkflowContext, val: Any) -> str:
        counts["inner_done"] += 1
        ctx.set("inner_done_ran", True)
        return f"inner:{val}"

    @node
    async def inner_ask(ctx: WorkflowContext, val: Any) -> RequestInput:
        return RequestInput(interrupt_id="nested_peer_ask", message="Approve nested?", response_schema=str)

    @node
    async def inner_after(ctx: WorkflowContext, val: str) -> str:
        done_val = ctx.get_output("inner_done")
        return f"{done_val}+{val}"

    nested_wf = Workflow(
        "nested_parallel",
        (
            Edge(source=inner_done, target=inner_ask),
            Edge(source=inner_ask, target=inner_after),
        ),
    )

    merge = JoinNode("merge", mode="all")
    outer_wf = Workflow(
        "outer_nested_parallel",
        (
            Edge(source=dispatch, target=fast_peer, route="parallel"),
            Edge(source=dispatch, target=nested_wf, route="parallel"),
            Edge(source=fast_peer, target=merge),
            Edge(source=nested_wf, target=merge),
        ),
    )

    owner_ctx = _owner_context()
    db_path = tmp_path / "restart.db"
    shared_cache = AsyncCacheStore("memory://", key_prefix="vtb:test:restart:") if backend == "cache" else None
    store_a: WorkflowCheckpointStore = (
        SQLiteWorkflowCheckpointStore(db_path)
        if backend == "sqlite"
        else CacheWorkflowCheckpointStore(shared_cache, key_prefix="vtb:test:restart:")
    )

    try:
        engine_a = WorkflowEngine(store=store_a, workflows=[outer_wf])
        paused = await engine_a.run(outer_wf, run_id="run-restart", context=owner_ctx)
        assert paused.status == "paused"
        assert counts == {"fast": 1, "inner_done": 1}
        assert paused.active_routes == {"dispatch": ["fast_peer", "nested_parallel"]}
    finally:
        if isinstance(store_a, (SQLiteWorkflowCheckpointStore, CacheWorkflowCheckpointStore)):
            await store_a.aclose()

    store_b: WorkflowCheckpointStore = (
        SQLiteWorkflowCheckpointStore(db_path)
        if backend == "sqlite"
        else CacheWorkflowCheckpointStore(shared_cache, key_prefix="vtb:test:restart:")
    )
    try:
        engine_b = WorkflowEngine(store=store_b, workflows=[outer_wf])
        resumed = await engine_b.resume("run-restart", "nested_peer_ask", "ok", context=owner_ctx)
        assert resumed.status == "completed"
        assert counts == {"fast": 1, "inner_done": 1}
        assert resumed.active_routes == {"dispatch": ["fast_peer", "nested_parallel"]}
        assert resumed.state["fast_ran"] is True
        assert resumed.state["inner_done_ran"] is True
        assert resumed.node_outputs["merge"] == {
            "fast_peer": "fast:seed",
            "nested_parallel": "inner:seed+ok",
        }
    finally:
        if isinstance(store_b, (SQLiteWorkflowCheckpointStore, CacheWorkflowCheckpointStore)):
            await store_b.aclose()
        if shared_cache is not None:
            await shared_cache.aclose()


@pytest.mark.anyio
async def test_engine_owner_isolation_ttl_expiry_and_simultaneous_replies(tmp_path: Path) -> None:
    """Enforce owner scoping, missing-identity rejection, TTL expiry, partial multi-interrupt wait, and single-winner CAS."""
    now = 1000.0
    mem_store = MemoryWorkflowCheckpointStore(clock=lambda: now)
    alice = _owner_context("alice", "acme")
    bob = _owner_context("bob", "acme")
    anon = AgentContext(identity=CallerIdentity())

    @node
    async def ask_left(ctx: WorkflowContext) -> RequestInput:
        return RequestInput(interrupt_id="intr_left", message="Left?", response_schema=str)

    @node
    async def ask_right(ctx: WorkflowContext) -> RequestInput:
        return RequestInput(interrupt_id="intr_right", message="Right?", response_schema=str)

    @node
    async def done_join(ctx: WorkflowContext, arrivals: dict[str, str]) -> dict[str, str]:
        return arrivals

    join_both = JoinNode("join_both", mode="all")
    dual_wf = Workflow(
        "dual_hitl",
        (
            Edge(source=ask_left, target=join_both),
            Edge(source=ask_right, target=join_both),
            Edge(source=join_both, target=done_join),
        ),
    )

    engine = WorkflowEngine(store=mem_store, store_ttl_seconds=30, workflows=[dual_wf])
    with pytest.raises(ValueError, match="authenticated owner identity"):
        await engine.run(dual_wf, context=None)
    with pytest.raises(ValueError, match="authenticated owner identity"):
        await engine.run(dual_wf, context=anon)
    with pytest.raises(ValueError, match="authenticated owner identity"):
        await engine.resume("r1", "intr_left", "x", context=anon)
    with pytest.raises(ValueError, match="authenticated owner identity"):
        await engine.resume_run(dual_wf, WorkflowCheckpoint(run_id="r1", workflow_name=dual_wf.name), context=anon)

    paused = await engine.run(dual_wf, run_id="run-owned", context=alice)
    assert paused.status == "paused"
    assert set(paused.pending_interrupts) == {"intr_left", "intr_right"}

    with pytest.raises(ValueError, match="already exists"):
        await engine.run(dual_wf, run_id="run-owned", context=alice)

    with pytest.raises(KeyError, match="run-owned"):
        await engine.resume("run-owned", "intr_left", "L", context=bob)

    partial = await engine.resume("run-owned", "intr_left", "L", context=alice)
    assert partial.status == "paused"
    assert set(partial.pending_interrupts) == {"intr_right"}
    assert "join_both" not in partial.completed_nodes

    now = 1040.0
    with pytest.raises(KeyError, match="run-owned"):
        await engine.resume("run-owned", "intr_right", "R", context=alice)

    @node
    async def single_ask(ctx: WorkflowContext) -> RequestInput:
        return RequestInput(interrupt_id="race_intr", message="Pick one", response_schema=str)

    @node
    async def after_ask(ctx: WorkflowContext, val: str) -> str:
        return f"picked:{val}"

    race_wf = Workflow("race_wf", (Edge(source=single_ask, target=after_ask),))
    db_path = tmp_path / "race.db"
    setup_store = SQLiteWorkflowCheckpointStore(db_path)
    try:
        setup_engine = WorkflowEngine(store=setup_store, workflows=[race_wf])
        race_paused = await setup_engine.run(race_wf, run_id="run-race", context=alice)
        assert race_paused.status == "paused"
    finally:
        await setup_store.aclose()

    barrier = _AsyncBarrier(2)
    store_r1 = _BarrierSwapSQLiteStore(db_path, barrier, target_revision=2)
    store_r2 = _BarrierSwapSQLiteStore(db_path, barrier, target_revision=2)
    outcomes: list[tuple[str, Any]] = []

    async def _attempt_reply(store_handle: WorkflowCheckpointStore, answer: str) -> None:
        eng = WorkflowEngine(store=store_handle, workflows=[race_wf])
        try:
            res = await eng.resume("run-race", "race_intr", answer, context=alice)
        except ValueError as exc:
            outcomes.append(("error", exc))
        else:
            outcomes.append(("ok", res.node_outputs["after_ask"]))

    try:
        async with anyio.create_task_group() as tg:
            tg.start_soon(_attempt_reply, store_r1, "winner_a")
            tg.start_soon(_attempt_reply, store_r2, "winner_b")
    finally:
        await store_r1.aclose()
        await store_r2.aclose()

    kinds = sorted(kind for kind, _ in outcomes)
    assert kinds == ["error", "ok"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("bad_value_factory", "expected_exc"),
    [
        (lambda: object(), TypeError),
        (lambda: float("nan"), ValueError),
        (lambda: lambda: 1, TypeError),
        (lambda: CallerIdentity(user_id="secret"), TypeError),
    ],
    ids=["non-json-object", "non-finite-float", "callable-object", "caller-identity"],
)
async def test_engine_rejects_non_durable_values_plan_records_and_tampered_resume_run(
    bad_value_factory: Any,
    expected_exc: type[Exception],
) -> None:
    """Reject non-JSON values and CallerIdentity before publishing, reject plan records, and reload durable resume_run."""
    room = LiveStateRoom(channel="wf:bad", state=WorkflowLiveState())

    @node
    async def produce_bad(ctx: WorkflowContext) -> Any:
        return bad_value_factory()

    bad_wf = Workflow("bad_durable", nodes=(produce_bad,))
    engine = WorkflowEngine(live_room=room)
    with pytest.raises(expected_exc):
        await engine.run(bad_wf, run_id="run-bad-val")
    assert isinstance(room.state, WorkflowLiveState)
    assert room.state.node_outputs == {}

    @node
    async def step_one(ctx: WorkflowContext) -> str:
        return "one"

    @node
    async def step_two(ctx: WorkflowContext, prev: str) -> str:
        return f"two:{prev}"

    linear_wf = Workflow("linear", (Edge(source=step_one, target=step_two),))
    private_engine = WorkflowEngine()
    offline_snap = WorkflowCheckpoint(
        run_id="run-offline-legacy",
        workflow_name="linear",
        status="running",
        completed_nodes=("step_one",),
        node_outputs={"step_one": "seeded"},
    )
    offline_done = await private_engine.resume_run(linear_wf, offline_snap)
    assert offline_done.status == "completed"
    assert offline_done.node_outputs["step_two"] == "two:seeded"

    durable_store = MemoryWorkflowCheckpointStore()
    durable_engine = WorkflowEngine(store=durable_store)
    alice = _owner_context("alice", "acme")
    with pytest.raises(KeyError):
        await durable_engine.resume_run(linear_wf, offline_snap, context=alice)

    @node
    async def pause_here(ctx: WorkflowContext) -> RequestInput:
        return RequestInput(interrupt_id="p_durable", message="Wait")

    pausing_wf = Workflow("pausing", (Edge(source=pause_here, target=step_two),))
    await durable_engine.run(pausing_wf, run_id="run-tamper", context=alice)
    tampered = WorkflowCheckpoint(
        run_id="run-tamper",
        workflow_name="pausing",
        status="completed",
        completed_nodes=("pause_here", "step_two"),
        node_outputs={"step_two": "forged"},
    )
    reloaded = await durable_engine.resume_run(pausing_wf, tampered, context=alice)
    assert reloaded.status == "paused"
    assert "p_durable" in reloaded.pending_interrupts

    plan = WorkflowPlan(name="plan_x", steps=(WorkflowPlanStep(id="s1", action="a"),))
    actions = {"a": WorkflowAction(tool=Tool(lambda: "ok", name="a"), version="1", side_effecting=False)}
    plan_cp = await durable_engine.run_plan(
        plan,
        actions=actions,
        store=durable_store,
        context=alice,
        confirmation_gate=AsyncConfirmationGate(),
        run_id="run-plan-record",
    )
    assert plan_cp.status == "completed"
    with pytest.raises(ValueError, match="plan checkpoint"):
        await durable_engine.resume("run-plan-record", "any", "val", workflow=pausing_wf, context=alice)

    cancelled_plan = await durable_engine.cancel_plan("run-plan-record", store=durable_store, context=alice)
    assert cancelled_plan.status == "completed"


@pytest.mark.anyio
async def test_engine_capacity_one_nested_and_dynamic_child_no_deadlock() -> None:
    """Nested Workflow and dynamic ctx.run_node execute and pause/resume without deadlock at capacity=1."""

    @node
    async def dyn_leaf(ctx: WorkflowContext, val: str) -> str:
        return f"leaf:{val}"

    @node
    async def child_ask(ctx: WorkflowContext, val: str) -> RequestInput:
        return RequestInput(interrupt_id="cap1_intr", message="Approve?", response_schema=str)

    nested_wf = Workflow("cap1_nested", nodes=(child_ask,), max_concurrency=1)

    @node(rerun_on_resume=True)
    async def outer_runner(ctx: WorkflowContext) -> str:
        dyn = await ctx.run_node(dyn_leaf, "x")
        sub = await ctx.run_node(nested_wf, dyn)
        return f"outer:{dyn}:{sub}"

    outer_wf = Workflow("cap1_outer", nodes=(outer_runner,), max_concurrency=1)
    engine = WorkflowEngine(max_concurrent_steps=1, workflows=[outer_wf])
    paused = await engine.run(outer_wf, run_id="run-cap1-engine")
    assert paused.status == "paused"
    assert "cap1_intr" in paused.pending_interrupts

    resumed = await engine.resume("run-cap1-engine", "cap1_intr", "yes")
    assert resumed.status == "completed"
    assert resumed.node_outputs["outer_runner"] == "outer:leaf:x:yes"


@pytest.mark.anyio
@pytest.mark.parametrize("raise_on_error", [False, True])
async def test_engine_retries_dynamic_replay_parallel_worker_and_raise_on_error(raise_on_error: bool) -> None:
    """Engine enforces retries with sibling isolation, dynamic replay options, parallel_worker, and raise_on_error."""
    flaky_attempts = 0

    @node(retry_config=RetryConfig(max_attempts=3, initial_delay=0.001, max_delay=0.01))
    async def flaky_ok(ctx: WorkflowContext) -> str:
        nonlocal flaky_attempts
        flaky_attempts += 1
        if flaky_attempts < 3:
            raise ValueError("transient")
        return "recovered"

    @node(parallel_worker=True, max_parallel_workers=2)
    async def fan_out(ctx: WorkflowContext, item: int) -> int:
        return item * 10

    @node
    async def child_side(ctx: WorkflowContext, val: str) -> str:
        ctx.set("side_key", val)
        return f"side:{val}"

    @node
    async def child_ask(ctx: WorkflowContext, val: str) -> RequestInput:
        return RequestInput(interrupt_id="dyn_pause", message="Input?", response_schema=str)

    @node(rerun_on_resume=True)
    async def parent_dyn(ctx: WorkflowContext) -> Any:
        await ctx.run_node(child_side, "isolated", use_sub_branch=True)
        await ctx.run_node(child_ask, "next", use_as_output=True)
        return None

    @node
    async def seed_list(ctx: WorkflowContext) -> list[int]:
        return [1, 2, 3]

    wf = Workflow(
        "feature_mix",
        (
            Edge(source=seed_list, target=fan_out),
            Edge(source=fan_out, target=parent_dyn),
        ),
        nodes=(flaky_ok, seed_list, fan_out, parent_dyn),
        start=(flaky_ok, seed_list),
    )
    engine = WorkflowEngine()
    paused = await engine.run(wf, run_id=f"run-mix-{raise_on_error}")
    assert paused.status == "paused"
    assert flaky_attempts == 3
    assert "side_key" not in paused.state

    resumed = await engine.resume(f"run-mix-{raise_on_error}", "dyn_pause", "adopted_out")
    assert resumed.status == "completed"
    assert resumed.node_outputs["fan_out"] == [10, 20, 30]
    assert resumed.node_outputs["parent_dyn"] == "adopted_out"
    assert "side_key" not in resumed.state

    @node
    async def hard_fail(ctx: WorkflowContext) -> str:
        raise ValueError("boom")

    fail_wf = Workflow("fail_wf", nodes=(hard_fail,))
    if raise_on_error:
        with pytest.raises(ValueError, match="boom"):
            await engine.run(fail_wf, raise_on_error=True)
    else:
        failed_ctx = await engine.run(fail_wf, raise_on_error=False)
        assert failed_ctx.status == "failed"
        assert failed_ctx.node_errors["hard_fail"] == "boom"
