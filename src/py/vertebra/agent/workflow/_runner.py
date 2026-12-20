"""Node execution, retries, dynamic child replay, nested workflows, and parallel fan-out workers."""

import asyncio
import logging
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, nullcontext
from typing import TYPE_CHECKING, Any, cast

from vertebra.agent.core.validation import require_positive_int
from vertebra.agent.workflow._schema import compile_response_schema
from vertebra.agent.workflow._topology import (
    NodeCompletion,
    ReadyWork,
    StateDelta,
    WorkflowInterrupt,
    apply_state_delta,
    build_local_context,
    clear_frames_for_prefix,
    compute_state_delta,
    empty_frame,
    error_message,
    find_dynamic_interrupt_frame,
    frame_key,
    merge_state_delta,
    replay_key,
    visit_key,
)
from vertebra.agent.workflow.graph import (
    DynamicRunRecord,
    Node,
    PendingInterrupt,
    RequestInput,
    RetryConfig,
    Workflow,
    WorkflowContext,
    _FrameStore,
)
from vertebra.utils.concurrency import CapacityLimiter, MemorySendStream, TaskGroup, checkpoint, fail_after
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from vertebra.agent.workflow.plan import WorkflowEngine

__all__ = (
    "RunSession",
    "node_worker",
)

_LOGGER = logging.getLogger(__name__)


class _HeldToken:
    def __init__(self, limiter: CapacityLimiter, *, held: bool = True) -> None:
        self.limiter = limiter
        self.held = held


class RunSession:
    def __init__(
        self,
        engine: "WorkflowEngine",
        root_ctx: WorkflowContext,
        limiters: Sequence[CapacityLimiter],
        commit_fn: Callable[[WorkflowContext, tuple[str, ...]], Awaitable[None]],
        drive_graph_fn: Callable[..., Awaitable[None]],
        *,
        commit_lock: asyncio.Lock | None = None,
        visit_lock: "threading.Lock | None" = None,
        seen_interrupt_ids: set[str] | None = None,
    ) -> None:
        self.engine = engine
        self.root_ctx = root_ctx
        self.limiters: tuple[CapacityLimiter, ...] = tuple(limiters)
        self.commit_fn = commit_fn
        self.drive_graph_fn = drive_graph_fn
        self.commit_lock = commit_lock if commit_lock is not None else asyncio.Lock()
        self.visit_lock = visit_lock if visit_lock is not None else threading.Lock()
        self.seen_interrupt_ids: set[str] = (
            seen_interrupt_ids
            if seen_interrupt_ids is not None
            else (set(root_ctx.pending_interrupts) | set(root_ctx.resume_inputs))
        )

    def with_child_limiter(self, max_concurrency: int) -> "RunSession":
        """Create a scoped child session adding a nested workflow concurrency limiter."""
        child_limiter = CapacityLimiter(require_positive_int(max_concurrency, "max_concurrency"))
        return RunSession(
            self.engine,
            self.root_ctx,
            (*self.limiters, child_limiter),
            self.commit_fn,
            self.drive_graph_fn,
            commit_lock=self.commit_lock,
            visit_lock=self.visit_lock,
            seen_interrupt_ids=self.seen_interrupt_ids,
        )

    def increment_visit(self, visit_key: str, max_visits: int) -> int:
        with self.visit_lock:
            next_visit = self.root_ctx.node_visits.get(visit_key, 0) + 1
            if next_visit > max_visits:
                msg = f"Node '{visit_key}' exceeded max_node_visits ({max_visits})"
                raise RuntimeError(msg)
            self.root_ctx.node_visits[visit_key] = next_visit
            return next_visit

    def register_interrupt_id(self, interrupt_id: str) -> None:
        with self.visit_lock:
            if interrupt_id in self.seen_interrupt_ids:
                msg = f"Duplicate interrupt_id '{interrupt_id}' cannot be reused"
                raise ValueError(msg)
            self.seen_interrupt_ids.add(interrupt_id)


class _AttemptScope:
    def __init__(
        self,
        session: RunSession,
        workflow: Workflow,
        node: Node,
        local_ctx: WorkflowContext,
        *,
        path: Sequence[str],
        visit: int,
        item_index: int | None,
        held_tokens: list[_HeldToken],
    ) -> None:
        self.session = session
        self.workflow = workflow
        self.node = node
        self.local_ctx = local_ctx
        self.path = tuple(path)
        self.visit = visit
        self.item_index = item_index
        self.held_tokens = held_tokens
        self.call_ordinal = 0
        self.seen_explicit_ids: set[str] = set()
        self.replay_deltas: dict[str, DynamicRunRecord] = {}
        self.visit_updates: dict[str, int] = {}
        self.child_state_delta = StateDelta(updated={}, deleted=())
        self.last_use_as_output: tuple[bool, Any] = (False, None)
        self.dynamic_parent_path = [*path, node.name]

    async def run_dynamic_node(
        self,
        target: str | Node,
        child_input: Any = None,
        *,
        run_id: str | None = None,
        use_as_output: bool = False,
        use_sub_branch: bool = False,
    ) -> Any:
        if not self.node.rerun_on_resume:
            msg = f"Node '{self.node.name}' must set rerun_on_resume=True to call ctx.run_node()"
            raise RuntimeError(msg)

        resolved_target = self._resolve_target(target)
        call_id = self._next_call_id(run_id)
        r_key = replay_key(self.dynamic_parent_path, self.visit, self.item_index, call_id, resolved_target.name)
        existing_record = self.local_ctx.replay_log.get(r_key) or self.session.root_ctx.replay_log.get(r_key)
        if existing_record is not None:
            if existing_record.status == "failed":
                raise RuntimeError(existing_record.error or f"Dynamic node '{resolved_target.name}' failed")
            if use_as_output:
                self.last_use_as_output = (True, existing_record.output)
            return existing_record.output

        resumed_child_visit: int | None = None
        paused_dyn = find_dynamic_interrupt_frame(self.session.root_ctx.frames, r_key)
        if paused_dyn is not None:
            paused_key, paused_frame = paused_dyn
            paused_intr_id = paused_frame.get("interrupt_id")
            if paused_intr_id is not None and paused_intr_id in self.session.root_ctx.resume_inputs:
                if not resolved_target.rerun_on_resume:
                    answer = self.session.root_ctx.resume_inputs[paused_intr_id]
                    record = DynamicRunRecord(
                        run_id=r_key,
                        parent_node=self.node.name,
                        target_node=resolved_target.name,
                        status="completed",
                        output=answer,
                        use_as_output=use_as_output,
                        use_sub_branch=use_sub_branch,
                    )
                    self.local_ctx.replay_log[r_key] = record
                    self.replay_deltas[r_key] = record
                    self.session.root_ctx.frames.pop(paused_key, None)
                    if use_as_output:
                        self.last_use_as_output = (True, answer)
                    return answer
                if isinstance(self.session.root_ctx.frames, _FrameStore):
                    parsed_paused = self.session.root_ctx.frames.parsed_key(paused_key)
                    if parsed_paused is not None:
                        resumed_child_visit = parsed_paused[2]
                else:
                    decoded_paused = decode_json(paused_key)
                    if (
                        isinstance(decoded_paused, list)
                        and len(decoded_paused) == 4
                        and isinstance(decoded_paused[2], int)
                    ):
                        resumed_child_visit = decoded_paused[2]
                self.session.root_ctx.frames.pop(paused_key, None)
            elif isinstance(resolved_target, Workflow):
                if isinstance(self.session.root_ctx.frames, _FrameStore):
                    parsed_paused = self.session.root_ctx.frames.parsed_key(paused_key)
                    if parsed_paused is not None:
                        resumed_child_visit = parsed_paused[2]
                else:
                    decoded_paused = decode_json(paused_key)
                    if (
                        isinstance(decoded_paused, list)
                        and len(decoded_paused) == 4
                        and isinstance(decoded_paused[2], int)
                    ):
                        resumed_child_visit = decoded_paused[2]
                self.session.root_ctx.frames.pop(paused_key, None)

        childvisit_key = visit_key(self.path, resolved_target.name)
        if resumed_child_visit is None:
            child_visit = self.session.increment_visit(childvisit_key, self.workflow.max_node_visits)
            self.visit_updates[childvisit_key] = child_visit
        else:
            child_visit = resumed_child_visit

        child_nested_path = (*self.dynamic_parent_path, f"{resolved_target.name}@{r_key}")
        async with _release_temporarily(self.held_tokens):
            try:
                child_outcome, child_delta, child_replays, child_visits = await _execute_node_with_retries(
                    self.session,
                    self.workflow,
                    resolved_target,
                    child_input,
                    path=child_nested_path,
                    visit=child_visit,
                    item_index=None,
                    resumed=resumed_child_visit is not None,
                    base_state=dict(self.local_ctx.state),
                    base_outputs=dict(self.local_ctx.node_outputs),
                    base_replay=dict(self.local_ctx.replay_log),
                )
            except WorkflowInterrupt as intr:
                self.local_ctx.replay_log.update(intr.replay_records)
                self.replay_deltas.update(intr.replay_records)
                self.visit_updates.update(intr.visit_updates)
                if not use_sub_branch:
                    self.child_state_delta = merge_state_delta(self.child_state_delta, intr.state_delta)
                    apply_state_delta(self.local_ctx.state, intr.state_delta)
                child_frame_id = frame_key(self.dynamic_parent_path, resolved_target.name, child_visit, self.item_index)
                merged_frames = dict(intr.frames)
                if intr.interrupts and not isinstance(resolved_target, Workflow):
                    merged_frames[child_frame_id] = {
                        **empty_frame(child_input, status="paused"),
                        "interrupt_id": intr.interrupts[0].interrupt_id,
                        "replay_key": r_key,
                    }
                elif isinstance(resolved_target, Workflow):
                    merged_frames[child_frame_id] = {
                        **empty_frame(child_input, status="paused"),
                        "child_frame_keys": list(intr.child_frame_keys),
                        "replay_key": r_key,
                    }
                raise WorkflowInterrupt(
                    interrupts=intr.interrupts,
                    frames=merged_frames,
                    replay_records=dict(self.replay_deltas),
                    visit_updates=dict(self.visit_updates),
                    state_delta=self.child_state_delta,
                    child_frame_keys=(*intr.child_frame_keys, *merged_frames.keys()),
                ) from None
            except Exception as exc:
                err_msg = error_message(exc)
                failed_record = DynamicRunRecord(
                    run_id=r_key,
                    parent_node=self.node.name,
                    target_node=resolved_target.name,
                    status="failed",
                    error=err_msg,
                    use_as_output=use_as_output,
                    use_sub_branch=use_sub_branch,
                )
                self.local_ctx.replay_log[r_key] = failed_record
                self.replay_deltas[r_key] = failed_record
                raise

        self.local_ctx.replay_log.update(child_replays)
        self.replay_deltas.update(child_replays)
        self.visit_updates.update(child_visits)
        if not use_sub_branch:
            apply_state_delta(self.local_ctx.state, child_delta)
            self.child_state_delta = merge_state_delta(self.child_state_delta, child_delta)

        record = DynamicRunRecord(
            run_id=r_key,
            parent_node=self.node.name,
            target_node=resolved_target.name,
            status="completed",
            output=child_outcome,
            use_as_output=use_as_output,
            use_sub_branch=use_sub_branch,
        )
        self.local_ctx.replay_log[r_key] = record
        self.replay_deltas[r_key] = record
        if use_as_output:
            self.last_use_as_output = (True, child_outcome)
        return child_outcome

    async def run_nested_workflow(
        self,
        child_workflow: Workflow,
        caller_ctx: WorkflowContext,
        child_input: Any,
    ) -> Any:
        child_path = self.path
        if not self.path or self.path[-1] != child_workflow.name:
            child_path = (*self.path, child_workflow.name)
        child_ctx = build_local_context(
            caller_ctx,
            state=dict(caller_ctx.state),
            node_outputs={},
        )
        child_ctx.workflow_name = child_workflow.name
        child_ctx.input = child_input
        child_ctx.last_output = None
        child_ctx.ready = ()

        root_frames = self.session.root_ctx.frames
        if isinstance(root_frames, _FrameStore):
            has_paused_child = any(
                frame.get("status") in ("paused", "ready", "running")
                for _k, _parsed, frame in root_frames.iter_prefix(child_path)
            )
        else:
            child_path_list = list(child_path)
            has_paused_child = any(
                isinstance((decoded := decode_json(k)), list)
                and len(decoded) == 4
                and isinstance(decoded[0], list)
                and decoded[0][: len(child_path)] == child_path_list
                and frame.get("status") in ("paused", "ready", "running")
                for k, frame in root_frames.items()
            )
        child_ctx.completed_nodes = set()
        child_ctx.failed_nodes = set()
        child_ctx.skipped_nodes = set()
        child_ctx.active_routes = {}
        child_ctx.node_errors = {}
        if not has_paused_child:
            clear_frames_for_prefix(root_frames, child_path)
        elif isinstance(root_frames, _FrameStore):
            for _key, parsed, frame in root_frames.iter_path(child_path):
                if parsed[3] is not None:
                    continue
                node_name = parsed[1]
                frame_status = frame.get("status")
                if frame_status == "completed":
                    child_ctx.completed_nodes.add(node_name)
                    if "output" in frame:
                        child_ctx.node_outputs[node_name] = frame["output"]
                elif frame_status == "skipped":
                    child_ctx.skipped_nodes.add(node_name)
                elif frame_status == "failed":
                    child_ctx.failed_nodes.add(node_name)
        else:
            child_path_list = list(child_path)
            for key, frame in root_frames.items():
                decoded = decode_json(key)
                if (
                    isinstance(decoded, list)
                    and len(decoded) == 4
                    and decoded[0] == child_path_list
                    and isinstance(decoded[1], str)
                    and decoded[3] is None
                ):
                    node_name = decoded[1]
                    frame_status = frame.get("status")
                    if frame_status == "completed":
                        child_ctx.completed_nodes.add(node_name)
                        if "output" in frame:
                            child_ctx.node_outputs[node_name] = frame["output"]
                    elif frame_status == "skipped":
                        child_ctx.skipped_nodes.add(node_name)
                    elif frame_status == "failed":
                        child_ctx.failed_nodes.add(node_name)
        child_ctx.frames = root_frames

        async def _child_commit(updated_child_ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
            _ = changed
            async with self.session.commit_lock:
                if updated_child_ctx.frames is not self.session.root_ctx.frames:
                    self.session.root_ctx.frames.update(updated_child_ctx.frames)
                self.session.root_ctx.replay_log.update(updated_child_ctx.replay_log)
                self.session.root_ctx.pending_interrupts.update(updated_child_ctx.pending_interrupts)
                await self.session.commit_fn(self.session.root_ctx, ())

        child_session = (
            self.session.with_child_limiter(child_workflow.max_concurrency)
            if child_workflow.max_concurrency is not None
            else self.session
        )
        async with _release_temporarily(self.held_tokens):
            await self.session.drive_graph_fn(
                child_session,
                child_workflow,
                child_ctx,
                path=child_path,
                commit_fn=_child_commit,
            )

        child_state_delta = compute_state_delta(caller_ctx.state, child_ctx.state)
        self.local_ctx.replay_log.update(child_ctx.replay_log)
        self.replay_deltas.update(child_ctx.replay_log)
        apply_state_delta(self.local_ctx.state, child_state_delta)

        if child_ctx.status == "paused":
            if isinstance(child_ctx.frames, _FrameStore):
                child_keys = tuple(k for k, _parsed, _frame in child_ctx.frames.iter_prefix(child_path))
            else:
                child_path_list = list(child_path)
                child_keys = tuple(
                    k
                    for k in child_ctx.frames
                    if isinstance((decoded := decode_json(k)), list)
                    and len(decoded) == 4
                    and isinstance(decoded[0], list)
                    and decoded[0][: len(child_path)] == child_path_list
                )
            new_interrupts = tuple(
                intr
                for iid, intr in child_ctx.pending_interrupts.items()
                if iid not in self.session.root_ctx.pending_interrupts
            )
            raise WorkflowInterrupt(
                interrupts=new_interrupts,
                frames={k: child_ctx.frames[k] for k in child_keys if k in child_ctx.frames},
                replay_records=dict(self.replay_deltas),
                visit_updates=dict(self.visit_updates),
                state_delta=child_state_delta,
                child_frame_keys=child_keys,
            )

        if child_ctx.status == "failed":
            first_err = next(iter(child_ctx.node_errors.values()), f"Nested workflow '{child_workflow.name}' failed")
            raise RuntimeError(first_err)

        return child_ctx.last_output

    def _resolve_target(self, target: str | Node) -> Node:
        raw_target = cast("object", target)
        if isinstance(raw_target, str):
            resolved = self.workflow.nodes.get(raw_target)
            if resolved is None:
                msg = f"Unknown workflow node '{raw_target}' in workflow '{self.workflow.name}'"
                raise ValueError(msg)
            return resolved
        if isinstance(raw_target, Node):
            return raw_target
        msg = f"ctx.run_node target must be a node name or Node instance, got {type(target).__name__}"
        raise TypeError(msg)

    def _next_call_id(self, run_id: str | None) -> str | int:
        if run_id is not None:
            raw_run_id = cast("object", run_id)
            if not isinstance(raw_run_id, str) or not raw_run_id.strip():
                msg = "ctx.run_node run_id must be a non-empty string when provided"
                raise ValueError(msg)
            if run_id in self.seen_explicit_ids:
                msg = f"Duplicate ctx.run_node run_id '{run_id}' in visit {self.visit}"
                raise ValueError(msg)
            self.seen_explicit_ids.add(run_id)
            return run_id
        current = self.call_ordinal
        self.call_ordinal += 1
        return current


@asynccontextmanager
async def _held_limiters(limiters: Sequence[CapacityLimiter]) -> AsyncIterator[list[_HeldToken]]:
    held: list[_HeldToken] = []
    try:
        for limiter in limiters:
            await limiter.acquire()
            held.append(_HeldToken(limiter, held=True))
        yield held
    finally:
        for entry in reversed(held):
            if entry.held:
                entry.limiter.release()
                entry.held = False


@asynccontextmanager
async def _release_temporarily(held: Sequence[_HeldToken]) -> AsyncIterator[None]:
    released: list[_HeldToken] = []
    for entry in reversed(held):
        if entry.held:
            entry.limiter.release()
            entry.held = False
            released.append(entry)
    try:
        yield
    finally:
        for entry in reversed(released):
            await entry.limiter.acquire()
            entry.held = True


async def _run_node_attempt(
    session: RunSession,
    workflow: Workflow,
    node: Node,
    node_input: Any,
    *,
    path: Sequence[str],
    visit: int,
    item_index: int | None,
    held_tokens: list[_HeldToken],
    base_state: dict[str, Any],
    base_outputs: dict[str, Any],
    base_replay: dict[str, DynamicRunRecord],
) -> tuple[Any, StateDelta, dict[str, DynamicRunRecord], dict[str, int]]:
    local_ctx = build_local_context(
        session.root_ctx,
        state=base_state,
        node_outputs=base_outputs,
        replay_log=base_replay,
    )
    scope = _AttemptScope(
        session,
        workflow,
        node,
        local_ctx,
        path=path,
        visit=visit,
        item_index=item_index,
        held_tokens=held_tokens,
    )
    local_ctx._node_runner = scope.run_dynamic_node
    local_ctx._workflow_runner = scope.run_nested_workflow

    span_cm = (
        session.engine.telemetry.span_workflow_step(workflow.name, session.root_ctx.run_id, node.name)
        if session.engine.telemetry is not None
        else nullcontext()
    )
    async with fail_after(node.timeout_seconds):
        with span_cm:
            if isinstance(node, Workflow):
                outcome = await scope.run_nested_workflow(node, local_ctx, node_input)
            else:
                outcome = await node.run(local_ctx, node_input)

    if isinstance(outcome, RequestInput):
        session.register_interrupt_id(outcome.interrupt_id)
        compiled_schema = compile_response_schema(outcome.response_schema)
        pending = PendingInterrupt(
            interrupt_id=outcome.interrupt_id,
            node_name=node.name,
            message=outcome.message,
            payload=dict(outcome.payload),
            response_schema=compiled_schema,
        )
        f_key = frame_key(path, node.name, visit, item_index)
        raise WorkflowInterrupt(
            interrupts=(pending,),
            frames={
                f_key: {
                    **empty_frame(node_input, status="paused"),
                    "interrupt_id": outcome.interrupt_id,
                }
            },
            replay_records=scope.replay_deltas,
            visit_updates=scope.visit_updates,
            state_delta=scope.child_state_delta,
        )

    if outcome is None and scope.last_use_as_output[0]:
        outcome = scope.last_use_as_output[1]

    state_delta = compute_state_delta(base_state, local_ctx.state)
    return (outcome, state_delta, scope.replay_deltas, scope.visit_updates)


async def _execute_node_with_retries(
    session: RunSession,
    workflow: Workflow,
    node: Node,
    node_input: Any,
    *,
    path: Sequence[str],
    visit: int,
    item_index: int | None,
    resumed: bool,
    base_state: dict[str, Any],
    base_outputs: dict[str, Any],
    base_replay: dict[str, DynamicRunRecord],
) -> tuple[Any, StateDelta, dict[str, DynamicRunRecord], dict[str, int]]:
    if (
        node.parallel_worker
        and item_index is None
        and isinstance(node_input, Sequence)
        and not isinstance(node_input, (str, bytes, bytearray))
    ):
        return await _execute_parallel_worker(
            session,
            workflow,
            node,
            list(node_input),
            path=path,
            visit=visit,
            resumed=resumed,
            base_state=base_state,
            base_outputs=base_outputs,
            base_replay=base_replay,
        )

    retry_cfg: RetryConfig | None = node.retry_config or workflow.retry_config
    max_attempts = retry_cfg.max_attempts if retry_cfg is not None else 1

    limiters: list[CapacityLimiter] = [] if isinstance(node, Workflow) else list(session.limiters)

    last_exc: Exception | None = None
    attempt_replay = base_replay if max_attempts == 1 else dict(base_replay)

    async with _held_limiters(limiters) as held_tokens:
        for attempt in range(1, max_attempts + 1):
            try:
                return await _run_node_attempt(
                    session,
                    workflow,
                    node,
                    node_input,
                    path=path,
                    visit=visit,
                    item_index=item_index,
                    held_tokens=held_tokens,
                    base_state=base_state,
                    base_outputs=base_outputs,
                    base_replay=attempt_replay,
                )
            except Exception as exc:
                last_exc = exc
                if attempt >= max_attempts or retry_cfg is None:
                    raise
                if retry_cfg.should_retry is not None and not retry_cfg.should_retry(exc, attempt):
                    raise
                if retry_cfg.get_retry_delay is not None:
                    delay = max(0.0, float(retry_cfg.get_retry_delay(exc, attempt)))
                else:
                    delay = min(
                        retry_cfg.max_delay,
                        retry_cfg.initial_delay * (retry_cfg.backoff_multiplier ** (attempt - 1)),
                    )
                if delay > 0:
                    async with _release_temporarily(held_tokens):
                        await asyncio.sleep(delay)

    assert last_exc is not None
    raise last_exc


async def _execute_parallel_worker(
    session: RunSession,
    workflow: Workflow,
    node: Node,
    items: list[Any],
    *,
    path: Sequence[str],
    visit: int,
    resumed: bool,
    base_state: dict[str, Any],
    base_outputs: dict[str, Any],
    base_replay: dict[str, DynamicRunRecord],
) -> tuple[list[Any], StateDelta, dict[str, DynamicRunRecord], dict[str, int]]:
    if not items:
        return ([], StateDelta(updated={}, deleted=()), {}, {})

    parent_f_key = frame_key(path, node.name, visit, None)
    existing_parent = session.root_ctx.frames.get(parent_f_key, {}) if resumed else {}
    worker_outputs: dict[str, Any] = dict(existing_parent.get("worker_outputs", {}))
    worker_deltas: dict[int, StateDelta] = {}
    merged_replays: dict[str, DynamicRunRecord] = {}
    merged_visits: dict[str, int] = {}
    collected_interrupts: list[PendingInterrupt] = []
    collected_frames: dict[str, dict[str, Any]] = {}
    worker_errors: list[Exception] = []

    worker_limiter = (
        CapacityLimiter(require_positive_int(node.max_parallel_workers, "max_parallel_workers"))
        if node.max_parallel_workers is not None
        else None
    )
    lock = asyncio.Lock()
    stop_spawning = False

    async def _run_item(idx: int, item: Any) -> None:
        nonlocal stop_spawning
        idx_str = str(idx)
        if idx_str in worker_outputs:
            return

        item_f_key = frame_key(path, node.name, visit, idx)
        item_frame = session.root_ctx.frames.get(item_f_key) if resumed else None
        if item_frame is not None and item_frame.get("status") == "paused":
            intr_id = item_frame.get("interrupt_id")
            if intr_id is not None and intr_id in session.root_ctx.resume_inputs and not node.rerun_on_resume:
                worker_outputs[idx_str] = session.root_ctx.resume_inputs[intr_id]
                session.root_ctx.frames.pop(item_f_key, None)
                return

        worker_limiters = [worker_limiter] if worker_limiter is not None else []
        async with _held_limiters(worker_limiters):
            if stop_spawning:
                return
            await checkpoint()
            try:
                out, delta, replays, visits = await _execute_node_with_retries(
                    session,
                    workflow,
                    node,
                    item,
                    path=path,
                    visit=visit,
                    item_index=idx,
                    resumed=item_frame is not None,
                    base_state=dict(base_state),
                    base_outputs=dict(base_outputs),
                    base_replay=dict(base_replay),
                )
            except WorkflowInterrupt as intr:
                async with lock:
                    stop_spawning = True
                    collected_interrupts.extend(intr.interrupts)
                    collected_frames.update(intr.frames)
                    merged_replays.update(intr.replay_records)
                    merged_visits.update(intr.visit_updates)
                return
            except Exception as exc:
                _LOGGER.debug("Parallel worker %s[%d] failed: %s", node.name, idx, exc, exc_info=True)
                async with lock:
                    stop_spawning = True
                    worker_errors.append(exc)
                return

        async with lock:
            session.root_ctx.frames.pop(item_f_key, None)
            worker_outputs[idx_str] = out
            worker_deltas[idx] = delta
            merged_replays.update(replays)
            merged_visits.update(visits)

    async with TaskGroup() as tg:
        for idx, item in enumerate(items):
            if stop_spawning:
                break
            if str(idx) in worker_outputs:
                continue
            tg.start_soon(_run_item, idx, item)

    if worker_errors:
        raise worker_errors[0]

    if collected_interrupts:
        paused_delta = StateDelta(updated={}, deleted=())
        for idx in sorted(worker_deltas):
            paused_delta = merge_state_delta(paused_delta, worker_deltas[idx])
        collected_frames[parent_f_key] = {
            **empty_frame(items, status="paused"),
            "worker_outputs": worker_outputs,
            "is_parallel_worker": True,
        }
        raise WorkflowInterrupt(
            interrupts=tuple(collected_interrupts),
            frames=collected_frames,
            replay_records=merged_replays,
            visit_updates=merged_visits,
            state_delta=paused_delta,
            worker_outputs=worker_outputs,
            is_parallel_worker=True,
        )

    combined_delta = StateDelta(updated={}, deleted=())
    for idx in sorted(worker_deltas):
        combined_delta = merge_state_delta(combined_delta, worker_deltas[idx])

    ordered_results = [worker_outputs[str(idx)] for idx in range(len(items))]
    return (ordered_results, combined_delta, merged_replays, merged_visits)


async def node_worker(
    session: RunSession,
    workflow: Workflow,
    ctx: WorkflowContext,
    node: Node,
    ready_work: ReadyWork,
    path: Sequence[str],
    send_stream: MemorySendStream[NodeCompletion],
) -> None:
    try:
        output, state_delta, replays, visits = await _execute_node_with_retries(
            session,
            workflow,
            node,
            ready_work.node_input,
            path=path,
            visit=ready_work.visit,
            item_index=None,
            resumed=ready_work.resumed,
            base_state=dict(ctx.state),
            base_outputs=dict(ctx.node_outputs),
            base_replay=dict(ctx.replay_log),
        )
    except WorkflowInterrupt as intr:
        await send_stream.send(
            NodeCompletion(
                node_name=node.name,
                visit=ready_work.visit,
                status="paused",
                state_delta=intr.state_delta,
                replay_records=intr.replay_records,
                visit_updates=intr.visit_updates,
                interrupts=intr.interrupts,
                frame_updates=intr.frames,
                child_frame_keys=intr.child_frame_keys,
                worker_outputs=intr.worker_outputs,
                is_parallel_worker=intr.is_parallel_worker,
            )
        )
        return
    except Exception as exc:
        _LOGGER.debug("Workflow node '%s' failed: %s", node.name, exc, exc_info=True)
        await send_stream.send(
            NodeCompletion(
                node_name=node.name,
                visit=ready_work.visit,
                status="failed",
                error=error_message(exc),
                state_delta=StateDelta(updated={}, deleted=()),
                replay_records={},
                visit_updates={},
                exception=exc,
            )
        )
        return

    await send_stream.send(
        NodeCompletion(
            node_name=node.name,
            visit=ready_work.visit,
            status="completed",
            output=output,
            state_delta=state_delta,
            replay_records=replays,
            visit_updates=visits,
        )
    )
