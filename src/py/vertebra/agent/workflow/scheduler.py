"""Event-driven graph scheduler, dynamic child replay, retries, and interrupt handling."""

import asyncio
import math
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from functools import partial
from typing import TYPE_CHECKING, Any

from vertebra.agent.workflow._runner import RunSession, node_worker
from vertebra.agent.workflow._schema import validate_json_schema
from vertebra.agent.workflow._topology import (
    GraphTopology,
    NodeCompletion,
    ReadyWork,
    StateDelta,
    apply_state_delta,
    empty_frame,
    error_message,
    find_latest_node_frame,
    frame_key,
    node_input_from_arrivals,
    replay_key,
    visit_key,
)
from vertebra.agent.workflow.graph import (
    DEFAULT_ROUTE,
    RouteResult,
    Workflow,
    WorkflowContext,
    _FrameStore,
    route_token,
)
from vertebra.agent.workflow.nodes import JoinNode
from vertebra.utils.concurrency import (
    CapacityLimiter,
    MemoryReceiveStream,
    MemorySendStream,
    TaskGroup,
    WouldBlock,
    checkpoint,
    create_memory_channel,
)
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from vertebra.agent.workflow.plan import WorkflowEngine

__all__ = (
    "drive",
    "frame_key",
    "replay_key",
    "validate_json_schema",
)


async def drive(
    engine: "WorkflowEngine",
    workflow: Workflow,
    ctx: WorkflowContext,
    *,
    commit: Callable[[WorkflowContext, tuple[str, ...]], Awaitable[None]],
) -> None:
    """Execute a graph ``Workflow`` using event-driven scheduling, retries, and replay."""
    effective_limit = (
        min(workflow.max_concurrency, engine.max_concurrent_steps)
        if workflow.max_concurrency is not None
        else engine.max_concurrent_steps
    )
    limiter = CapacityLimiter(effective_limit)
    session = RunSession(engine, ctx, (limiter,), commit, _drive_graph)
    await _drive_graph(session, workflow, ctx, path=(), commit_fn=commit)


class _GraphDriver:
    def __init__(
        self,
        session: RunSession,
        workflow: Workflow,
        ctx: WorkflowContext,
        path: Sequence[str],
        commit_fn: Callable[[WorkflowContext, tuple[str, ...]], Awaitable[None]],
    ) -> None:
        self.session = session
        self.workflow = workflow
        self.ctx = ctx
        self.path = tuple(path)
        self.commit_fn = commit_fn
        self.topology = GraphTopology(workflow)
        self.ready_queue: list[ReadyWork] = []
        self.paused_requested = False

    def initialize(self) -> list[NodeCompletion]:
        """Populate initial or resumed work items and return any immediately resolved completions."""
        resolved_completions: list[NodeCompletion] = []
        if isinstance(self.ctx.frames, _FrameStore):
            has_existing_at_path = self.ctx.frames.has_path(self.path)
        else:
            target_path = list(self.path)
            has_existing_at_path = any(
                isinstance((decoded := decode_json(key)), list) and len(decoded) == 4 and decoded[0] == target_path
                for key in self.ctx.frames
            )

        if not has_existing_at_path:
            if self.ctx.completed_nodes or self.ctx.skipped_nodes:
                for node_name in self.workflow.nodes:
                    if node_name in self.ctx.completed_nodes:
                        visit = max(1, self.session.root_ctx.node_visits.get(visit_key(self.path, node_name), 1))
                        self.ctx.set_frame(self.path, node_name, visit, empty_frame(status="completed"))
                    elif node_name in self.ctx.skipped_nodes:
                        visit = max(1, self.session.root_ctx.node_visits.get(visit_key(self.path, node_name), 1))
                        self.ctx.set_frame(self.path, node_name, visit, empty_frame(status="skipped"))
                for node_name in self.workflow.nodes:
                    if node_name in self.ctx.completed_nodes:
                        self._route_outputs(node_name, self.ctx.node_outputs.get(node_name))
                for start_name in self.workflow.start_nodes:
                    if start_name in self.ctx.completed_nodes or start_name in self.ctx.skipped_nodes:
                        continue
                    visit = self._next_visit(start_name)
                    self.ctx.set_frame(self.path, start_name, visit, empty_frame(self.ctx.input, status="ready"))
                    self.ready_queue.append(
                        ReadyWork(node_name=start_name, node_input=self.ctx.input, visit=visit, resumed=False)
                    )
                return resolved_completions
            for start_name in self.workflow.start_nodes:
                if start_name in self.ctx.completed_nodes:
                    continue
                visit = self._next_visit(start_name)
                self.ctx.set_frame(self.path, start_name, visit, empty_frame(self.ctx.input, status="ready"))
                self.ready_queue.append(
                    ReadyWork(node_name=start_name, node_input=self.ctx.input, visit=visit, resumed=False)
                )
            return resolved_completions

        for node_name, node_obj in self.workflow.nodes.items():
            latest = find_latest_node_frame(self.ctx.frames, self.path, node_name)
            if latest is None:
                continue
            visit, _f_key, frame = latest
            status = frame.get("status")
            if status == "paused":
                intr_id = frame.get("interrupt_id")
                if intr_id is not None:
                    if intr_id not in self.ctx.resume_inputs:
                        self.paused_requested = True
                        continue
                    if not node_obj.rerun_on_resume:
                        answer = self.ctx.resume_inputs[intr_id]
                        frame["interrupt_id"] = None
                        resolved_completions.append(
                            NodeCompletion(
                                node_name=node_name,
                                visit=visit,
                                status="completed",
                                output=answer,
                                state_delta=StateDelta(updated={}, deleted=()),
                                replay_records={},
                                visit_updates={},
                            )
                        )
                        continue
                    frame["interrupt_id"] = None
                self.ready_queue.append(
                    ReadyWork(
                        node_name=node_name,
                        node_input=frame.get("input"),
                        visit=visit,
                        resumed=True,
                    )
                )
            elif status == "ready":
                self.ready_queue.append(
                    ReadyWork(
                        node_name=node_name,
                        node_input=frame.get("input"),
                        visit=visit,
                        resumed=False,
                    )
                )
        return resolved_completions

    def apply_completions(self, completions: list[NodeCompletion]) -> tuple[str, ...]:
        """Apply drained completions in graph order and return changed output node names."""
        ordered = sorted(completions, key=lambda item: self.topology.node_order[item.node_name])
        changed_outputs: list[str] = []
        for item in ordered:
            self.ctx.replay_log.update(item.replay_records)
            self.session.root_ctx.replay_log.update(item.replay_records)
            self.session.root_ctx.node_visits.update(item.visit_updates)
            if self.ctx is not self.session.root_ctx:
                self.ctx.node_visits.update(item.visit_updates)

            _f_key, frame = self.ctx.get_or_create_frame(self.path, item.node_name, item.visit, empty_frame)

            if item.status == "completed":
                apply_state_delta(self.ctx.state, item.state_delta)
                payload = self._route_outputs(item.node_name, item.output)
                self.ctx.completed_nodes.add(item.node_name)
                self.ctx.skipped_nodes.discard(item.node_name)
                self.ctx.node_outputs[item.node_name] = payload
                self.ctx.last_output = payload
                frame["status"] = "completed"
                if self.path:
                    frame["output"] = payload
                changed_outputs.append(item.node_name)
            elif item.status == "paused":
                self.paused_requested = True
                apply_state_delta(self.ctx.state, item.state_delta)
                for intr in item.interrupts:
                    self.ctx.pending_interrupts[intr.interrupt_id] = intr
                    self.session.root_ctx.pending_interrupts[intr.interrupt_id] = intr
                self.ctx.frames.update(item.frame_updates)
                frame["status"] = "paused"
                if item.child_frame_keys:
                    frame["child_frame_keys"] = list(item.child_frame_keys)
                if item.worker_outputs:
                    frame["worker_outputs"] = dict(item.worker_outputs)
                if item.is_parallel_worker:
                    frame["is_parallel_worker"] = True
                if item.interrupts and not item.child_frame_keys and not item.is_parallel_worker:
                    frame["interrupt_id"] = item.interrupts[0].interrupt_id
            elif item.status == "failed":
                self.ctx.failed_nodes.add(item.node_name)
                self.ctx.node_errors[item.node_name] = item.error or "Node execution failed"
                if self.ctx._last_exception is None and item.exception is not None:
                    self.ctx._last_exception = item.exception
                self.ctx.status = "failed"
                frame["status"] = "failed"
                self._mark_failed_downstream(item.node_name)

        return tuple(dict.fromkeys(changed_outputs))

    def _next_visit(self, node_name: str) -> int:
        v_key = visit_key(self.path, node_name)
        return self.session.root_ctx.node_visits.get(v_key, 0) + 1

    def _get_collecting_frame(self, node_name: str) -> tuple[int, str, dict[str, Any]]:
        latest = find_latest_node_frame(self.ctx.frames, self.path, node_name)
        if latest is not None:
            return latest
        next_visit = self._next_visit(node_name)
        frame = empty_frame(status="collecting")
        f_key = self.ctx.set_frame(self.path, node_name, next_visit, frame)
        return (next_visit, f_key, frame)

    def _reset_loop_subgraph(self, back_source: str, back_target: str) -> None:
        cycle_nodes = self.topology.cycle_bodies[(back_source, back_target)]
        for c_node in cycle_nodes:
            self.ctx.skipped_nodes.discard(c_node)
            next_visit = self._next_visit(c_node)
            self.ctx.set_frame(self.path, c_node, next_visit, empty_frame(status="collecting"))

        for tgt_name, edges in self.topology.incoming.items():
            if tgt_name in cycle_nodes:
                continue
            latest = find_latest_node_frame(self.ctx.frames, self.path, tgt_name)
            if latest is None or latest[2].get("status") not in ("collecting", "skipped"):
                continue
            frame = latest[2]
            unreachable = [idx for idx in frame.get("unreachable", []) if edges[idx].source_name not in cycle_nodes]
            arrivals = {
                idx_str: val
                for idx_str, val in frame.get("arrivals", {}).items()
                if edges[int(idx_str)].source_name not in cycle_nodes
            }
            frame["unreachable"] = unreachable
            frame["arrivals"] = arrivals
            if frame.get("status") == "skipped":
                frame["status"] = "collecting"
                self.ctx.skipped_nodes.discard(tgt_name)

    def _evaluate_target_readiness(self, target_name: str, *, allow_back_edge_trigger: bool = False) -> None:
        node = self.workflow.nodes[target_name]
        incoming_edges = self.topology.incoming[target_name]
        if not incoming_edges:
            return
        visit, f_key, frame = self._get_collecting_frame(target_name)
        if frame.get("status") != "collecting":
            return

        arrivals: dict[str, Any] = frame.get("arrivals", {})
        unreachable_set: set[int] = set(frame.get("unreachable", []))
        failed_set: set[int] = set(frame.get("failed", []))
        forward_indices = self.topology.forward_incoming_indices(target_name)

        if allow_back_edge_trigger:
            node_input = node_input_from_arrivals(node, incoming_edges, arrivals)
            frame["input"] = node_input
            frame["status"] = "ready"
            self.ctx.skipped_nodes.discard(target_name)
            self.ready_queue.append(ReadyWork(node_name=target_name, node_input=node_input, visit=visit))
            return

        if isinstance(node, JoinNode) and node.mode == "any":
            if arrivals:
                node_input = node_input_from_arrivals(node, incoming_edges, arrivals)
                frame["input"] = node_input
                frame["status"] = "ready"
                self.ctx.skipped_nodes.discard(target_name)
                self.ready_queue.append(ReadyWork(node_name=target_name, node_input=node_input, visit=visit))
                return
            if forward_indices and all(idx in unreachable_set for idx in forward_indices):
                self._mark_node_skipped(target_name, f_key, frame)
            return

        check_indices = forward_indices or tuple(range(len(incoming_edges)))
        if any(idx in failed_set for idx in check_indices):
            return
        arrived_forward = [idx for idx in check_indices if str(idx) in arrivals]
        if all(str(idx) in arrivals or idx in unreachable_set for idx in check_indices):
            if arrived_forward:
                node_input = node_input_from_arrivals(node, incoming_edges, arrivals)
                frame["input"] = node_input
                frame["status"] = "ready"
                self.ctx.skipped_nodes.discard(target_name)
                self.ready_queue.append(ReadyWork(node_name=target_name, node_input=node_input, visit=visit))
            elif forward_indices:
                self._mark_node_skipped(target_name, f_key, frame)

    def _mark_node_skipped(self, node_name: str, f_key: str, frame: dict[str, Any]) -> None:
        frame["status"] = "skipped"
        self.ctx.frames[f_key] = frame
        if node_name not in self.ctx.completed_nodes:
            self.ctx.skipped_nodes.add(node_name)
        queue: deque[str] = deque([node_name])
        while queue:
            curr = queue.popleft()
            for out_idx in range(len(self.topology.outgoing[curr])):
                tgt_name, in_idx = self.topology.outgoing_targets[(curr, out_idx)]
                if (tgt_name, in_idx) in self.topology.back_edges:
                    continue
                tgt_visit, tgt_f_key, tgt_frame = self._get_collecting_frame(tgt_name)
                if tgt_frame.get("status") != "collecting":
                    continue
                unreach = tgt_frame.setdefault("unreachable", [])
                if in_idx not in unreach:
                    unreach.append(in_idx)
                tgt_node = self.workflow.nodes[tgt_name]
                forward_indices = self.topology.forward_incoming_indices(tgt_name)
                arrivals = tgt_frame.get("arrivals", {})
                failed = tgt_frame.get("failed", [])
                if not forward_indices or any(idx in failed for idx in forward_indices):
                    continue
                if isinstance(tgt_node, JoinNode) and tgt_node.mode == "any":
                    if not arrivals and all(idx in unreach for idx in forward_indices):
                        tgt_frame["status"] = "skipped"
                        self.ctx.frames[tgt_f_key] = tgt_frame
                        if tgt_name not in self.ctx.completed_nodes:
                            self.ctx.skipped_nodes.add(tgt_name)
                        queue.append(tgt_name)
                elif all(str(idx) in arrivals or idx in unreach for idx in forward_indices):
                    if any(str(idx) in arrivals for idx in forward_indices):
                        node_input = node_input_from_arrivals(tgt_node, self.topology.incoming[tgt_name], arrivals)
                        tgt_frame["input"] = node_input
                        tgt_frame["status"] = "ready"
                        self.ctx.skipped_nodes.discard(tgt_name)
                        self.ready_queue.append(
                            ReadyWork(node_name=tgt_name, node_input=node_input, visit=tgt_visit)
                        )
                    else:
                        tgt_frame["status"] = "skipped"
                        self.ctx.frames[tgt_f_key] = tgt_frame
                        if tgt_name not in self.ctx.completed_nodes:
                            self.ctx.skipped_nodes.add(tgt_name)
                        queue.append(tgt_name)

    def _route_outputs(self, src_name: str, raw_output: Any) -> Any:
        outgoing = self.topology.outgoing[src_name]
        is_routed = isinstance(raw_output, RouteResult)
        payload = raw_output.output if is_routed else raw_output
        selected_indices: set[int] = set()
        conditional_matched: list[int] = []
        default_indices: list[int] = []
        default_tok = route_token(DEFAULT_ROUTE)
        selected_tok = route_token(raw_output.route) if is_routed else None

        for out_idx, edge in enumerate(outgoing):
            keys = edge.route_keys()
            if keys is None:
                selected_indices.add(out_idx)
                continue
            if not is_routed:
                continue
            tokens = [route_token(k) for k in keys]
            if selected_tok in tokens:
                conditional_matched.append(out_idx)
            if default_tok in tokens:
                default_indices.append(out_idx)

        if is_routed:
            chosen_conditional = conditional_matched or default_indices
            selected_indices.update(chosen_conditional)
            self.ctx.active_routes[src_name] = [outgoing[idx].target_name for idx in chosen_conditional]

        back_targets_triggered: list[tuple[int, str, int]] = []
        forward_arrived: list[tuple[str, int]] = []
        unreachable_targets: list[tuple[str, int]] = []

        for out_idx in range(len(outgoing)):
            tgt_name, in_idx = self.topology.outgoing_targets[(src_name, out_idx)]
            if out_idx in selected_indices:
                if (tgt_name, in_idx) in self.topology.back_edges:
                    back_targets_triggered.append((out_idx, tgt_name, in_idx))
                else:
                    forward_arrived.append((tgt_name, in_idx))
            else:
                unreachable_targets.append((tgt_name, in_idx))

        has_back_edge = bool(back_targets_triggered)
        for _out_idx, tgt_name, in_idx in back_targets_triggered:
            self._reset_loop_subgraph(src_name, tgt_name)
            _, _, tgt_frame = self._get_collecting_frame(tgt_name)
            tgt_frame.setdefault("arrivals", {})[str(in_idx)] = payload
            self._evaluate_target_readiness(tgt_name, allow_back_edge_trigger=True)

        for tgt_name, in_idx in forward_arrived:
            _, _, tgt_frame = self._get_collecting_frame(tgt_name)
            if tgt_frame.get("status") == "collecting":
                tgt_frame.setdefault("arrivals", {})[str(in_idx)] = payload
                self._evaluate_target_readiness(tgt_name)

        for tgt_name, in_idx in unreachable_targets:
            if (tgt_name, in_idx) in self.topology.back_edges:
                continue
            if has_back_edge and any(
                tgt_name in self.topology.cycle_bodies[(src_name, bt_tgt)]
                or src_name in self.topology.cycle_bodies[(src_name, bt_tgt)]
                for _, bt_tgt, _ in back_targets_triggered
            ):
                continue
            _, _, tgt_frame = self._get_collecting_frame(tgt_name)
            if tgt_frame.get("status") == "collecting":
                unreach = tgt_frame.setdefault("unreachable", [])
                if in_idx not in unreach:
                    unreach.append(in_idx)
                self._evaluate_target_readiness(tgt_name)

        return payload

    def _mark_failed_downstream(self, src_name: str) -> None:
        for out_idx in range(len(self.topology.outgoing[src_name])):
            tgt_name, in_idx = self.topology.outgoing_targets[(src_name, out_idx)]
            if (tgt_name, in_idx) in self.topology.back_edges:
                continue
            _, _, tgt_frame = self._get_collecting_frame(tgt_name)
            if tgt_frame.get("status") == "collecting":
                failed = tgt_frame.setdefault("failed", [])
                if in_idx not in failed:
                    failed.append(in_idx)


def _first_group_failure(failures: BaseExceptionGroup) -> BaseException:
    leaves: list[BaseException] = []
    pending: list[BaseException] = [failures]
    while pending:
        failure = pending.pop(0)
        if isinstance(failure, BaseExceptionGroup):
            pending[:0] = failure.exceptions
        else:
            leaves.append(failure)
    return next((leaf for leaf in leaves if isinstance(leaf, asyncio.CancelledError)), leaves[0])


async def _drive_graph(
    session: RunSession,
    workflow: Workflow,
    ctx: WorkflowContext,
    *,
    path: Sequence[str],
    commit_fn: Callable[[WorkflowContext, tuple[str, ...]], Awaitable[None]],
) -> None:
    async def _serialized_commit(target_ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
        if not path:
            async with session.commit_lock:
                await commit_fn(target_ctx, changed)
        else:
            await commit_fn(target_ctx, changed)

    driver = _GraphDriver(session, workflow, ctx, path, _serialized_commit)
    initial_completions = driver.initialize()
    if initial_completions:
        changed = driver.apply_completions(initial_completions)
        if not driver.ready_queue and not driver.paused_requested:
            ctx.status = "failed" if ctx.failed_nodes else "completed"
        else:
            ctx.ready = tuple(item.node_name for item in driver.ready_queue)
            if driver.paused_requested:
                ctx.status = "paused"
        await _serialized_commit(ctx, changed)
        if driver.paused_requested or not driver.ready_queue:
            return
    elif driver.paused_requested and not driver.ready_queue:
        ctx.status = "paused"
        await _serialized_commit(ctx, ())
        return

    send_stream: MemorySendStream[NodeCompletion]
    receive_stream: MemoryReceiveStream[NodeCompletion]
    send_stream, receive_stream = create_memory_channel(max_buffer_size=math.inf)
    in_flight: set[str] = set()

    async with send_stream, receive_stream:
        try:
            async with TaskGroup() as tg:
                while True:
                    if not driver.paused_requested and driver.ready_queue:
                        batch = sorted(
                            driver.ready_queue,
                            key=lambda item: driver.topology.node_order[item.node_name],
                        )
                        driver.ready_queue.clear()
                        ctx.ready = ()
                        dispatched_failures: list[NodeCompletion] = []
                        for item in batch:
                            node_obj = workflow.nodes[item.node_name]
                            f_key, frame = ctx.get_or_create_frame(
                                path,
                                item.node_name,
                                item.visit,
                                partial(empty_frame, item.node_input),
                            )
                            if not item.resumed:
                                node_visit_key = visit_key(path, item.node_name)
                                try:
                                    actual_visit = session.increment_visit(node_visit_key, workflow.max_node_visits)
                                except RuntimeError as exc:
                                    dispatched_failures.append(
                                        NodeCompletion(
                                            node_name=item.node_name,
                                            visit=item.visit,
                                            status="failed",
                                            error=error_message(exc),
                                            state_delta=StateDelta(updated={}, deleted=()),
                                            replay_records={},
                                            visit_updates={},
                                            exception=exc,
                                        )
                                    )
                                    continue
                                work_item = item
                                if actual_visit != item.visit:
                                    if frame.get("status") in ("ready", "collecting"):
                                        ctx.frames.pop(f_key, None)
                                    work_item = ReadyWork(
                                        node_name=item.node_name,
                                        node_input=item.node_input,
                                        visit=actual_visit,
                                        resumed=False,
                                    )
                                    f_key, frame = ctx.get_or_create_frame(
                                        path,
                                        work_item.node_name,
                                        work_item.visit,
                                        partial(empty_frame, work_item.node_input),
                                    )
                            else:
                                work_item = item
                            frame["status"] = "running"
                            frame["input"] = work_item.node_input
                            in_flight.add(work_item.node_name)
                            tg.start_soon(node_worker, session, workflow, ctx, node_obj, work_item, path, send_stream)

                        if dispatched_failures:
                            driver.apply_completions(dispatched_failures)
                            if not in_flight and not driver.ready_queue:
                                ctx.status = "failed"
                                await _serialized_commit(ctx, ())
                                break

                    if not in_flight:
                        if driver.paused_requested or ctx.pending_interrupts:
                            ctx.status = "paused"
                        elif ctx.failed_nodes:
                            ctx.status = "failed"
                        else:
                            ctx.status = "completed"
                        await _serialized_commit(ctx, ())
                        break

                    first = await receive_stream.receive()
                    await checkpoint()
                    drained = [first]
                    while True:
                        try:
                            drained.append(receive_stream.receive_nowait())
                        except WouldBlock:
                            break

                    for ev in drained:
                        in_flight.discard(ev.node_name)

                    changed_outputs = driver.apply_completions(drained)
                    ctx.ready = tuple(item.node_name for item in driver.ready_queue)

                    if driver.paused_requested:
                        if not in_flight:
                            ctx.status = "paused"
                            await _serialized_commit(ctx, changed_outputs)
                            break
                        await _serialized_commit(ctx, changed_outputs)
                        continue

                    if not in_flight and not driver.ready_queue:
                        ctx.status = "failed" if ctx.failed_nodes else "completed"
                        await _serialized_commit(ctx, changed_outputs)
                        break

                    await _serialized_commit(ctx, changed_outputs)
        except BaseExceptionGroup as failures:
            raise _first_group_failure(failures) from None
