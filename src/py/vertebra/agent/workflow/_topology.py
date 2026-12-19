"""Graph topology analysis, frame keying, and state-delta utilities for the workflow scheduler."""

from collections import deque
from collections.abc import Mapping, Sequence
from typing import Any

import msgspec

from vertebra.agent.workflow.graph import (
    DynamicRunRecord,
    Edge,
    Node,
    PendingInterrupt,
    Workflow,
    WorkflowContext,
)
from vertebra.agent.workflow.nodes import JoinNode
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "GraphTopology",
    "NodeCompletion",
    "ReadyWork",
    "StateDelta",
    "WorkflowInterrupt",
    "apply_state_delta",
    "build_local_context",
    "clear_frames_for_prefix",
    "compute_state_delta",
    "empty_frame",
    "error_message",
    "find_dynamic_interrupt_frame",
    "find_latest_node_frame",
    "frame_key",
    "merge_state_delta",
    "node_input_from_arrivals",
    "replay_key",
    "visit_key",
)


def frame_key(
    path: Sequence[str],
    node_name: str,
    visit: int,
    item_index: int | None = None,
) -> str:
    """Build the canonical JSON frame key ``[nested_path, node, visit, item_index]``."""
    return encode_json([list(path), node_name, visit, item_index])


def replay_key(
    parent_path: Sequence[str],
    visit: int,
    item_index: int | None,
    call_id: str | int,
    target_name: str,
) -> str:
    """Build the canonical JSON replay key ``[parent_path, visit, item_index, call_id, target]``."""
    return encode_json([list(parent_path), visit, item_index, call_id, target_name])


class StateDelta(msgspec.Struct, frozen=True, kw_only=True):
    updated: dict[str, Any]
    deleted: tuple[str, ...]


class WorkflowInterrupt(BaseException):
    def __init__(
        self,
        *,
        interrupts: tuple[PendingInterrupt, ...],
        frames: dict[str, dict[str, Any]],
        replay_records: dict[str, DynamicRunRecord],
        visit_updates: dict[str, int],
        state_delta: StateDelta | None = None,
        child_frame_keys: tuple[str, ...] = (),
        worker_outputs: dict[str, Any] | None = None,
        is_parallel_worker: bool = False,
    ) -> None:
        super().__init__("Workflow execution interrupted")
        self.interrupts = interrupts
        self.frames = frames
        self.replay_records = replay_records
        self.visit_updates = visit_updates
        self.state_delta = state_delta or StateDelta(updated={}, deleted=())
        self.child_frame_keys = child_frame_keys
        self.worker_outputs = worker_outputs or {}
        self.is_parallel_worker = is_parallel_worker


class NodeCompletion(msgspec.Struct, frozen=True, kw_only=True):
    node_name: str
    visit: int
    status: str
    output: Any = None
    error: str | None = None
    state_delta: StateDelta
    replay_records: dict[str, DynamicRunRecord]
    visit_updates: dict[str, int]
    interrupts: tuple[PendingInterrupt, ...] = ()
    frame_updates: dict[str, dict[str, Any]] = msgspec.field(default_factory=dict)
    child_frame_keys: tuple[str, ...] = ()
    worker_outputs: dict[str, Any] = msgspec.field(default_factory=dict)
    is_parallel_worker: bool = False
    exception: Exception | None = None


class ReadyWork(msgspec.Struct, frozen=True, kw_only=True):
    node_name: str
    node_input: Any
    visit: int
    resumed: bool = False


class GraphTopology:
    def __init__(self, workflow: Workflow) -> None:
        self.workflow = workflow
        self.node_order: dict[str, int] = {name: idx for idx, name in enumerate(workflow.nodes)}
        self.incoming: dict[str, tuple[Edge, ...]] = {name: workflow.incoming_edges(name) for name in workflow.nodes}
        self.outgoing: dict[str, tuple[Edge, ...]] = {name: workflow.outgoing_edges(name) for name in workflow.nodes}
        incoming_lookup: dict[tuple[str, str, int], int] = {}
        for tgt_name, edges in self.incoming.items():
            seen_per_src: dict[str, int] = {}
            for in_idx, edge in enumerate(edges):
                occ = seen_per_src.get(edge.source_name, 0)
                seen_per_src[edge.source_name] = occ + 1
                incoming_lookup[(edge.source_name, tgt_name, occ)] = in_idx

        self.outgoing_targets: dict[tuple[str, int], tuple[str, int]] = {}
        for src_name, edges in self.outgoing.items():
            occ_per_tgt: dict[str, int] = {}
            for out_idx, edge in enumerate(edges):
                tgt_name = edge.target_name
                occ = occ_per_tgt.get(tgt_name, 0)
                occ_per_tgt[tgt_name] = occ + 1
                in_idx = incoming_lookup[(src_name, tgt_name, occ)]
                self.outgoing_targets[(src_name, out_idx)] = (tgt_name, in_idx)

        self.back_edges: set[tuple[str, int]] = self._compute_back_edges()
        self.cycle_bodies: dict[tuple[str, str], set[str]] = {}
        for tgt_name, in_idx in self.back_edges:
            src_name = self.incoming[tgt_name][in_idx].source_name
            if (src_name, tgt_name) not in self.cycle_bodies:
                self.cycle_bodies[(src_name, tgt_name)] = self._compute_cycle_body(src_name, tgt_name)

    def forward_incoming_indices(self, node_name: str) -> tuple[int, ...]:
        """Return indices of incoming edges that are not DFS back-edges."""
        return tuple(idx for idx in range(len(self.incoming[node_name])) if (node_name, idx) not in self.back_edges)

    def _compute_back_edges(self) -> set[tuple[str, int]]:
        state: dict[str, int] = dict.fromkeys(self.workflow.nodes, 0)
        back_edges: set[tuple[str, int]] = set()

        def visit(node_name: str) -> None:
            state[node_name] = 1
            for out_idx, _edge in enumerate(self.outgoing[node_name]):
                tgt_name, in_idx = self.outgoing_targets[(node_name, out_idx)]
                tgt_state = state[tgt_name]
                if tgt_state == 1:
                    back_edges.add((tgt_name, in_idx))
                elif tgt_state == 0:
                    visit(tgt_name)
            state[node_name] = 2

        for start_name in self.workflow.start_nodes:
            if state[start_name] == 0:
                visit(start_name)
        for node_name in self.workflow.nodes:
            if state[node_name] == 0:
                visit(node_name)
        return back_edges

    def _compute_cycle_body(self, back_source: str, back_target: str) -> set[str]:
        reachable_from_target: set[str] = {back_target}
        fwd_queue: deque[str] = deque([back_target])
        while fwd_queue:
            curr = fwd_queue.popleft()
            for edge in self.outgoing[curr]:
                nxt = edge.target_name
                if nxt not in reachable_from_target:
                    reachable_from_target.add(nxt)
                    fwd_queue.append(nxt)

        can_reach_source: set[str] = {back_source}
        bwd_queue: deque[str] = deque([back_source])
        while bwd_queue:
            curr = bwd_queue.popleft()
            for edge in self.incoming[curr]:
                prev = edge.source_name
                if prev not in can_reach_source:
                    can_reach_source.add(prev)
                    bwd_queue.append(prev)

        return reachable_from_target & can_reach_source


def visit_key(path: Sequence[str], node_name: str) -> str:
    if not path:
        return node_name
    return f"{'/'.join(path)}/{node_name}"


def error_message(exc: BaseException) -> str:
    detail = str(exc)
    return detail or type(exc).__name__


def compute_state_delta(base_state: Mapping[str, Any], current_state: Mapping[str, Any]) -> StateDelta:
    updated: dict[str, Any] = {}
    for key, value in current_state.items():
        if key not in base_state or base_state[key] is not value:
            updated[key] = value
    deleted = tuple(key for key in base_state if key not in current_state)
    return StateDelta(updated=updated, deleted=deleted)


def apply_state_delta(target_state: dict[str, Any], delta: StateDelta) -> None:
    for key in delta.deleted:
        target_state.pop(key, None)
    target_state.update(delta.updated)


def merge_state_delta(
    base: StateDelta,
    addition: StateDelta,
) -> StateDelta:
    merged_updated = dict(base.updated)
    for key in addition.deleted:
        merged_updated.pop(key, None)
    merged_updated.update(addition.updated)
    merged_deleted = tuple(dict.fromkeys([*(k for k in base.deleted if k not in addition.updated), *addition.deleted]))
    return StateDelta(updated=merged_updated, deleted=merged_deleted)


def build_local_context(
    source_ctx: WorkflowContext,
    *,
    state: dict[str, Any] | None = None,
    node_outputs: dict[str, Any] | None = None,
) -> WorkflowContext:
    return WorkflowContext(
        run_id=source_ctx.run_id,
        workflow_name=source_ctx.workflow_name,
        status=source_ctx.status,
        state=dict(source_ctx.state) if state is None else state,
        node_outputs=dict(source_ctx.node_outputs) if node_outputs is None else node_outputs,
        completed_nodes=set(source_ctx.completed_nodes),
        failed_nodes=set(source_ctx.failed_nodes),
        skipped_nodes=set(source_ctx.skipped_nodes),
        resume_inputs=dict(source_ctx.resume_inputs),
        pending_interrupts=dict(source_ctx.pending_interrupts),
        node_errors=dict(source_ctx.node_errors),
        node_visits=dict(source_ctx.node_visits),
        active_routes={k: list(v) for k, v in source_ctx.active_routes.items()},
        replay_log=dict(source_ctx.replay_log),
        agent_context=source_ctx.agent_context,
        input=source_ctx.input,
        last_output=source_ctx.last_output,
        ready=source_ctx.ready,
        frames=source_ctx.frames,
    )


def empty_frame(node_input: Any = None, *, status: str = "collecting") -> dict[str, Any]:
    return {
        "input": node_input,
        "arrivals": {},
        "unreachable": [],
        "failed": [],
        "worker_outputs": {},
        "child_frame_keys": [],
        "interrupt_id": None,
        "status": status,
    }


def find_latest_node_frame(
    frames: Mapping[str, dict[str, Any]],
    path: Sequence[str],
    node_name: str,
) -> tuple[int, str, dict[str, Any]] | None:
    target_path = list(path)
    best: tuple[int, str, dict[str, Any]] | None = None
    for key, value in frames.items():
        decoded = decode_json(key)
        if (
            isinstance(decoded, list)
            and len(decoded) == 4
            and decoded[0] == target_path
            and decoded[1] == node_name
            and isinstance(decoded[2], int)
            and decoded[3] is None
        ):
            visit = decoded[2]
            if best is None or visit > best[0]:
                best = (visit, key, value)
    return best


def find_dynamic_interrupt_frame(
    frames: Mapping[str, dict[str, Any]],
    r_key: str,
) -> tuple[str, dict[str, Any]] | None:
    for key, value in frames.items():
        if value.get("replay_key") == r_key and value.get("status") == "paused":
            return (key, value)
    return None


def clear_frames_for_prefix(frames: dict[str, dict[str, Any]], path_prefix: Sequence[str]) -> None:
    prefix_list = list(path_prefix)
    prefix_len = len(prefix_list)
    to_remove = [
        key
        for key in frames
        if isinstance((decoded := decode_json(key)), list)
        and len(decoded) == 4
        and isinstance(decoded[0], list)
        and decoded[0][:prefix_len] == prefix_list
    ]
    for key in to_remove:
        frames.pop(key, None)


def node_input_from_arrivals(
    node: Node,
    incoming_edges: Sequence[Edge],
    arrivals: Mapping[str, Any],
) -> Any:
    ordered_items = [
        (incoming_edges[int(idx_str)].source_name, arrivals[idx_str]) for idx_str in sorted(arrivals, key=int)
    ]
    if isinstance(node, JoinNode):
        joined: dict[str, Any] = {}
        for src_name, val in ordered_items:
            joined[src_name] = val
        return joined
    if len(ordered_items) == 1:
        return ordered_items[0][1]
    merged: dict[str, Any] = {}
    for src_name, val in ordered_items:
        merged[src_name] = val
    return merged
