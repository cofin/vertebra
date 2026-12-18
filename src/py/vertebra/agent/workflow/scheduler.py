"""Event-driven graph scheduler, dynamic child replay, retries, and interrupt handling."""

import logging
import math
import threading
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, nullcontext
from typing import TYPE_CHECKING, Any

import anyio
import msgspec
from anyio.streams.memory import MemoryObjectSendStream

from vertebra.agent.core.validation import require_positive_int
from vertebra.agent.workflow.graph import (
    DEFAULT_ROUTE,
    DynamicRunRecord,
    Edge,
    Node,
    PendingInterrupt,
    RequestInput,
    RetryConfig,
    RouteResult,
    Workflow,
    WorkflowContext,
    route_token,
)
from vertebra.agent.workflow.nodes import JoinNode
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from vertebra.agent.workflow.plan import WorkflowEngine

__all__ = (
    "drive",
    "frame_key",
    "replay_key",
)

_LOGGER = logging.getLogger(__name__)
_SUPPORTED_SCHEMA_KEYS: frozenset[str] = frozenset(
    {
        "$defs",
        "$ref",
        "additionalProperties",
        "anyOf",
        "const",
        "default",
        "definitions",
        "description",
        "enum",
        "items",
        "oneOf",
        "properties",
        "required",
        "title",
        "type",
    }
)
_SUPPORTED_JSON_TYPES: frozenset[str] = frozenset({"array", "boolean", "integer", "null", "number", "object", "string"})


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


def _as_object(value: object) -> object:
    return value


def _visit_key(path: Sequence[str], node_name: str) -> str:
    if not path:
        return node_name
    return f"{'/'.join(path)}/{node_name}"


def _error_message(exc: BaseException) -> str:
    detail = str(exc)
    return detail or type(exc).__name__


def _compile_response_schema(response_schema: dict[str, Any] | type[Any] | None) -> dict[str, Any] | None:
    if response_schema is None:
        return None
    compiled: dict[str, Any] = (
        dict(response_schema) if isinstance(response_schema, Mapping) else msgspec.json.schema(response_schema)
    )
    defs: dict[str, Any] = {}
    for defs_key in ("$defs", "definitions"):
        if defs_key in compiled:
            raw_defs = compiled[defs_key]
            if not isinstance(raw_defs, Mapping):
                msg = f"Interrupt response_schema {defs_key} must be a mapping"
                raise ValueError(msg)
            defs.update({str(k): v for k, v in raw_defs.items()})
    for def_name, def_schema in defs.items():
        _validate_schema_node(def_schema, defs, seen_refs={f"#/$defs/{def_name}", f"#/definitions/{def_name}"})
    _validate_schema_node(compiled, defs, seen_refs=set())
    return compiled


def _extract_schema_defs(schema: Mapping[str, Any]) -> dict[str, Any]:
    defs: dict[str, Any] = {}
    for defs_key in ("$defs", "definitions"):
        raw_defs = schema.get(defs_key)
        if isinstance(raw_defs, Mapping):
            defs.update({str(k): v for k, v in raw_defs.items()})
    return defs


def _validate_schema_node(
    schema: Any,
    defs: Mapping[str, Any],
    *,
    seen_refs: set[str],
) -> None:
    if not isinstance(schema, Mapping):
        msg = f"Interrupt response_schema nodes must be mappings, got {type(schema).__name__}"
        raise ValueError(msg)
    for key in schema:
        if key not in _SUPPORTED_SCHEMA_KEYS:
            msg = f"Unsupported interrupt response_schema constraint: {key!r}"
            raise ValueError(msg)
    if "$ref" in schema:
        ref = schema["$ref"]
        if not isinstance(ref, str):
            msg = "Interrupt response_schema $ref must be a string"
            raise ValueError(msg)
        if ref.startswith("#/$defs/"):
            ref_name = ref[len("#/$defs/") :]
        elif ref.startswith("#/definitions/"):
            ref_name = ref[len("#/definitions/") :]
        else:
            msg = f"Unsupported or external interrupt response_schema $ref: {ref!r}"
            raise ValueError(msg)
        if ref_name not in defs:
            msg = f"Unresolved interrupt response_schema $ref: {ref!r}"
            raise ValueError(msg)
        if ref not in seen_refs:
            _validate_schema_node(defs[ref_name], defs, seen_refs=seen_refs | {ref})
    raw_type = schema.get("type")
    if raw_type is not None:
        if isinstance(raw_type, str):
            if raw_type not in _SUPPORTED_JSON_TYPES:
                msg = f"Unsupported interrupt response_schema type: {raw_type!r}"
                raise ValueError(msg)
        elif isinstance(raw_type, list) and all(isinstance(t, str) and t in _SUPPORTED_JSON_TYPES for t in raw_type):
            pass
        else:
            msg = f"Invalid interrupt response_schema type: {raw_type!r}"
            raise ValueError(msg)
    if "required" in schema:
        required = schema["required"]
        if not isinstance(required, (list, tuple)) or not all(isinstance(item, str) for item in required):
            msg = "Interrupt response_schema required must be a sequence of strings"
            raise ValueError(msg)
    if "enum" in schema:
        enum_values = schema["enum"]
        if not isinstance(enum_values, (list, tuple)) or not enum_values:
            msg = "Interrupt response_schema enum must be a non-empty sequence"
            raise ValueError(msg)
    if "properties" in schema:
        props = schema["properties"]
        if not isinstance(props, Mapping):
            msg = "Interrupt response_schema properties must be a mapping"
            raise ValueError(msg)
        for prop_key, prop_schema in props.items():
            if not isinstance(prop_key, str):
                msg = "Interrupt response_schema property names must be strings"
                raise ValueError(msg)
            _validate_schema_node(prop_schema, defs, seen_refs=seen_refs)
    if "additionalProperties" in schema:
        addl = schema["additionalProperties"]
        if not isinstance(addl, bool):
            _validate_schema_node(addl, defs, seen_refs=seen_refs)
    if "items" in schema:
        items = schema["items"]
        if isinstance(items, list):
            for item_schema in items:
                _validate_schema_node(item_schema, defs, seen_refs=seen_refs)
        else:
            _validate_schema_node(items, defs, seen_refs=seen_refs)
    for branch_key in ("anyOf", "oneOf"):
        if branch_key in schema:
            branches = schema[branch_key]
            if not isinstance(branches, list):
                msg = f"Interrupt response_schema {branch_key} must be a list"
                raise ValueError(msg)
            for branch in branches:
                _validate_schema_node(branch, defs, seen_refs=seen_refs)


def _json_equal(left: Any, right: Any) -> bool:
    if isinstance(left, bool) or isinstance(right, bool):
        return isinstance(left, bool) and isinstance(right, bool) and left is right
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return math.isfinite(left) and math.isfinite(right) and left == right
    if isinstance(left, Mapping) and isinstance(right, Mapping):
        return left.keys() == right.keys() and all(_json_equal(left[k], right[k]) for k in left)
    if isinstance(left, (list, tuple)) and isinstance(right, (list, tuple)):
        return len(left) == len(right) and all(_json_equal(x, y) for x, y in zip(left, right, strict=True))
    return type(left) is type(right) and left == right


def _matches_json_type(value: Any, json_type: str) -> bool:
    if json_type == "null":
        return value is None
    if json_type == "boolean":
        return isinstance(value, bool)
    if json_type == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if json_type == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
    if json_type == "string":
        return isinstance(value, str)
    if json_type == "array":
        return isinstance(value, (list, tuple))
    if json_type == "object":
        return isinstance(value, Mapping)
    return False


def validate_json_schema(value: Any, schema: Mapping[str, Any]) -> None:
    """Validate a JSON-compatible value against a compiled JSON schema subset."""
    defs = _extract_schema_defs(schema)
    _validate_value_node(value, schema, defs, path="$")


def _validate_value_node(
    value: Any,
    schema: Mapping[str, Any],
    defs: Mapping[str, Any],
    *,
    path: str,
) -> None:
    if "$ref" in schema:
        ref = schema["$ref"]
        if isinstance(ref, str) and ref.startswith("#/$defs/"):
            ref_name = ref[len("#/$defs/") :]
        elif isinstance(ref, str) and ref.startswith("#/definitions/"):
            ref_name = ref[len("#/definitions/") :]
        else:
            msg = f"Unsupported or external $ref at {path}: {ref!r}"
            raise ValueError(msg)
        if ref_name not in defs:
            msg = f"Unresolved $ref at {path}: {ref!r}"
            raise ValueError(msg)
        _validate_value_node(value, defs[ref_name], defs, path=path)

    if "anyOf" in schema:
        branches = schema["anyOf"]
        matched_any = False
        for branch in branches:
            try:
                _validate_value_node(value, branch, defs, path=path)
            except ValueError:
                continue
            matched_any = True
            break
        if not matched_any:
            msg = f"Value at {path} does not match anyOf schema"
            raise ValueError(msg)

    if "oneOf" in schema:
        matches = 0
        for branch in schema["oneOf"]:
            try:
                _validate_value_node(value, branch, defs, path=path)
            except ValueError:
                continue
            matches += 1
        if matches != 1:
            msg = f"Value at {path} must match exactly one oneOf schema (matched {matches})"
            raise ValueError(msg)

    if "const" in schema and not _json_equal(value, schema["const"]):
        msg = f"Value at {path} does not match const {schema['const']!r}"
        raise ValueError(msg)

    if "enum" in schema:
        options = schema["enum"]
        if not any(_json_equal(value, option) for option in options):
            msg = f"Value {value!r} at {path} is not in enum {options!r}"
            raise ValueError(msg)

    if "type" in schema:
        raw_type = schema["type"]
        expected = (raw_type,) if isinstance(raw_type, str) else tuple(raw_type)
        if not any(_matches_json_type(value, item) for item in expected):
            msg = f"Value at {path} expected JSON type {raw_type!r}, got {type(value).__name__}"
            raise ValueError(msg)

    if isinstance(value, Mapping):
        for req_key in schema.get("required", ()):
            if req_key not in value:
                msg = f"Missing required property {req_key!r} at {path}"
                raise ValueError(msg)
        props = schema.get("properties", {})
        if isinstance(props, Mapping):
            for prop_name, prop_schema in props.items():
                if prop_name in value:
                    _validate_value_node(value[prop_name], prop_schema, defs, path=f"{path}.{prop_name}")
        if "additionalProperties" in schema:
            addl = schema["additionalProperties"]
            known_keys = set(props.keys()) if isinstance(props, Mapping) else set()
            for key, item_val in value.items():
                if key not in known_keys:
                    if addl is False:
                        msg = f"Additional property {key!r} is not allowed at {path}"
                        raise ValueError(msg)
                    if isinstance(addl, Mapping):
                        _validate_value_node(item_val, addl, defs, path=f"{path}.{key}")

    if "items" in schema and isinstance(value, (list, tuple)):
        items_schema = schema["items"]
        if isinstance(items_schema, list):
            for idx, item_val in enumerate(value):
                if idx < len(items_schema):
                    _validate_value_node(item_val, items_schema[idx], defs, path=f"{path}[{idx}]")
        else:
            for idx, item_val in enumerate(value):
                _validate_value_node(item_val, items_schema, defs, path=f"{path}[{idx}]")


class _HeldToken:
    def __init__(self, limiter: anyio.CapacityLimiter, *, held: bool = True) -> None:
        self.limiter = limiter
        self.held = held


@asynccontextmanager
async def _held_limiters(limiters: Sequence[anyio.CapacityLimiter]) -> AsyncIterator[list[_HeldToken]]:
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


class _StateDelta(msgspec.Struct, frozen=True, kw_only=True):
    updated: dict[str, Any]
    deleted: tuple[str, ...]


class _WorkflowInterrupt(BaseException):
    def __init__(
        self,
        *,
        interrupts: tuple[PendingInterrupt, ...],
        frames: dict[str, dict[str, Any]],
        replay_records: dict[str, DynamicRunRecord],
        visit_updates: dict[str, int],
        state_delta: _StateDelta | None = None,
        child_frame_keys: tuple[str, ...] = (),
        worker_outputs: dict[str, Any] | None = None,
        is_parallel_worker: bool = False,
    ) -> None:
        super().__init__("Workflow execution interrupted")
        self.interrupts = interrupts
        self.frames = frames
        self.replay_records = replay_records
        self.visit_updates = visit_updates
        self.state_delta = state_delta or _StateDelta(updated={}, deleted=())
        self.child_frame_keys = child_frame_keys
        self.worker_outputs = worker_outputs or {}
        self.is_parallel_worker = is_parallel_worker


class _NodeCompletion(msgspec.Struct, frozen=True, kw_only=True):
    node_name: str
    visit: int
    status: str
    output: Any = None
    error: str | None = None
    state_delta: _StateDelta
    replay_records: dict[str, DynamicRunRecord]
    visit_updates: dict[str, int]
    interrupts: tuple[PendingInterrupt, ...] = ()
    frame_updates: dict[str, dict[str, Any]] = msgspec.field(default_factory=dict)
    child_frame_keys: tuple[str, ...] = ()
    worker_outputs: dict[str, Any] = msgspec.field(default_factory=dict)
    is_parallel_worker: bool = False
    exception: Exception | None = None


class _ReadyWork(msgspec.Struct, frozen=True, kw_only=True):
    node_name: str
    node_input: Any
    visit: int
    resumed: bool = False


class _GraphTopology:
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

    def forward_incoming_indices(self, node_name: str) -> tuple[int, ...]:
        """Return indices of incoming edges that are not DFS back-edges."""
        return tuple(idx for idx in range(len(self.incoming[node_name])) if (node_name, idx) not in self.back_edges)


class _RunSession:
    def __init__(
        self,
        engine: "WorkflowEngine",
        root_ctx: WorkflowContext,
        limiter: anyio.CapacityLimiter,
        commit_fn: Callable[[WorkflowContext, tuple[str, ...]], Awaitable[None]],
    ) -> None:
        self.engine = engine
        self.root_ctx = root_ctx
        self.limiter = limiter
        self.commit_fn = commit_fn
        self.commit_lock = anyio.Lock()
        self.visit_lock = threading.Lock()
        self.seen_interrupt_ids: set[str] = set(root_ctx.pending_interrupts) | set(root_ctx.resume_inputs)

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


def _compute_state_delta(base_state: Mapping[str, Any], current_state: Mapping[str, Any]) -> _StateDelta:
    updated: dict[str, Any] = {}
    for key, value in current_state.items():
        if key not in base_state or base_state[key] is not value:
            updated[key] = value
    deleted = tuple(key for key in base_state if key not in current_state)
    return _StateDelta(updated=updated, deleted=deleted)


def _apply_state_delta(target_state: dict[str, Any], delta: _StateDelta) -> None:
    for key in delta.deleted:
        target_state.pop(key, None)
    target_state.update(delta.updated)


def _merge_state_delta(
    base: _StateDelta,
    addition: _StateDelta,
) -> _StateDelta:
    merged_updated = dict(base.updated)
    for key in addition.deleted:
        merged_updated.pop(key, None)
    merged_updated.update(addition.updated)
    merged_deleted = tuple(dict.fromkeys([*(k for k in base.deleted if k not in addition.updated), *addition.deleted]))
    return _StateDelta(updated=merged_updated, deleted=merged_deleted)


def _build_local_context(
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


def _empty_frame(node_input: Any = None, *, status: str = "collecting") -> dict[str, Any]:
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


def _find_latest_node_frame(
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


def _find_dynamic_interrupt_frame(
    frames: Mapping[str, dict[str, Any]],
    r_key: str,
) -> tuple[str, dict[str, Any]] | None:
    for key, value in frames.items():
        if value.get("replay_key") == r_key and value.get("status") == "paused":
            return (key, value)
    return None


def _clear_frames_for_prefix(frames: dict[str, dict[str, Any]], path_prefix: Sequence[str]) -> None:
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


def _node_input_from_arrivals(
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


class _AttemptScope:
    def __init__(
        self,
        session: _RunSession,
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
        self.child_state_delta = _StateDelta(updated={}, deleted=())
        self.last_use_as_output: tuple[bool, Any] = (False, None)
        self.dynamic_parent_path = [*path, node.name]

    def _resolve_target(self, target: str | Node) -> Node:
        raw_target = _as_object(target)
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
            raw_run_id = _as_object(run_id)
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
        paused_dyn = _find_dynamic_interrupt_frame(self.session.root_ctx.frames, r_key)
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
                decoded_paused = decode_json(paused_key)
                if isinstance(decoded_paused, list) and len(decoded_paused) == 4 and isinstance(decoded_paused[2], int):
                    resumed_child_visit = decoded_paused[2]
                self.session.root_ctx.frames.pop(paused_key, None)
            elif isinstance(resolved_target, Workflow):
                decoded_paused = decode_json(paused_key)
                if isinstance(decoded_paused, list) and len(decoded_paused) == 4 and isinstance(decoded_paused[2], int):
                    resumed_child_visit = decoded_paused[2]
                self.session.root_ctx.frames.pop(paused_key, None)

        child_visit_key = _visit_key(self.path, resolved_target.name)
        if resumed_child_visit is None:
            child_visit = self.session.increment_visit(child_visit_key, self.workflow.max_node_visits)
            self.visit_updates[child_visit_key] = child_visit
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
            except _WorkflowInterrupt as intr:
                self.local_ctx.replay_log.update(intr.replay_records)
                self.replay_deltas.update(intr.replay_records)
                self.visit_updates.update(intr.visit_updates)
                if not use_sub_branch:
                    self.child_state_delta = _merge_state_delta(self.child_state_delta, intr.state_delta)
                    _apply_state_delta(self.local_ctx.state, intr.state_delta)
                child_frame_id = frame_key(self.dynamic_parent_path, resolved_target.name, child_visit, self.item_index)
                merged_frames = dict(intr.frames)
                if intr.interrupts and not isinstance(resolved_target, Workflow):
                    merged_frames[child_frame_id] = {
                        **_empty_frame(child_input, status="paused"),
                        "interrupt_id": intr.interrupts[0].interrupt_id,
                        "replay_key": r_key,
                    }
                elif isinstance(resolved_target, Workflow):
                    merged_frames[child_frame_id] = {
                        **_empty_frame(child_input, status="paused"),
                        "child_frame_keys": list(intr.child_frame_keys),
                        "replay_key": r_key,
                    }
                raise _WorkflowInterrupt(
                    interrupts=intr.interrupts,
                    frames=merged_frames,
                    replay_records=dict(self.replay_deltas),
                    visit_updates=dict(self.visit_updates),
                    state_delta=self.child_state_delta,
                    child_frame_keys=(*intr.child_frame_keys, *merged_frames.keys()),
                ) from None
            except Exception as exc:
                err_msg = _error_message(exc)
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
            _apply_state_delta(local_ctx_state := self.local_ctx.state, child_delta)
            _ = local_ctx_state
            self.child_state_delta = _merge_state_delta(self.child_state_delta, child_delta)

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
        child_ctx = _build_local_context(
            caller_ctx,
            state=dict(caller_ctx.state),
            node_outputs={},
        )
        child_ctx.workflow_name = child_workflow.name
        child_ctx.input = child_input
        child_ctx.last_output = None
        child_ctx.ready = ()

        has_paused_child = any(
            isinstance((decoded := decode_json(k)), list)
            and len(decoded) == 4
            and isinstance(decoded[0], list)
            and decoded[0][: len(child_path)] == list(child_path)
            and frame.get("status") in ("paused", "ready", "running")
            for k, frame in self.session.root_ctx.frames.items()
        )
        child_ctx.completed_nodes = set()
        child_ctx.failed_nodes = set()
        child_ctx.skipped_nodes = set()
        child_ctx.active_routes = {}
        child_ctx.node_errors = {}
        if not has_paused_child:
            _clear_frames_for_prefix(self.session.root_ctx.frames, child_path)
        else:
            for key, frame in self.session.root_ctx.frames.items():
                decoded = decode_json(key)
                if (
                    isinstance(decoded, list)
                    and len(decoded) == 4
                    and decoded[0] == list(child_path)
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
        child_ctx.frames = self.session.root_ctx.frames

        async def _child_commit(updated_child_ctx: WorkflowContext, changed: tuple[str, ...]) -> None:
            _ = changed
            async with self.session.commit_lock:
                self.session.root_ctx.frames.update(updated_child_ctx.frames)
                self.session.root_ctx.replay_log.update(updated_child_ctx.replay_log)
                self.session.root_ctx.pending_interrupts.update(updated_child_ctx.pending_interrupts)
                await self.session.commit_fn(self.session.root_ctx, ())

        async with _release_temporarily(self.held_tokens):
            await _drive_graph(
                self.session,
                child_workflow,
                child_ctx,
                path=child_path,
                commit_fn=_child_commit,
            )

        child_state_delta = _compute_state_delta(caller_ctx.state, child_ctx.state)
        self.local_ctx.replay_log.update(child_ctx.replay_log)
        self.replay_deltas.update(child_ctx.replay_log)
        _apply_state_delta(self.local_ctx.state, child_state_delta)

        if child_ctx.status == "paused":
            child_keys = tuple(
                k
                for k in child_ctx.frames
                if isinstance((decoded := decode_json(k)), list)
                and len(decoded) == 4
                and isinstance(decoded[0], list)
                and decoded[0][: len(child_path)] == list(child_path)
            )
            new_interrupts = tuple(
                intr
                for iid, intr in child_ctx.pending_interrupts.items()
                if iid not in self.session.root_ctx.pending_interrupts
            )
            raise _WorkflowInterrupt(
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


async def _run_node_attempt(
    session: _RunSession,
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
) -> tuple[Any, _StateDelta, dict[str, DynamicRunRecord], dict[str, int]]:
    local_ctx = _build_local_context(
        session.root_ctx,
        state=dict(base_state),
        node_outputs=dict(base_outputs),
    )
    local_ctx.replay_log.update(base_replay)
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
    timeout_cm = anyio.fail_after(node.timeout_seconds) if node.timeout_seconds is not None else nullcontext()

    with span_cm, timeout_cm:
        if isinstance(node, Workflow):
            outcome = await scope.run_nested_workflow(node, local_ctx, node_input)
        else:
            outcome = await node.run(local_ctx, node_input)

    if isinstance(outcome, RequestInput):
        session.register_interrupt_id(outcome.interrupt_id)
        compiled_schema = _compile_response_schema(outcome.response_schema)
        pending = PendingInterrupt(
            interrupt_id=outcome.interrupt_id,
            node_name=node.name,
            message=outcome.message,
            payload=dict(outcome.payload),
            response_schema=compiled_schema,
        )
        f_key = frame_key(path, node.name, visit, item_index)
        raise _WorkflowInterrupt(
            interrupts=(pending,),
            frames={
                f_key: {
                    **_empty_frame(node_input, status="paused"),
                    "interrupt_id": outcome.interrupt_id,
                }
            },
            replay_records=scope.replay_deltas,
            visit_updates=scope.visit_updates,
            state_delta=scope.child_state_delta,
        )

    if outcome is None and scope.last_use_as_output[0]:
        outcome = scope.last_use_as_output[1]

    state_delta = _compute_state_delta(base_state, local_ctx.state)
    return (outcome, state_delta, scope.replay_deltas, scope.visit_updates)


async def _execute_node_with_retries(
    session: _RunSession,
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
) -> tuple[Any, _StateDelta, dict[str, DynamicRunRecord], dict[str, int]]:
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

    limiters: list[anyio.CapacityLimiter] = []
    if not isinstance(node, Workflow):
        limiters.append(session.limiter)
    elif node.max_concurrency is not None:
        limiters.append(anyio.CapacityLimiter(node.max_concurrency))

    last_exc: Exception | None = None
    attempt_replay = dict(base_replay)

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
                        await anyio.sleep(delay)

    assert last_exc is not None
    raise last_exc


async def _execute_parallel_worker(
    session: _RunSession,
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
) -> tuple[list[Any], _StateDelta, dict[str, DynamicRunRecord], dict[str, int]]:
    if not items:
        return ([], _StateDelta(updated={}, deleted=()), {}, {})

    parent_f_key = frame_key(path, node.name, visit, None)
    existing_parent = session.root_ctx.frames.get(parent_f_key, {}) if resumed else {}
    worker_outputs: dict[str, Any] = dict(existing_parent.get("worker_outputs", {}))
    worker_deltas: dict[int, _StateDelta] = {}
    merged_replays: dict[str, DynamicRunRecord] = {}
    merged_visits: dict[str, int] = {}
    collected_interrupts: list[PendingInterrupt] = []
    collected_frames: dict[str, dict[str, Any]] = {}
    worker_errors: list[Exception] = []

    worker_limiter = (
        anyio.CapacityLimiter(require_positive_int(node.max_parallel_workers, "max_parallel_workers"))
        if node.max_parallel_workers is not None
        else None
    )
    lock = anyio.Lock()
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
            except _WorkflowInterrupt as intr:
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

    async with anyio.create_task_group() as tg:
        for idx, item in enumerate(items):
            if stop_spawning:
                break
            if str(idx) in worker_outputs:
                continue
            tg.start_soon(_run_item, idx, item)

    if collected_interrupts:
        paused_delta = _StateDelta(updated={}, deleted=())
        for idx in sorted(worker_deltas):
            paused_delta = _merge_state_delta(paused_delta, worker_deltas[idx])
        collected_frames[parent_f_key] = {
            **_empty_frame(items, status="paused"),
            "worker_outputs": worker_outputs,
            "is_parallel_worker": True,
        }
        raise _WorkflowInterrupt(
            interrupts=tuple(collected_interrupts),
            frames=collected_frames,
            replay_records=merged_replays,
            visit_updates=merged_visits,
            state_delta=paused_delta,
            worker_outputs=worker_outputs,
            is_parallel_worker=True,
        )

    if worker_errors:
        raise worker_errors[0]

    combined_delta = _StateDelta(updated={}, deleted=())
    for idx in sorted(worker_deltas):
        combined_delta = _merge_state_delta(combined_delta, worker_deltas[idx])

    ordered_results = [worker_outputs[str(idx)] for idx in range(len(items))]
    return (ordered_results, combined_delta, merged_replays, merged_visits)


async def _node_worker(
    session: _RunSession,
    workflow: Workflow,
    ctx: WorkflowContext,
    node: Node,
    ready_work: _ReadyWork,
    path: Sequence[str],
    send_stream: MemoryObjectSendStream[_NodeCompletion],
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
    except _WorkflowInterrupt as intr:
        await send_stream.send(
            _NodeCompletion(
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
            _NodeCompletion(
                node_name=node.name,
                visit=ready_work.visit,
                status="failed",
                error=_error_message(exc),
                state_delta=_StateDelta(updated={}, deleted=()),
                replay_records={},
                visit_updates={},
                exception=exc,
            )
        )
        return

    await send_stream.send(
        _NodeCompletion(
            node_name=node.name,
            visit=ready_work.visit,
            status="completed",
            output=output,
            state_delta=state_delta,
            replay_records=replays,
            visit_updates=visits,
        )
    )


class _GraphDriver:
    def __init__(
        self,
        session: _RunSession,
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
        self.topology = _GraphTopology(workflow)
        self.ready_queue: list[_ReadyWork] = []
        self.paused_requested = False

    def _next_visit(self, node_name: str) -> int:
        v_key = _visit_key(self.path, node_name)
        return self.session.root_ctx.node_visits.get(v_key, 0) + 1

    def _get_collecting_frame(self, node_name: str) -> tuple[int, str, dict[str, Any]]:
        latest = _find_latest_node_frame(self.ctx.frames, self.path, node_name)
        if latest is not None:
            return latest
        next_visit = self._next_visit(node_name)
        f_key = frame_key(self.path, node_name, next_visit, None)
        frame = _empty_frame(status="collecting")
        self.ctx.frames[f_key] = frame
        return (next_visit, f_key, frame)

    def initialize(self) -> list[_NodeCompletion]:
        """Populate initial or resumed work items and return any immediately resolved completions."""
        resolved_completions: list[_NodeCompletion] = []
        existing_at_path = [
            key
            for key in self.ctx.frames
            if isinstance((decoded := decode_json(key)), list) and len(decoded) == 4 and decoded[0] == list(self.path)
        ]

        if not existing_at_path:
            if self.ctx.completed_nodes or self.ctx.skipped_nodes:
                for node_name in self.workflow.nodes:
                    if node_name in self.ctx.completed_nodes:
                        visit = max(1, self.session.root_ctx.node_visits.get(_visit_key(self.path, node_name), 1))
                        f_key = frame_key(self.path, node_name, visit, None)
                        self.ctx.frames[f_key] = _empty_frame(status="completed")
                    elif node_name in self.ctx.skipped_nodes:
                        visit = max(1, self.session.root_ctx.node_visits.get(_visit_key(self.path, node_name), 1))
                        f_key = frame_key(self.path, node_name, visit, None)
                        self.ctx.frames[f_key] = _empty_frame(status="skipped")
                for node_name in self.workflow.nodes:
                    if node_name in self.ctx.completed_nodes:
                        self._route_outputs(node_name, self.ctx.node_outputs.get(node_name))
                for start_name in self.workflow.start_nodes:
                    if start_name in self.ctx.completed_nodes or start_name in self.ctx.skipped_nodes:
                        continue
                    visit = self._next_visit(start_name)
                    f_key = frame_key(self.path, start_name, visit, None)
                    self.ctx.frames[f_key] = _empty_frame(self.ctx.input, status="ready")
                    self.ready_queue.append(
                        _ReadyWork(node_name=start_name, node_input=self.ctx.input, visit=visit, resumed=False)
                    )
                return resolved_completions
            for start_name in self.workflow.start_nodes:
                if start_name in self.ctx.completed_nodes:
                    continue
                visit = self._next_visit(start_name)
                f_key = frame_key(self.path, start_name, visit, None)
                self.ctx.frames[f_key] = _empty_frame(self.ctx.input, status="ready")
                self.ready_queue.append(
                    _ReadyWork(node_name=start_name, node_input=self.ctx.input, visit=visit, resumed=False)
                )
            return resolved_completions

        for node_name, node_obj in self.workflow.nodes.items():
            latest = _find_latest_node_frame(self.ctx.frames, self.path, node_name)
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
                            _NodeCompletion(
                                node_name=node_name,
                                visit=visit,
                                status="completed",
                                output=answer,
                                state_delta=_StateDelta(updated={}, deleted=()),
                                replay_records={},
                                visit_updates={},
                            )
                        )
                        continue
                    frame["interrupt_id"] = None
                self.ready_queue.append(
                    _ReadyWork(
                        node_name=node_name,
                        node_input=frame.get("input"),
                        visit=visit,
                        resumed=True,
                    )
                )
            elif status == "ready":
                self.ready_queue.append(
                    _ReadyWork(
                        node_name=node_name,
                        node_input=frame.get("input"),
                        visit=visit,
                        resumed=False,
                    )
                )
        return resolved_completions

    def _reset_loop_subgraph(self, back_source: str, back_target: str) -> None:
        cycle_nodes = self.topology.cycle_bodies[(back_source, back_target)]
        for c_node in cycle_nodes:
            self.ctx.skipped_nodes.discard(c_node)
            next_visit = self._next_visit(c_node)
            next_key = frame_key(self.path, c_node, next_visit, None)
            self.ctx.frames[next_key] = _empty_frame(status="collecting")

        for tgt_name, edges in self.topology.incoming.items():
            if tgt_name in cycle_nodes:
                continue
            latest = _find_latest_node_frame(self.ctx.frames, self.path, tgt_name)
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
            node_input = _node_input_from_arrivals(node, incoming_edges, arrivals)
            frame["input"] = node_input
            frame["status"] = "ready"
            self.ctx.skipped_nodes.discard(target_name)
            self.ready_queue.append(_ReadyWork(node_name=target_name, node_input=node_input, visit=visit))
            return

        if isinstance(node, JoinNode) and node.mode == "any":
            if arrivals:
                node_input = _node_input_from_arrivals(node, incoming_edges, arrivals)
                frame["input"] = node_input
                frame["status"] = "ready"
                self.ctx.skipped_nodes.discard(target_name)
                self.ready_queue.append(_ReadyWork(node_name=target_name, node_input=node_input, visit=visit))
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
                node_input = _node_input_from_arrivals(node, incoming_edges, arrivals)
                frame["input"] = node_input
                frame["status"] = "ready"
                self.ctx.skipped_nodes.discard(target_name)
                self.ready_queue.append(_ReadyWork(node_name=target_name, node_input=node_input, visit=visit))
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
                _, tgt_f_key, tgt_frame = self._get_collecting_frame(tgt_name)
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
                        node_input = _node_input_from_arrivals(tgt_node, self.topology.incoming[tgt_name], arrivals)
                        tgt_frame["input"] = node_input
                        tgt_frame["status"] = "ready"
                        self.ctx.skipped_nodes.discard(tgt_name)
                        self.ready_queue.append(
                            _ReadyWork(node_name=tgt_name, node_input=node_input, visit=decode_json(tgt_f_key)[2])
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

    def apply_completions(self, completions: list[_NodeCompletion]) -> tuple[str, ...]:
        """Apply drained completions in graph order and return changed output node names."""
        ordered = sorted(completions, key=lambda item: self.topology.node_order[item.node_name])
        changed_outputs: list[str] = []
        for item in ordered:
            self.ctx.replay_log.update(item.replay_records)
            self.session.root_ctx.replay_log.update(item.replay_records)
            self.session.root_ctx.node_visits.update(item.visit_updates)
            if self.ctx is not self.session.root_ctx:
                self.ctx.node_visits.update(item.visit_updates)

            f_key = frame_key(self.path, item.node_name, item.visit, None)
            frame = self.ctx.frames.setdefault(f_key, _empty_frame())

            if item.status == "completed":
                _apply_state_delta(self.ctx.state, item.state_delta)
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
                _apply_state_delta(self.ctx.state, item.state_delta)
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


def _first_group_failure(failures: BaseExceptionGroup) -> BaseException:
    leaves: list[BaseException] = []
    pending: list[BaseException] = [failures]
    while pending:
        failure = pending.pop(0)
        if isinstance(failure, BaseExceptionGroup):
            pending[:0] = failure.exceptions
        else:
            leaves.append(failure)
    cancelled = anyio.get_cancelled_exc_class()
    return next((leaf for leaf in leaves if isinstance(leaf, cancelled)), leaves[0])


async def _drive_graph(
    session: _RunSession,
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

    send_stream, receive_stream = anyio.create_memory_object_stream[_NodeCompletion](max_buffer_size=math.inf)
    in_flight: set[str] = set()

    try:
        async with anyio.create_task_group() as tg:
            while True:
                if not driver.paused_requested and driver.ready_queue:
                    batch = sorted(
                        driver.ready_queue,
                        key=lambda item: driver.topology.node_order[item.node_name],
                    )
                    driver.ready_queue.clear()
                    ctx.ready = ()
                    dispatched_failures: list[_NodeCompletion] = []
                    for item in batch:
                        node_obj = workflow.nodes[item.node_name]
                        f_key = frame_key(path, item.node_name, item.visit, None)
                        frame = ctx.frames.setdefault(f_key, _empty_frame(item.node_input))
                        if not item.resumed:
                            visit_key = _visit_key(path, item.node_name)
                            try:
                                actual_visit = session.increment_visit(visit_key, workflow.max_node_visits)
                            except RuntimeError as exc:
                                dispatched_failures.append(
                                    _NodeCompletion(
                                        node_name=item.node_name,
                                        visit=item.visit,
                                        status="failed",
                                        error=_error_message(exc),
                                        state_delta=_StateDelta(updated={}, deleted=()),
                                        replay_records={},
                                        visit_updates={},
                                    )
                                )
                                continue
                            item = _ReadyWork(
                                node_name=item.node_name,
                                node_input=item.node_input,
                                visit=actual_visit,
                                resumed=False,
                            )
                            f_key = frame_key(path, item.node_name, item.visit, None)
                            frame = ctx.frames.setdefault(f_key, _empty_frame(item.node_input))
                        frame["status"] = "running"
                        frame["input"] = item.node_input
                        in_flight.add(item.node_name)
                        tg.start_soon(_node_worker, session, workflow, ctx, node_obj, item, path, send_stream)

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
                drained = [first]
                while True:
                    try:
                        drained.append(receive_stream.receive_nowait())
                    except anyio.WouldBlock:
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
    limiter = anyio.CapacityLimiter(effective_limit)
    session = _RunSession(engine, ctx, limiter, commit)
    await _drive_graph(session, workflow, ctx, path=(), commit_fn=commit)
