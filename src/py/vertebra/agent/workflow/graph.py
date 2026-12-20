"""Clean-break graph workflow definitions, typed edges, interrupts, and shared context types."""

import math
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from graphlib import CycleError, TopologicalSorter
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, Self, cast, runtime_checkable

import msgspec

from vertebra.agent.core.validation import require_positive_int
from vertebra.framework.realtime.live import LiveState
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.agent.core.context import AgentContext

__all__ = (
    "DEFAULT_ROUTE",
    "DynamicRunRecord",
    "Edge",
    "Node",
    "PendingInterrupt",
    "PlanRunStatus",
    "RequestInput",
    "RetryConfig",
    "RouteKey",
    "RouteResult",
    "RunStatus",
    "Workflow",
    "WorkflowCheckpoint",
    "WorkflowContext",
    "WorkflowLiveState",
    "route_token",
)

DEFAULT_ROUTE: Final[str] = "__DEFAULT__"
RouteKey = str | int | bool
RunStatus = Literal["running", "paused", "completed", "failed", "cancelled"]
PlanRunStatus = Literal[
    "running",
    "approval_required",
    "reconciliation_required",
    "completed",
    "failed",
    "cancelled",
]


def route_token(value: RouteKey) -> tuple[type[Any], RouteKey]:
    """Return a type-tagged route key token so ``bool`` ``True`` never collides with ``int`` ``1``."""
    raw_value = cast("object", value)
    if not isinstance(raw_value, (str, int)):
        msg = f"Route key must be str, int, or bool, got {type(value).__name__}"
        raise TypeError(msg)
    return (type(value), value)


class RetryConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Per-node or workflow-wide retry policy with exponential backoff."""

    max_attempts: int = 3
    """Maximum execution attempts including the initial run."""
    initial_delay: float = 0.25
    """Initial backoff delay in seconds before the first retry."""
    max_delay: float = 10.0
    """Maximum backoff delay cap in seconds."""
    backoff_multiplier: float = 2.0
    """Exponential multiplier applied to the delay between consecutive retries."""
    should_retry: Callable[[Exception, int], bool] | None = None
    """Optional predicate receiving ``(exc, attempt)`` to decide whether to retry."""
    get_retry_delay: Callable[[Exception, int], float] | None = None
    """Optional override receiving ``(exc, attempt)`` to compute the sleep duration in seconds."""

    def __post_init__(self) -> None:
        """Validate positive attempt count, finite non-negative delays, and backoff multiplier."""
        require_positive_int(self.max_attempts, "RetryConfig.max_attempts")
        for field_name, value in (
            ("RetryConfig.initial_delay", self.initial_delay),
            ("RetryConfig.max_delay", self.max_delay),
        ):
            raw = cast("object", value)
            if isinstance(raw, bool) or not isinstance(raw, (int, float)) or not math.isfinite(raw) or raw < 0:
                msg = f"{field_name} must be a non-negative finite number"
                raise ValueError(msg)
        raw_mult = cast("object", self.backoff_multiplier)
        if (
            isinstance(raw_mult, bool)
            or not isinstance(raw_mult, (int, float))
            or not math.isfinite(raw_mult)
            or raw_mult < 1.0
        ):
            msg = "RetryConfig.backoff_multiplier must be a finite number >= 1.0"
            raise ValueError(msg)


class RequestInput(msgspec.Struct, frozen=True, kw_only=True):
    """Human-in-the-loop pause signal returned by a node when external input is required."""

    interrupt_id: str
    """Unique identifier for this interrupt within the workflow run."""
    message: str = ""
    """Human-readable prompt describing the requested input."""
    payload: dict[str, Any] = msgspec.field(default_factory=dict)
    """Structured context payload delivered to the caller."""
    response_schema: dict[str, Any] | type[Any] | None = None
    """Optional JSON schema dict or Python/msgspec type validating the resume response."""

    def __post_init__(self) -> None:
        """Reject blank interrupt identifiers."""
        raw_id = cast("object", self.interrupt_id)
        if not isinstance(raw_id, str) or not raw_id.strip():
            msg = "RequestInput.interrupt_id must not be empty"
            raise ValueError(msg)


class PendingInterrupt(msgspec.Struct, frozen=True, kw_only=True):
    """Serializable persisted record of an unresolved human-in-the-loop interrupt."""

    interrupt_id: str
    """Unique identifier of the pending interrupt."""
    node_name: str
    """Name of the workflow node that yielded the interrupt."""
    message: str = ""
    """Human-readable prompt associated with the interrupt."""
    payload: dict[str, Any] = msgspec.field(default_factory=dict)
    """Structured context payload captured when the node paused."""
    response_schema: dict[str, Any] | None = None
    """Compiled JSON schema dict used to validate the eventual resume response."""

    def __post_init__(self) -> None:
        """Reject blank interrupt or node identifiers."""
        raw_id = cast("object", self.interrupt_id)
        if not isinstance(raw_id, str) or not raw_id.strip():
            msg = "PendingInterrupt.interrupt_id must not be empty"
            raise ValueError(msg)
        raw_node = cast("object", self.node_name)
        if not isinstance(raw_node, str) or not raw_node.strip():
            msg = "PendingInterrupt.node_name must not be empty"
            raise ValueError(msg)


class DynamicRunRecord(msgspec.Struct, frozen=True, kw_only=True):
    """Persisted replay record for a dynamic ``ctx.run_node()`` invocation."""

    run_id: str
    """Unique replay log key identifying the dynamic child invocation."""
    parent_node: str
    """Name of the parent node that invoked ``ctx.run_node()``."""
    target_node: str
    """Name of the target node executed dynamically."""
    status: Literal["completed", "failed"] = "completed"
    """Outcome status of the dynamic child run."""
    output: Any = None
    """Persisted output when ``status`` is ``"completed"``."""
    error: str | None = None
    """Error message when ``status`` is ``"failed"``."""
    use_as_output: bool = False
    """Whether the parent adopts this output if the parent returns ``None``."""
    use_sub_branch: bool = False
    """Whether the dynamic run executed with an isolated sub-branch state copy."""


class RouteResult(msgspec.Struct, frozen=True, kw_only=True):
    """Explicit routing outcome carrying the selected route key and downstream payload."""

    route: RouteKey
    """Selected route key matched against outgoing ``Edge.route`` values."""
    output: Any = None
    """Payload forwarded to downstream target nodes."""

    def __post_init__(self) -> None:
        """Validate that ``route`` is a ``str``, ``int``, or ``bool``."""
        raw_route = cast("object", self.route)
        if not isinstance(raw_route, (str, int)):
            msg = f"RouteResult.route must be str, int, or bool, got {type(self.route).__name__}"
            raise TypeError(msg)


@runtime_checkable
class Node(Protocol):
    """Executable unit in a graph ``Workflow``."""

    name: str
    rerun_on_resume: bool
    parallel_worker: bool
    max_parallel_workers: int | None
    retry_config: RetryConfig | None
    timeout_seconds: float | None

    async def run(self, ctx: "WorkflowContext", node_input: Any = None) -> Any:
        """Execute this node against ``ctx`` with upstream ``node_input``."""
        ...


class Edge(msgspec.Struct, frozen=True, kw_only=True):
    """Directed edge connecting ``source`` to ``target`` with optional route filtering."""

    source: str | Node
    """Upstream node name or ``Node`` instance."""
    target: str | Node
    """Downstream node name or ``Node`` instance."""
    route: RouteKey | Sequence[RouteKey] | None = None
    """Unconditional when ``None``, otherwise a single route key or non-empty sequence of route keys."""

    def __post_init__(self) -> None:
        """Validate endpoints and normalize route keys."""
        _endpoint_name(self.source, "Edge.source")
        _endpoint_name(self.target, "Edge.target")
        self.route_keys()

    @property
    def source_name(self) -> str:
        """Return the resolved node name for ``source``."""
        return self.source if isinstance(self.source, str) else self.source.name

    @property
    def target_name(self) -> str:
        """Return the resolved node name for ``target``."""
        return self.target if isinstance(self.target, str) else self.target.name

    def route_keys(self) -> tuple[RouteKey, ...] | None:
        """Normalize scalar route keys into 1-tuples and reject empty sequences."""
        if self.route is None:
            return None
        raw_route = cast("object", self.route)
        if isinstance(raw_route, (str, int)):
            return (raw_route,)
        if isinstance(raw_route, Sequence) and not isinstance(raw_route, (bytes, bytearray)):
            keys: list[RouteKey] = []
            for item in raw_route:
                if not isinstance(item, (str, int)):
                    msg = f"Edge.route elements must be str, int, or bool, got {type(item).__name__}"
                    raise TypeError(msg)
                keys.append(item)
            if not keys:
                msg = "Edge.route sequence must not be empty"
                raise ValueError(msg)
            return tuple(keys)
        msg = f"Edge.route must be None, str, int, bool, or a sequence of route keys, got {type(self.route).__name__}"
        raise TypeError(msg)


class WorkflowCheckpoint(msgspec.Struct, frozen=True, kw_only=True):
    """Snapshot of a workflow execution state for pause and resume capabilities."""

    run_id: str
    """Unique identifier of the workflow execution run."""
    workflow_name: str
    """Name of the ``Workflow`` definition."""
    status: str = "running"
    """Overall run status at the time the checkpoint was captured."""
    completed_nodes: tuple[str, ...] = ()
    """Sorted tuple of node names that have completed."""
    failed_nodes: tuple[str, ...] = ()
    """Sorted tuple of node names that raised an exception."""
    skipped_nodes: tuple[str, ...] = ()
    """Sorted tuple of node names skipped due to unmet conditions or unreachable branches."""
    node_outputs: dict[str, Any] = msgspec.field(default_factory=dict)
    """Mapping of completed node names to their returned outputs."""
    context_state: dict[str, Any] = msgspec.field(default_factory=dict)
    """Shared key-value dictionary mutated via ``WorkflowContext.set``."""
    pending_interrupts: tuple[PendingInterrupt, ...] = ()
    """Unresolved ``PendingInterrupt`` records awaiting external resume input."""
    resume_inputs: dict[str, Any] = msgspec.field(default_factory=dict)
    """Validated user responses keyed by ``interrupt_id``."""
    node_errors: dict[str, str] = msgspec.field(default_factory=dict)
    """Recorded error strings keyed by node name or ``"__workflow__"``."""
    node_visits: dict[str, int] = msgspec.field(default_factory=dict)
    """Cumulative execution visit counts keyed by node name."""
    active_routes: dict[str, list[str]] = msgspec.field(default_factory=dict)
    """Selected route target names recorded per routing source node."""
    replay_log: dict[str, DynamicRunRecord] = msgspec.field(default_factory=dict)
    """Replay records for committed ``ctx.run_node()`` invocations."""
    input: Any = None
    """Initial workflow input passed at run start."""
    last_output: Any = None
    """Most recently completed node output."""
    ready: tuple[str, ...] = ()
    """Ordered node names queued for dispatch."""
    frames: dict[str, dict[str, Any]] = msgspec.field(default_factory=dict)
    """Persisted scheduler frames keyed by JSON ``[nested_path, node, visit, item_index]``."""

    def to_bytes(self) -> bytes:
        """Serialize checkpoint to JSON bytes."""
        return encode_json_bytes(self)

    @classmethod
    def from_bytes(cls, data: bytes) -> Self:
        """Decode JSON bytes straight into the checkpoint type the method is called on."""
        checkpoint: Self = decode_json(data, type=cls)
        return checkpoint


type ParsedFrameKey = tuple[tuple[str, ...], str, int, int | None]


def _parse_frame_key(key: str) -> ParsedFrameKey | None:
    try:
        decoded = decode_json(key)
    except (msgspec.DecodeError, TypeError, ValueError):
        return None
    if (
        isinstance(decoded, list)
        and len(decoded) == 4
        and isinstance(decoded[0], list)
        and all(isinstance(seg, str) for seg in decoded[0])
        and isinstance(decoded[1], str)
        and isinstance(decoded[2], int)
        and not isinstance(decoded[2], bool)
        and (decoded[3] is None or (isinstance(decoded[3], int) and not isinstance(decoded[3], bool)))
    ):
        return (tuple(decoded[0]), decoded[1], decoded[2], decoded[3])
    return None


_MISSING_FRAME: Final[object] = object()


class _FrameStore(dict[str, dict[str, Any]]):
    """Indexed frame mapping keeping O(1) latest-by-node and path lookups synchronized."""

    def __init__(self, frames: Mapping[str, Mapping[str, Any]] | None = None) -> None:
        super().__init__()
        self.latest_by_node: dict[tuple[tuple[str, ...], str], tuple[int, str, dict[str, Any]]] = {}
        self.parsed_keys: dict[str, ParsedFrameKey] = {}
        self.keys_by_path: dict[tuple[str, ...], dict[str, None]] = {}
        if frames:
            if isinstance(frames, _FrameStore):
                for key, frame_val in frames.items():
                    copied = dict(frame_val)
                    parsed = frames.parsed_keys.get(key)
                    if parsed is not None:
                        self.set_indexed(key, copied, parsed)
                    else:
                        self[key] = copied
            else:
                for key, raw_val in frames.items():
                    self[key] = dict(raw_val)

    def __setitem__(self, key: str, value: dict[str, Any]) -> None:
        super().__setitem__(key, value)
        parsed = self.parsed_keys.get(key)
        if parsed is None:
            parsed = _parse_frame_key(key)
        if parsed is not None:
            self._index_entry(key, value, parsed)

    def __delitem__(self, key: str) -> None:
        super().__delitem__(key)
        self._unindex_key(key)

    if not TYPE_CHECKING:

        def __ior__(self, value: Any, /) -> Self:
            self.update(value)
            return self

    def set_indexed(self, key: str, value: dict[str, Any], parsed: ParsedFrameKey) -> None:
        """Insert or update ``key`` using pre-parsed frame metadata without JSON decoding."""
        super().__setitem__(key, value)
        self._index_entry(key, value, parsed)

    def get_or_create_indexed(
        self,
        key: str,
        parsed: ParsedFrameKey,
        factory: Callable[[], dict[str, Any]],
    ) -> dict[str, Any]:
        """Return existing frame for ``key`` or insert ``factory()`` using pre-parsed metadata."""
        existing = super().get(key)
        if existing is not None:
            return existing
        created = factory()
        self.set_indexed(key, created, parsed)
        return created

    def latest_for_node(self, path: tuple[str, ...], node_name: str) -> tuple[int, str, dict[str, Any]] | None:
        """Return ``(visit, key, frame)`` for the highest visit of ``(path, node_name)`` in O(1)."""
        return self.latest_by_node.get((path, node_name))

    def has_path(self, path: tuple[str, ...]) -> bool:
        """Return whether at least one frame exists at ``path``."""
        return bool(self.keys_by_path.get(path))

    def iter_path(self, path: tuple[str, ...]) -> Iterator[tuple[str, ParsedFrameKey, dict[str, Any]]]:
        """Yield ``(key, parsed, frame)`` for every frame at exact ``path``."""
        for key in tuple(self.keys_by_path.get(path, ())):
            parsed = self.parsed_keys.get(key)
            if parsed is not None:
                yield (key, parsed, self[key])

    def iter_prefix(self, path_prefix: tuple[str, ...]) -> Iterator[tuple[str, ParsedFrameKey, dict[str, Any]]]:
        """Yield ``(key, parsed, frame)`` for every frame whose path starts with ``path_prefix``."""
        prefix_len = len(path_prefix)
        for path in tuple(self.keys_by_path):
            if path[:prefix_len] == path_prefix:
                for key in tuple(self.keys_by_path.get(path, ())):
                    parsed = self.parsed_keys.get(key)
                    if parsed is not None:
                        yield (key, parsed, self[key])

    def clear_prefix(self, path_prefix: tuple[str, ...]) -> None:
        """Remove all frames whose path begins with ``path_prefix``."""
        prefix_len = len(path_prefix)
        matching_paths = [path for path in self.keys_by_path if path[:prefix_len] == path_prefix]
        for path in matching_paths:
            keys = self.keys_by_path.pop(path, None)
            if not keys:
                continue
            for key in keys:
                super().pop(key, None)
                parsed = self.parsed_keys.pop(key, None)
                if parsed is not None and parsed[3] is None:
                    self.latest_by_node.pop((path, parsed[1]), None)

    def parsed_key(self, key: str) -> ParsedFrameKey | None:
        """Return cached parsed tuple for ``key``, parsing once on cache miss."""
        parsed = self.parsed_keys.get(key)
        if parsed is None and key in self:
            parsed = _parse_frame_key(key)
            if parsed is not None:
                self._index_entry(key, self[key], parsed)
        return parsed

    def pop(self, key: str, *args: Any) -> Any:
        if len(args) > 1:
            msg = f"pop expected at most 2 arguments, got {len(args) + 1}"
            raise TypeError(msg)
        result = super().pop(key, _MISSING_FRAME)
        if result is _MISSING_FRAME:
            if args:
                return args[0]
            raise KeyError(key)
        self._unindex_key(key)
        return result

    def popitem(self) -> tuple[str, dict[str, Any]]:
        key, value = super().popitem()
        self._unindex_key(key)
        return (key, value)

    def setdefault(self, key: str, default: dict[str, Any]) -> dict[str, Any]:
        existing = super().get(key)
        if existing is not None:
            return existing
        self[key] = default
        return default

    def update(self, *args: Any, **kwargs: dict[str, Any]) -> None:
        if len(args) > 1:
            msg = f"update expected at most 1 argument, got {len(args)}"
            raise TypeError(msg)
        if args:
            other = args[0]
            if isinstance(other, _FrameStore):
                for key, value in other.items():
                    parsed = other.parsed_keys.get(key)
                    if parsed is not None:
                        self.set_indexed(key, value, parsed)
                    else:
                        self[key] = value
            elif isinstance(other, Mapping):
                for key, value in other.items():
                    self[key] = value
            else:
                for key, value in other:
                    self[key] = value
        for key, value in kwargs.items():
            self[key] = value

    def clear(self) -> None:
        super().clear()
        self.latest_by_node.clear()
        self.parsed_keys.clear()
        self.keys_by_path.clear()

    def _index_entry(self, key: str, value: dict[str, Any], parsed: ParsedFrameKey) -> None:
        path, node_name, visit, item_index = parsed
        self.parsed_keys[key] = parsed
        path_keys = self.keys_by_path.get(path)
        if path_keys is None:
            self.keys_by_path[path] = {key: None}
        else:
            path_keys[key] = None
        if item_index is None:
            node_key = (path, node_name)
            current = self.latest_by_node.get(node_key)
            if current is None or visit >= current[0]:
                self.latest_by_node[node_key] = (visit, key, value)

    def _unindex_key(self, key: str) -> None:
        parsed = self.parsed_keys.pop(key, None)
        if parsed is None:
            return
        path, node_name, _visit, item_index = parsed
        path_keys = self.keys_by_path.get(path)
        if path_keys is not None:
            path_keys.pop(key, None)
            if not path_keys:
                self.keys_by_path.pop(path, None)
        if item_index is None:
            node_key = (path, node_name)
            current = self.latest_by_node.get(node_key)
            if current is not None and current[1] == key:
                best: tuple[int, str, dict[str, Any]] | None = None
                for other_key in self.keys_by_path.get(path, ()):
                    other_parsed = self.parsed_keys.get(other_key)
                    if (
                        other_parsed is not None
                        and other_parsed[1] == node_name
                        and other_parsed[3] is None
                        and (best is None or other_parsed[2] > best[0])
                    ):
                        best = (other_parsed[2], other_key, self[other_key])
                if best is None:
                    self.latest_by_node.pop(node_key, None)
                else:
                    self.latest_by_node[node_key] = best


class WorkflowContext:
    """Execution context passed through nodes in a workflow graph."""

    def __init__(
        self,
        run_id: str,
        workflow_name: str,
        *,
        status: RunStatus = "running",
        state: dict[str, Any] | None = None,
        node_outputs: dict[str, Any] | None = None,
        completed_nodes: set[str] | None = None,
        failed_nodes: set[str] | None = None,
        skipped_nodes: set[str] | None = None,
        resume_inputs: Mapping[str, Any] | None = None,
        pending_interrupts: Mapping[str, PendingInterrupt] | None = None,
        node_errors: Mapping[str, str] | None = None,
        node_visits: Mapping[str, int] | None = None,
        active_routes: Mapping[str, Sequence[str]] | None = None,
        replay_log: Mapping[str, DynamicRunRecord] | None = None,
        agent_context: "AgentContext | None" = None,
        input: Any = None,
        last_output: Any = None,
        ready: Sequence[str] = (),
        frames: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> None:
        self.run_id = run_id
        self.workflow_name = workflow_name
        self.status: RunStatus = status
        self.state: dict[str, Any] = dict(state or {})
        self.node_outputs: dict[str, Any] = dict(node_outputs or {})
        self.completed_nodes: set[str] = set(completed_nodes or ())
        self.failed_nodes: set[str] = set(failed_nodes or ())
        self.skipped_nodes: set[str] = set(skipped_nodes or ())
        self.resume_inputs: dict[str, Any] = dict(resume_inputs or {})
        self.pending_interrupts: dict[str, PendingInterrupt] = dict(pending_interrupts or {})
        self.node_errors: dict[str, str] = dict(node_errors or {})
        self.node_visits: dict[str, int] = dict(node_visits or {})
        self.active_routes: dict[str, list[str]] = {
            key: list(targets) for key, targets in (active_routes or {}).items()
        }
        self.replay_log: dict[str, DynamicRunRecord] = dict(replay_log or {})
        self.agent_context: AgentContext | None = agent_context
        self.input: Any = input
        self.last_output: Any = last_output
        self.ready: tuple[str, ...] = tuple(ready)
        self._frames: _FrameStore = _FrameStore(frames)
        self._node_runner: Callable[..., Awaitable[Any]] | None = None
        self._workflow_runner: Callable[..., Awaitable[Any]] | None = None
        self._last_exception: Exception | None = None

    @property
    def frames(self) -> _FrameStore:
        """Return the indexed execution frame mapping for this context."""
        return self._frames

    @frames.setter
    def frames(self, value: Mapping[str, Mapping[str, Any]]) -> None:
        self._frames = value if isinstance(value, _FrameStore) else _FrameStore(value)

    @property
    def latest_by_node(self) -> dict[tuple[tuple[str, ...], str], tuple[int, str, dict[str, Any]]]:
        """Return the ``(path, node_name) -> (visit, key, frame)`` index for ``frames``."""
        return self._frames.latest_by_node

    def set_frame(
        self,
        path: Sequence[str],
        node_name: str,
        visit: int,
        frame: dict[str, Any],
        *,
        item_index: int | None = None,
    ) -> str:
        """Store ``frame`` at its canonical JSON key while updating frame indexes in O(1)."""
        path_tuple = path if isinstance(path, tuple) else tuple(path)
        f_key = encode_json([list(path_tuple), node_name, visit, item_index])
        self._frames.set_indexed(f_key, frame, (path_tuple, node_name, visit, item_index))
        return f_key

    def get_or_create_frame(
        self,
        path: Sequence[str],
        node_name: str,
        visit: int,
        factory: Callable[[], dict[str, Any]],
        *,
        item_index: int | None = None,
    ) -> tuple[str, dict[str, Any]]:
        """Fetch or create a frame at its canonical JSON key without decoding frame keys."""
        path_tuple = path if isinstance(path, tuple) else tuple(path)
        f_key = encode_json([list(path_tuple), node_name, visit, item_index])
        frame = self._frames.get_or_create_indexed(f_key, (path_tuple, node_name, visit, item_index), factory)
        return (f_key, frame)

    def get_output(self, step_name: str) -> Any:
        """Return the output produced by a prior completed node."""
        return self.node_outputs.get(step_name)

    def set(self, key: str, value: Any) -> None:
        """Store a value in workflow context state."""
        self.state[key] = value

    def get(self, key: str, default: Any = None) -> Any:
        """Retrieve a value from workflow context state."""
        return self.state.get(key, default)

    async def run_node(
        self,
        target: str | Node,
        node_input: Any = None,
        *,
        run_id: str | None = None,
        use_as_output: bool = False,
        use_sub_branch: bool = False,
    ) -> Any:
        """Execute a dynamic child node within an active ``WorkflowEngine`` execution."""
        if self._node_runner is None:
            msg = "WorkflowContext.run_node() cannot be called outside an active WorkflowEngine execution"
            raise RuntimeError(msg)
        return await self._node_runner(
            target,
            node_input,
            run_id=run_id,
            use_as_output=use_as_output,
            use_sub_branch=use_sub_branch,
        )


class WorkflowLiveState(LiveState):
    """Reactive server-client synchronized state for a workflow run."""

    run_id: str = ""
    workflow_name: str = ""
    status: str = "pending"
    active_nodes: list[str] = []
    completed_nodes: list[str] = []
    failed_nodes: list[str] = []
    skipped_nodes: list[str] = []
    node_outputs: dict[str, Any] = {}
    active_routes: dict[str, list[str]] = {}
    pending_interrupts: list[dict[str, Any]] = []
    node_errors: dict[str, str] = {}
    revision: int = 0

    def __init__(
        self,
        *,
        run_id: str = "",
        workflow_name: str = "",
        status: str = "pending",
        active_nodes: list[str] | None = None,
        completed_nodes: list[str] | None = None,
        failed_nodes: list[str] | None = None,
        skipped_nodes: list[str] | None = None,
        node_outputs: dict[str, Any] | None = None,
        active_routes: dict[str, list[str]] | None = None,
        pending_interrupts: list[dict[str, Any]] | None = None,
        node_errors: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(
            run_id=run_id,
            workflow_name=workflow_name,
            status=status,
            active_nodes=list(active_nodes or []),
            completed_nodes=list(completed_nodes or []),
            failed_nodes=list(failed_nodes or []),
            skipped_nodes=list(skipped_nodes or []),
            node_outputs=dict(node_outputs or {}),
            active_routes={key: list(targets) for key, targets in (active_routes or {}).items()},
            pending_interrupts=list(pending_interrupts or []),
            node_errors=dict(node_errors or {}),
            **kwargs,
        )


class Workflow:
    """Edges-first graph workflow definition satisfying ``Node`` for nesting."""

    def __init__(
        self,
        name: str,
        edges: Sequence[Edge] = (),
        *,
        nodes: Sequence[Node] = (),
        start: str | Node | Sequence[str | Node] | None = None,
        retry_config: RetryConfig | None = None,
        max_concurrency: int | None = None,
        input_schema: type[Any] | dict[str, Any] | None = None,
        max_node_visits: int = 50,
    ) -> None:
        raw_name = cast("object", name)
        if not isinstance(raw_name, str) or not raw_name.strip():
            msg = "Workflow name must not be empty"
            raise ValueError(msg)
        if max_concurrency is not None:
            require_positive_int(max_concurrency, "Workflow.max_concurrency")
        require_positive_int(max_node_visits, "Workflow.max_node_visits")

        self.name: str = name
        self.rerun_on_resume: bool = True
        self.parallel_worker: bool = False
        self.max_parallel_workers: int | None = None
        self.retry_config: RetryConfig | None = retry_config
        self.timeout_seconds: float | None = None
        self.max_concurrency: int | None = max_concurrency
        self.input_schema: type[Any] | dict[str, Any] | None = input_schema
        self.max_node_visits: int = max_node_visits

        self.nodes: dict[str, Node] = {}
        for item in nodes:
            self._register_node(item)

        self.edges: tuple[Edge, ...] = tuple(edges)
        for edge in self.edges:
            if not isinstance(cast("object", edge), Edge):
                msg = f"Workflow '{self.name}' edges entries must be Edge instances, got {type(edge).__name__}"
                raise TypeError(msg)
            if not isinstance(edge.source, str):
                self._register_node(edge.source)
            if not isinstance(edge.target, str):
                self._register_node(edge.target)

        if not self.nodes:
            msg = f"Workflow '{self.name}' must contain at least one node"
            raise ValueError(msg)

        in_degree: dict[str, int] = dict.fromkeys(self.nodes, 0)
        outgoing_by_source: dict[str, list[Edge]] = {node_name: [] for node_name in self.nodes}
        default_route_token = route_token(DEFAULT_ROUTE)
        default_route_counts: dict[str, int] = dict.fromkeys(self.nodes, 0)
        unconditional_deps: dict[str, set[str]] = {node_name: set() for node_name in self.nodes}

        for edge in self.edges:
            src = edge.source_name
            tgt = edge.target_name
            if src not in self.nodes:
                msg = f"Workflow '{self.name}' edge references unknown source node '{src}'"
                raise ValueError(msg)
            if tgt not in self.nodes:
                msg = f"Workflow '{self.name}' edge references unknown target node '{tgt}'"
                raise ValueError(msg)
            in_degree[tgt] += 1
            outgoing_by_source[src].append(edge)
            keys = edge.route_keys()
            if keys is None:
                unconditional_deps[tgt].add(src)
            else:
                for key in keys:
                    if route_token(key) == default_route_token:
                        default_route_counts[src] += 1
                        if default_route_counts[src] > 1:
                            msg = f"Workflow '{self.name}' source node '{src}' has duplicate DEFAULT_ROUTE edges"
                            raise ValueError(msg)

        try:
            TopologicalSorter(unconditional_deps).prepare()
        except CycleError as exc:
            msg = f"Workflow '{self.name}' contains an unconditional cycle"
            raise ValueError(msg) from exc

        for node_name, node_obj in self.nodes.items():
            if isinstance(node_obj, _RoutedNode) and node_obj.routes is not None:
                declared_tokens = {route_token(route) for route in node_obj.routes}
                outgoing_tokens = {
                    route_token(key) for edge in outgoing_by_source[node_name] for key in (edge.route_keys() or ())
                }
                if default_route_token in declared_tokens:
                    if declared_tokens != outgoing_tokens:
                        msg = (
                            f"Workflow '{self.name}' node '{node_name}' declared routes do not match "
                            "outgoing edge routes"
                        )
                        raise ValueError(msg)
                else:
                    non_default_outgoing = {tok for tok in outgoing_tokens if tok != default_route_token}
                    if declared_tokens != non_default_outgoing:
                        msg = (
                            f"Workflow '{self.name}' node '{node_name}' declared routes do not match "
                            "outgoing edge routes"
                        )
                        raise ValueError(msg)

        self.start_nodes: tuple[str, ...] = self._resolve_start_nodes(start, in_degree)

    def outgoing_edges(self, node_name: str) -> tuple[Edge, ...]:
        """Return all edges originating at ``node_name`` in declaration order."""
        return tuple(edge for edge in self.edges if edge.source_name == node_name)

    def incoming_edges(self, node_name: str) -> tuple[Edge, ...]:
        """Return all edges targeting ``node_name`` in declaration order."""
        return tuple(edge for edge in self.edges if edge.target_name == node_name)

    async def run(self, ctx: WorkflowContext, node_input: Any = None) -> Any:
        """Delegate nested workflow execution to the active child scheduler."""
        if ctx._workflow_runner is None:
            msg = f"Nested workflow '{self.name}' cannot run outside an active WorkflowEngine execution"
            raise RuntimeError(msg)
        return await ctx._workflow_runner(self, ctx, node_input)

    def _register_node(self, node: Node) -> None:
        raw_node = cast("object", node)
        if not isinstance(raw_node, Node):
            msg = f"Workflow '{self.name}' nodes must satisfy the Node protocol, got {type(node).__name__}"
            raise TypeError(msg)
        raw_node_name = cast("object", node.name)
        if not isinstance(raw_node_name, str) or not raw_node_name.strip():
            msg = f"Workflow '{self.name}' node name must not be empty"
            raise ValueError(msg)
        existing = self.nodes.get(node.name)
        if existing is not None:
            if existing is not node:
                msg = f"Workflow '{self.name}' has duplicate distinct nodes named '{node.name}'"
                raise ValueError(msg)
            return
        self.nodes[node.name] = node

    def _resolve_start_nodes(
        self,
        start: str | Node | Sequence[str | Node] | None,
        in_degree: Mapping[str, int],
    ) -> tuple[str, ...]:
        if start is None:
            roots = tuple(node_name for node_name, deg in in_degree.items() if deg == 0)
            if not roots:
                msg = f"Workflow '{self.name}' has no zero-indegree start nodes; specify start= explicitly"
                raise ValueError(msg)
            return roots
        raw_start = cast("object", start)
        items: tuple[str | Node, ...]
        if isinstance(raw_start, (str, Node)):
            items = (raw_start,)
        elif isinstance(raw_start, Sequence) and not isinstance(raw_start, (bytes, bytearray)):
            items = tuple(raw_start)
            if not items:
                msg = f"Workflow '{self.name}' start sequence must not be empty"
                raise ValueError(msg)
        else:
            msg = f"Workflow '{self.name}' start must be a node name, Node, or sequence, got {type(start).__name__}"
            raise TypeError(msg)

        resolved: list[str] = []
        for item in items:
            raw_item = cast("object", item)
            if isinstance(raw_item, str):
                if raw_item not in self.nodes:
                    msg = f"Workflow '{self.name}' start references unknown node '{raw_item}'"
                    raise ValueError(msg)
                resolved.append(raw_item)
            elif isinstance(raw_item, Node):
                if raw_item.name not in self.nodes:
                    msg = f"Workflow '{self.name}' start references unknown node '{raw_item.name}'"
                    raise ValueError(msg)
                if self.nodes[raw_item.name] is not raw_item:
                    msg = f"Workflow '{self.name}' has duplicate distinct nodes named '{raw_item.name}'"
                    raise ValueError(msg)
                resolved.append(raw_item.name)
            else:
                msg = f"Workflow '{self.name}' start entries must be str or Node, got {type(item).__name__}"
                raise TypeError(msg)
        return tuple(dict.fromkeys(resolved))


def _endpoint_name(endpoint: str | Node, label: str) -> str:
    raw = cast("object", endpoint)
    if isinstance(raw, str):
        if not raw.strip():
            msg = f"{label} node name must not be empty"
            raise ValueError(msg)
        return raw
    if isinstance(raw, Node):
        raw_name = cast("object", raw.name)
        if not isinstance(raw_name, str) or not raw_name.strip():
            msg = f"{label} Node.name must not be empty"
            raise ValueError(msg)
        return raw.name
    msg = f"{label} must be a node name or Node instance, got {type(endpoint).__name__}"
    raise TypeError(msg)


@runtime_checkable
class _RoutedNode(Protocol):
    """Internal structural check for nodes declaring expected outgoing routes."""

    routes: Sequence[RouteKey] | None
