"""Workflow DAG execution engine with LiveState delta broadcasting.

Provides declarative DAG workflow specification and execution with Kahn's
topological wave parallelism, conditional edge branching, timeout enforcement,
resumable checkpoints, OpenTelemetry span instrumentation, and real-time
Hybrid Logical Clock (HLC) StateDeltaFrame broadcasting over vertebra.framework.realtime.live.
"""

import hashlib
import logging
import math
import random
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import nullcontext
from graphlib import CycleError, TopologicalSorter
from typing import TYPE_CHECKING, Any, Literal, Self

import anyio
import msgspec

from vertebra.agent.confirmation import ConfirmationGate
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.framework.realtime.live import LiveState, LiveStateRoom
from vertebra.utils.serializers import decode_json, encode_json_bytes, to_json_builtins
from vertebra.utils.sync_tools import SyncLoopShardedResource

if TYPE_CHECKING:
    from vertebra.agent.workflow_store import StoredCheckpoint, WorkflowCheckpointStore

__all__ = (
    "Workflow",
    "WorkflowAction",
    "WorkflowCheckpoint",
    "WorkflowContext",
    "WorkflowEngine",
    "WorkflowLiveState",
    "WorkflowOutputBinding",
    "WorkflowPlan",
    "WorkflowPlanCheckpoint",
    "WorkflowPlanStep",
    "WorkflowReservation",
    "WorkflowStep",
    "WorkflowStepResult",
)

_DEFAULT_ACTION_TIMEOUT = 60.0
_RECONCILIATION_GRACE_SECONDS = 30.0
_LIVE_NOTIFICATION_TIMEOUT = 2.0
_ACTIVE_DISPATCHES: set[str] = set()
_ACTIVE_DISPATCH_LOCK = threading.Lock()
_LOGGER = logging.getLogger(__name__)
_PLAN_DOCUMENT_FIELDS = ("plan", "action_versions")
_TERMINAL_WORKFLOW_STATUSES = frozenset({"completed", "failed", "cancelled"})


class WorkflowStepResult(msgspec.Struct, frozen=True, kw_only=True):
    """Result of an individual workflow step execution."""

    step_name: str
    """Identifier of the executed `WorkflowStep`."""
    output: Any = None
    """Value returned by the step callable."""
    status: Literal["completed", "failed", "skipped"] = "completed"
    """Outcome state of the workflow step."""
    error: str | None = None
    """Exception message when `status` is `"failed"`."""
    duration_ms: float = 0.0
    """Wall-clock execution time of the step in milliseconds."""


class WorkflowCheckpoint(msgspec.Struct, frozen=True, kw_only=True):
    """Snapshot of a workflow execution state for pause and resume capabilities."""

    run_id: str
    """Unique identifier of the workflow execution run."""
    workflow_name: str
    """Name of the `Workflow` definition."""
    status: str = "running"
    """Overall run status at the time the checkpoint was captured."""
    completed_nodes: tuple[str, ...] = ()
    """Sorted tuple of step names that have completed."""
    failed_nodes: tuple[str, ...] = ()
    """Sorted tuple of step names that raised an exception."""
    skipped_nodes: tuple[str, ...] = ()
    """Sorted tuple of step names skipped due to unmet conditions or upstream failures."""
    node_outputs: dict[str, Any] = msgspec.field(default_factory=dict)
    """Mapping of completed step names to their returned outputs."""
    context_state: dict[str, Any] = msgspec.field(default_factory=dict)
    """Shared key-value dictionary mutated via `WorkflowContext.set`."""

    def to_bytes(self) -> bytes:
        """Serialize checkpoint to JSON bytes."""
        return encode_json_bytes(self)

    @classmethod
    def from_bytes(cls, data: bytes) -> Self:
        """Decode JSON bytes straight into the checkpoint type the method is called on."""
        checkpoint: Self = decode_json(data, type=cls)
        return checkpoint


class WorkflowAction(msgspec.Struct, frozen=True, kw_only=True):
    """Application-owned tool, revision, and visibility policy for workflow plans."""

    tool: Tool
    version: str
    kind: Literal["local", "mcp", "skill", "a2a"] = "local"
    side_effecting: bool = True
    visible_to: Callable[[AgentContext], bool] | None = None

    def __post_init__(self) -> None:
        if not self.version.strip():
            raise ValueError("Workflow action version must not be empty")

    def is_visible(self, context: AgentContext) -> bool:
        """Evaluate the publication policy before exposing an action to a planner."""
        return self.visible_to is None or self.visible_to(context)


class WorkflowOutputBinding(msgspec.Struct, frozen=True, gc=False, kw_only=True, forbid_unknown_fields=True):
    """Reference a JSON value produced by a direct dependency."""

    step_id: str
    path: tuple[str | int, ...] = ()

    def resolve(self, outputs: Mapping[str, Any]) -> Any:
        """Read dictionary fields and array indices with no attribute access."""
        try:
            value = outputs[self.step_id]
        except KeyError as exc:
            raise ValueError(f"Workflow output binding from '{self.step_id}' does not resolve") from exc
        for segment in self.path:
            match value, segment:
                case dict() as fields, str() as field:
                    try:
                        value = fields[field]
                    except KeyError as exc:
                        raise ValueError(f"Workflow output binding from '{self.step_id}' does not resolve") from exc
                case list() as items, int() as index if type(index) is int and index >= 0:
                    try:
                        value = items[index]
                    except IndexError as exc:
                        raise ValueError(f"Workflow output binding from '{self.step_id}' does not resolve") from exc
                case _:
                    raise ValueError(f"Workflow output binding from '{self.step_id}' does not resolve")
        return value


class WorkflowPlanStep(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Model-authored reference to a registered action and its prerequisites."""

    id: str
    action: str
    depends_on: tuple[str, ...] = ()
    arguments: dict[str, Any] = msgspec.field(default_factory=dict)
    bindings: dict[str, WorkflowOutputBinding] = msgspec.field(default_factory=dict)


class WorkflowPlan(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Serializable workflow definition supplied by an application or model."""

    name: str
    steps: tuple[WorkflowPlanStep, ...]

    def validate(self, actions: Mapping[str, WorkflowAction], context: AgentContext) -> None:
        """Reject invalid dependencies, unregistered actions, and unsafe input bindings."""
        if not self.name.strip():
            raise ValueError("Workflow plan name must not be empty")
        steps = {step.id: step for step in self.steps}
        if len(steps) != len(self.steps) or any(not step_id.strip() for step_id in steps):
            raise ValueError("Workflow step IDs must be nonempty and unique")
        for step in self.steps:
            action = actions.get(step.action)
            if action is None or not action.is_visible(context):
                raise ValueError(f"Workflow step '{step.id}' references an unavailable action")
            dependencies = set(step.depends_on)
            if dependencies - steps.keys():
                raise ValueError(f"Workflow step '{step.id}' has an unknown dependency")
            if any(binding.step_id not in dependencies for binding in step.bindings.values()):
                raise ValueError(f"Workflow step '{step.id}' must bind outputs from a direct dependency")
            if step.arguments.keys() & step.bindings.keys():
                raise ValueError(f"Workflow step '{step.id}' cannot bind an argument twice")
            schema = action.tool.input_schema
            provided = step.arguments.keys() | step.bindings.keys()
            if set(schema.get("required", ())) - provided:
                raise ValueError(f"Workflow step '{step.id}' is missing a required action argument")
            if schema.get("additionalProperties") is False and provided - schema.get("properties", {}).keys():
                raise ValueError(f"Workflow step '{step.id}' contains an unknown action argument")
        try:
            TopologicalSorter({name: node.depends_on for name, node in steps.items()}).prepare()
        except CycleError as exc:
            raise ValueError("Workflow plan contains a dependency cycle") from exc


class WorkflowReservation(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Persisted ownership of a dispatch, including any scoped approval ticket."""

    idempotency_key: str
    status: Literal["approval_required", "running", "uncertain"]
    attempt_id: str = ""
    confirmation_token: str | None = None
    approval_expires_at_unix_ms: int | None = None
    lease_expires_at: float | None = None


class WorkflowPlanCheckpoint(WorkflowCheckpoint, frozen=True, kw_only=True):
    """Owner-scoped snapshot for an executable workflow revision."""

    plan: WorkflowPlan
    revision: int = 1
    action_versions: dict[str, str] = msgspec.field(default_factory=dict)
    reservations: dict[str, WorkflowReservation] = msgspec.field(default_factory=dict)
    errors: dict[str, str] = msgspec.field(default_factory=dict)

    def to_stored(
        self, step_ids: Iterable[str] | None = None, *, include_plan: bool = True
    ) -> tuple[bytes, dict[str, bytes], bytes | None]:
        """Encode the run state, each step output on its own, and the plan document.

        The three values are the `state`, `outputs`, and `plan` arguments of
        `WorkflowCheckpointStore.compare_and_swap`, in that order.

        Args:
            step_ids: Steps whose outputs are encoded; `None` encodes every output.
            include_plan: Whether to encode the plan document; `False` leaves `None` in its place.
        """
        outputs = self.node_outputs
        return (
            self._state_document(),
            {step_id: encode_json_bytes(outputs[step_id]) for step_id in (outputs if step_ids is None else step_ids)},
            self._plan_document() if include_plan else None,
        )

    def _state_document(self) -> bytes:
        """Encode the fields that change as steps run, with no plan and no outputs."""
        fields = msgspec.structs.asdict(self)
        del fields["node_outputs"]
        for name in _PLAN_DOCUMENT_FIELDS:
            del fields[name]
        return encode_json_bytes(fields)

    def _plan_document(self) -> bytes:
        """Encode the fields that change only when the plan is created or revised."""
        return encode_json_bytes({name: getattr(self, name) for name in _PLAN_DOCUMENT_FIELDS})

    @classmethod
    def from_stored(cls, stored: "StoredCheckpoint") -> Self:
        """Decode a stored state document with its plan document and per-step outputs.

        The state and plan documents are JSON objects with disjoint keys, so
        they are joined into one object and decoded in a single typed pass.
        """
        document = stored.state[:-1] + b"," + stored.plan[1:] if stored.plan else stored.state
        checkpoint: Self = decode_json(document, type=cls)
        return msgspec.structs.replace(
            checkpoint, node_outputs={step_id: decode_json(output) for step_id, output in stored.outputs.items()}
        )


class WorkflowContext:
    """Execution context passed through steps in a workflow DAG."""

    def __init__(
        self,
        run_id: str,
        workflow_name: str,
        *,
        state: dict[str, Any] | None = None,
        node_outputs: dict[str, Any] | None = None,
        completed_nodes: set[str] | None = None,
        failed_nodes: set[str] | None = None,
        skipped_nodes: set[str] | None = None,
    ) -> None:
        self.run_id = run_id
        self.workflow_name = workflow_name
        self.state: dict[str, Any] = dict(state or {})
        self.node_outputs: dict[str, Any] = dict(node_outputs or {})
        self.completed_nodes: set[str] = set(completed_nodes or ())
        self.failed_nodes: set[str] = set(failed_nodes or ())
        self.skipped_nodes: set[str] = set(skipped_nodes or ())

    def get_output(self, step_name: str) -> Any:
        """Return the output produced by a prior completed step."""
        return self.node_outputs.get(step_name)

    def set(self, key: str, value: Any) -> None:
        """Store a value in workflow context state."""
        self.state[key] = value

    def get(self, key: str, default: Any = None) -> Any:
        """Retrieve a value from workflow context state."""
        return self.state.get(key, default)


class WorkflowStep(msgspec.Struct, frozen=True, kw_only=True):
    """Declarative step within a workflow DAG."""

    name: str
    """Unique step identifier within the `Workflow`."""
    fn: Callable[[WorkflowContext], Any]
    """Sync or async callable receiving `WorkflowContext` and returning the step output."""
    depends_on: tuple[str, ...] = ()
    """Upstream step names that must complete before this step is scheduled."""
    description: str = ""
    """Human-readable description of the workflow step."""
    timeout_seconds: float | None = None
    """Optional per-step execution timeout in seconds."""
    condition: Callable[[WorkflowContext], bool] | None = None
    """Optional predicate evaluated before execution; skips the step when `False`."""

    def __post_init__(self) -> None:
        """Validate optional step timeout."""
        if self.timeout_seconds is not None:
            require_positive_finite(self.timeout_seconds, "WorkflowStep.timeout_seconds")


class WorkflowLiveState(LiveState):
    """Reactive server-client synchronized state for a workflow run."""

    run_id: str = ""
    workflow_name: str = ""
    status: str = "pending"
    active_nodes: list[str] = []
    completed_nodes: list[str] = []
    node_outputs: dict[str, Any] = {}
    revision: int = 0

    def __init__(
        self,
        *,
        run_id: str = "",
        workflow_name: str = "",
        status: str = "pending",
        active_nodes: list[str] | None = None,
        completed_nodes: list[str] | None = None,
        node_outputs: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(
            run_id=run_id,
            workflow_name=workflow_name,
            status=status,
            active_nodes=list(active_nodes or []),
            completed_nodes=list(completed_nodes or []),
            node_outputs=dict(node_outputs or {}),
            **kwargs,
        )


class Workflow:
    """Directed acyclic graph (DAG) workflow specification."""

    def __init__(self, name: str, *, steps: Sequence[WorkflowStep] = ()) -> None:
        self.name = name
        self.steps: dict[str, WorkflowStep] = {}
        for step in steps:
            self.add(step)

    def add(self, step: WorkflowStep) -> WorkflowStep:
        """Register a pre-constructed WorkflowStep."""
        self.steps[step.name] = step
        return step

    def add_step(
        self,
        name: str,
        fn: Callable[[WorkflowContext], Any],
        *,
        depends_on: Sequence[str] = (),
        description: str = "",
        timeout_seconds: float | None = None,
        condition: Callable[[WorkflowContext], bool] | None = None,
    ) -> WorkflowStep:
        """Add a step callable to the workflow."""
        step = WorkflowStep(
            name=name,
            fn=fn,
            depends_on=tuple(depends_on),
            description=description,
            timeout_seconds=timeout_seconds,
            condition=condition,
        )
        return self.add(step)

    def topological_waves(self) -> list[list[WorkflowStep]]:
        """Compute execution waves via Kahn's topological sort algorithm."""
        for name, step in self.steps.items():
            for dep in step.depends_on:
                if dep not in self.steps:
                    raise ValueError(f"Unknown dependency '{dep}' for step '{name}'")

        in_degree: dict[str, int] = {name: len(step.depends_on) for name, step in self.steps.items()}
        dependents: dict[str, list[str]] = {name: [] for name in self.steps}
        for name, step in self.steps.items():
            for dep in step.depends_on:
                dependents[dep].append(name)

        waves: list[list[WorkflowStep]] = []
        current_wave = [name for name, deg in in_degree.items() if deg == 0]
        visited_count = 0

        while current_wave:
            current_wave.sort()
            waves.append([self.steps[name] for name in current_wave])
            visited_count += len(current_wave)
            next_wave: list[str] = []
            for name in current_wave:
                for dep_of in dependents[name]:
                    in_degree[dep_of] -= 1
                    if in_degree[dep_of] == 0:
                        next_wave.append(dep_of)
            current_wave = next_wave

        if visited_count != len(self.steps):
            raise RuntimeError(f"Cycle detected in workflow DAG '{self.name}'")
        return waves


class WorkflowEngine:
    """Executes Workflow DAGs with parallel waves, telemetry, and live HLC broadcasting."""

    def __init__(
        self,
        *,
        telemetry: AgentTelemetryRecorder | None = None,
        live_room: LiveStateRoom | None = None,
        plan_live_room: Callable[[str, str], LiveStateRoom | None] | None = None,
        max_concurrent_steps: int = 16,
        run_timeout_seconds: float | None = None,
        watchdog_interval: float | None = None,
        store_ttl_seconds: int | None = None,
    ) -> None:
        """Configure telemetry, live publication, timeouts, retention, and plan step concurrency.

        Args:
            telemetry: Recorder for workflow and plan step spans.
            live_room: Room that receives `run` and `resume_run` progress.
            plan_live_room: Resolver from `(owner_id, run_id)` to the room for a plan run.
            max_concurrent_steps: Most plan steps one round reserves and dispatches together.
            run_timeout_seconds: Optional overall workflow run timeout used to compute default store TTL.
            watchdog_interval: Optional watchdog interval in seconds used to compute default store TTL.
            store_ttl_seconds: Explicit checkpoint store retention in seconds, or ``None`` to derive from
                ``run_timeout_seconds`` and ``watchdog_interval`` with a 24-hour minimum.

        Raises:
            ValueError: If any numeric limit or timing option is a ``bool``, non-finite, or not positive.
        """
        validated_concurrency = require_positive_int(max_concurrent_steps, "max_concurrent_steps")
        validated_run_timeout = (
            require_positive_finite(run_timeout_seconds, "run_timeout_seconds")
            if run_timeout_seconds is not None
            else None
        )
        validated_watchdog = (
            require_positive_finite(watchdog_interval, "watchdog_interval") if watchdog_interval is not None else None
        )
        resolved_store_ttl = (
            require_positive_int(store_ttl_seconds, "store_ttl_seconds")
            if store_ttl_seconds is not None
            else max(
                86_400,
                math.ceil(validated_run_timeout or 0) + max(3600, math.ceil((validated_watchdog or 0) * 4)),
            )
        )
        self.telemetry = telemetry
        self.live_room = live_room
        self.plan_live_room = plan_live_room
        self.max_concurrent_steps = validated_concurrency
        self.run_timeout_seconds = validated_run_timeout
        self.watchdog_interval = validated_watchdog
        self.store_ttl_seconds = resolved_store_ttl
        self._plan_notification_locks = SyncLoopShardedResource(anyio.Lock)

    def to_checkpoint(self, ctx: WorkflowContext, status: str = "running") -> WorkflowCheckpoint:
        """Create a resumable checkpoint from the current context state."""
        return WorkflowCheckpoint(
            run_id=ctx.run_id,
            workflow_name=ctx.workflow_name,
            status=status,
            completed_nodes=tuple(sorted(ctx.completed_nodes)),
            failed_nodes=tuple(sorted(ctx.failed_nodes)),
            skipped_nodes=tuple(sorted(ctx.skipped_nodes)),
            node_outputs=dict(ctx.node_outputs),
            context_state=dict(ctx.state),
        )

    async def run(
        self,
        workflow: Workflow,
        initial_state: Mapping[str, Any] | None = None,
    ) -> WorkflowContext:
        """Execute all steps in the workflow respecting dependencies and conditions."""
        waves = workflow.topological_waves()
        run_id = f"run_{uuid.uuid4().hex[:12]}"
        ctx = WorkflowContext(
            run_id=run_id,
            workflow_name=workflow.name,
            state=dict(initial_state or {}),
        )
        timeout_cm = (
            anyio.fail_after(self.run_timeout_seconds) if self.run_timeout_seconds is not None else nullcontext()
        )
        with timeout_cm:
            return await self._execute_waves(workflow, waves, ctx)

    async def resume_run(
        self,
        workflow: Workflow,
        checkpoint: WorkflowCheckpoint,
    ) -> WorkflowContext:
        """Resume execution of a workflow from a previously saved checkpoint."""
        if checkpoint.workflow_name != workflow.name:
            raise ValueError(
                f"Checkpoint workflow '{checkpoint.workflow_name}' does not match workflow '{workflow.name}'"
            )
        waves = workflow.topological_waves()
        ctx = WorkflowContext(
            run_id=checkpoint.run_id,
            workflow_name=workflow.name,
            state=dict(checkpoint.context_state),
            node_outputs=dict(checkpoint.node_outputs),
            completed_nodes=set(checkpoint.completed_nodes),
            failed_nodes=set(checkpoint.failed_nodes),
            skipped_nodes=set(checkpoint.skipped_nodes),
        )
        if checkpoint.status in _TERMINAL_WORKFLOW_STATUSES:
            return ctx
        timeout_cm = (
            anyio.fail_after(self.run_timeout_seconds) if self.run_timeout_seconds is not None else nullcontext()
        )
        with timeout_cm:
            return await self._execute_waves(workflow, waves, ctx)

    async def _prune_expired_checkpoints(self, store: "WorkflowCheckpointStore") -> None:
        """Perform best-effort retention cleanup when the store supports ``prune_expired``."""
        prune = getattr(store, "prune_expired", None)
        if not callable(prune):
            return
        try:
            await maybe_await(prune(max_age_seconds=self.store_ttl_seconds))
        except Exception:
            _LOGGER.debug("Best-effort workflow checkpoint pruning failed", exc_info=True)

    async def run_plan(
        self,
        plan: WorkflowPlan,
        *,
        actions: Mapping[str, WorkflowAction],
        store: "WorkflowCheckpointStore",
        context: AgentContext,
        confirmation_gate: ConfirmationGate | None = None,
        run_id: str | None = None,
    ) -> WorkflowPlanCheckpoint:
        """Start or continue an owner-scoped executable plan using durable dispatch reservations."""
        timeout_cm = (
            anyio.fail_after(self.run_timeout_seconds) if self.run_timeout_seconds is not None else nullcontext()
        )
        with timeout_cm:
            run = _PlanRun(self, store, context, actions, confirmation_gate)
            plan.validate(run.actions, context)
            await self._prune_expired_checkpoints(store)
            checkpoint = WorkflowPlanCheckpoint(
                run_id=run_id or f"run_{uuid.uuid4().hex}",
                workflow_name=plan.name,
                plan=plan,
                action_versions={step.id: actions[step.action].version for step in plan.steps},
            )
            if not await run.insert(checkpoint):
                _, existing = await run.load(checkpoint.run_id)
                if not ConfirmationGate.arguments_equal(existing.plan, plan):
                    raise ValueError("Workflow run ID already belongs to a different plan")
            return await run.advance(checkpoint.run_id)

    async def resume_plan(
        self,
        run_id: str,
        *,
        actions: Mapping[str, WorkflowAction],
        store: "WorkflowCheckpointStore",
        context: AgentContext,
        confirmation_gate: ConfirmationGate | None = None,
    ) -> WorkflowPlanCheckpoint:
        """Continue ready nodes and return unresolved reservations for reconciliation."""
        timeout_cm = (
            anyio.fail_after(self.run_timeout_seconds) if self.run_timeout_seconds is not None else nullcontext()
        )
        with timeout_cm:
            await self._prune_expired_checkpoints(store)
            return await _PlanRun(self, store, context, actions, confirmation_gate).advance(run_id)

    async def cancel_plan(
        self,
        run_id: str,
        *,
        store: "WorkflowCheckpointStore",
        context: AgentContext,
        reason: str = "",
    ) -> WorkflowPlanCheckpoint:
        """Cancel a non-terminal plan run, clearing pending approval reservations idempotently."""
        run = _PlanRun(self, store, context, {})

        def cancel(current: WorkflowPlanCheckpoint) -> WorkflowPlanCheckpoint:
            if current.status in _TERMINAL_WORKFLOW_STATUSES:
                return current
            reservations = {
                step_id: record
                for step_id, record in current.reservations.items()
                if record.status != "approval_required"
            }
            state = dict(current.context_state)
            if reason:
                state["cancellation_reason"] = reason
            return msgspec.structs.replace(
                current,
                status="cancelled",
                reservations=reservations,
                context_state=state,
            )

        cancelled = await run._commit(run_id, cancel)
        assert cancelled is not None
        return cancelled

    async def revise_plan(
        self,
        run_id: str,
        plan: WorkflowPlan,
        *,
        actions: Mapping[str, WorkflowAction],
        store: "WorkflowCheckpointStore",
        context: AgentContext,
        expected_revision: int | None = None,
    ) -> WorkflowPlanCheckpoint:
        """Publish a plan revision while preserving reserved and finalized nodes."""
        run = _PlanRun(self, store, context, actions)
        plan.validate(run.actions, context)
        proposed = {step.id: step for step in plan.steps}
        versions = {step.id: run.actions[step.action].version for step in plan.steps}

        def revise(current: WorkflowPlanCheckpoint) -> WorkflowPlanCheckpoint:
            if current.status in _TERMINAL_WORKFLOW_STATUSES:
                raise ValueError(f"Cannot revise workflow plan in terminal status '{current.status}'")
            if expected_revision is not None and current.revision != expected_revision:
                raise ValueError("Workflow plan revision changed")
            if plan.name != current.plan.name:
                raise ValueError("A workflow revision must retain the original name")
            protected = set(current.completed_nodes) | set(current.failed_nodes) | current.reservations.keys()
            for step in current.plan.steps:
                if step.id in protected and (
                    not ConfirmationGate.arguments_equal(step, proposed.get(step.id))
                    or current.action_versions[step.id] != versions.get(step.id)
                ):
                    raise ValueError(f"A workflow revision cannot change started step '{step.id}'")
            return run.settle(
                msgspec.structs.replace(
                    current, plan=plan, revision=current.revision + 1, action_versions=versions, skipped_nodes=()
                )
            )

        revised = await run._commit(run_id, revise)
        assert revised is not None
        return revised

    async def reconcile_plan(
        self,
        run_id: str,
        step_id: str,
        *,
        idempotency_key: str,
        outcome: Literal["completed", "not_applied", "failed"],
        output: Any = None,
        worker_stopped: bool = False,
        store: "WorkflowCheckpointStore",
        context: AgentContext,
    ) -> WorkflowPlanCheckpoint:
        """Resolve a blocked reservation after confirming the dispatch is no longer running."""
        if outcome not in ("completed", "not_applied", "failed"):
            raise ValueError("Unknown workflow reconciliation outcome")
        run = _PlanRun(self, store, context, {})
        recovered = to_json_builtins(output) if outcome == "completed" else None

        def reconcile(current: WorkflowPlanCheckpoint) -> WorkflowPlanCheckpoint:
            reservation = current.reservations.get(step_id)
            if (
                reservation is None
                or reservation.status == "approval_required"
                or reservation.idempotency_key != idempotency_key
            ):
                raise ValueError("The workflow step has no matching unresolved dispatch")
            if reservation.status == "running":
                with _ACTIVE_DISPATCH_LOCK:
                    active = reservation.attempt_id in _ACTIVE_DISPATCHES
                if active or not worker_stopped or not _dispatch_lease_expired(reservation):
                    raise ValueError("The workflow dispatch must stop and its lease must expire before recovery")
            return run.finalize(
                current,
                step_id,
                outcome=outcome,
                output=recovered,
                error="Workflow action failed during dispatch" if outcome == "failed" else None,
            )

        revised = await run._commit(run_id, reconcile, (step_id,) if outcome == "completed" else ())
        assert revised is not None
        return revised

    async def _execute_waves(
        self,
        workflow: Workflow,
        waves: list[list[WorkflowStep]],
        ctx: WorkflowContext,
    ) -> WorkflowContext:
        """Execute topological waves with parallel task groups and live delta broadcasts."""
        live_state = WorkflowLiveState(
            run_id=ctx.run_id,
            workflow_name=workflow.name,
            status="running",
            active_nodes=[],
            completed_nodes=sorted(ctx.completed_nodes),
            node_outputs=dict(ctx.node_outputs),
        )

        broadcast_lock = anyio.Lock()

        async def _sync_and_broadcast() -> None:
            if self.live_room is not None:
                async with broadcast_lock:
                    await self.live_room.broadcast_pending()

        if self.live_room is not None:
            self.live_room.state = live_state
            await _sync_and_broadcast()

        active_nodes: set[str] = set()
        limiter = anyio.CapacityLimiter(self.max_concurrent_steps)

        try:
            for wave in waves:
                steps_to_run: list[WorkflowStep] = []
                for step in wave:
                    if step.name in ctx.completed_nodes or step.name in ctx.skipped_nodes:
                        continue

                    if any(dep in ctx.failed_nodes for dep in step.depends_on):
                        ctx.skipped_nodes.add(step.name)
                        continue

                    if step.condition is not None and not step.condition(ctx):
                        ctx.skipped_nodes.add(step.name)
                        continue

                    steps_to_run.append(step)

                if not steps_to_run:
                    continue

                async def _run_single_step(target_step: WorkflowStep) -> None:
                    async with limiter:
                        async with broadcast_lock:
                            active_nodes.add(target_step.name)
                            live_state.active_nodes = sorted(active_nodes)
                        await _sync_and_broadcast()

                        try:
                            span = (
                                self.telemetry.span_workflow_step(workflow.name, ctx.run_id, target_step.name)
                                if self.telemetry is not None
                                else nullcontext()
                            )
                            timeout_cm = (
                                anyio.fail_after(target_step.timeout_seconds)
                                if target_step.timeout_seconds is not None
                                else nullcontext()
                            )
                            with span, timeout_cm:
                                outcome = await maybe_await(target_step.fn(ctx))

                            ctx.node_outputs[target_step.name] = outcome
                            ctx.completed_nodes.add(target_step.name)

                            async with broadcast_lock:
                                active_nodes.discard(target_step.name)
                                live_state.active_nodes = sorted(active_nodes)
                                live_state.completed_nodes = sorted(ctx.completed_nodes)
                                live_state.node_outputs = dict(ctx.node_outputs)
                            await _sync_and_broadcast()

                        except BaseException as exc:
                            ctx.failed_nodes.add(target_step.name)
                            async with broadcast_lock:
                                active_nodes.discard(target_step.name)
                                live_state.active_nodes = sorted(active_nodes)
                                live_state.status = "failed"
                            await _sync_and_broadcast()
                            raise exc

                async with anyio.create_task_group() as tg:
                    for step in steps_to_run:
                        tg.start_soon(_run_single_step, step)

            live_state.status = "completed"
            live_state.active_nodes = []
            await _sync_and_broadcast()

        except BaseException as exc:
            live_state.status = "failed"
            live_state.active_nodes = []
            await _sync_and_broadcast()
            raise exc
        else:
            return ctx


class _PreparedStep(msgspec.Struct, frozen=True, kw_only=True):
    """One ready plan step after checks, binding, authorization, and approval resolution.

    `reservation` is None only when `failure` is set. Garbage-collector
    tracking stays on because the struct references a `Tool` and an `AgentContext`.
    """

    step: WorkflowPlanStep
    tool: Tool
    arguments: dict[str, Any]
    key: str
    context: AgentContext
    ambiguous_on_failure: bool
    timeout: float
    reservation: WorkflowReservation | None
    confirmation_token: str | None = None
    proposed_token: str | None = None
    failure: str | None = None


class _PlanRun:
    """Owner-scoped compare-and-swap runner for authored plans.

    The runner carries the head: the store revision and decoded checkpoint of
    its last load or committed write. Every write swaps from the head, so the
    store is read once per call and again only after a lost swap.
    """

    def __init__(
        self,
        engine: WorkflowEngine,
        store: "WorkflowCheckpointStore",
        context: AgentContext,
        actions: Mapping[str, WorkflowAction],
        confirmation_gate: ConfirmationGate | None = None,
    ) -> None:
        owner_id = context.identity.owner_key()
        if owner_id is None:
            raise PermissionError("An authenticated owner is required for durable workflows")
        self.engine = engine
        self.store = store
        self.context = context
        self.actions = dict(actions)
        self.owner_id = owner_id
        self.gate = confirmation_gate
        self._head: tuple[int, WorkflowPlanCheckpoint] | None = None
        self._commit_lock = anyio.Lock()

    async def load(self, run_id: str) -> tuple[int, WorkflowPlanCheckpoint]:
        """Read the run from the store and make it the head."""
        self._head = None
        stored = await self.store.load(self.owner_id, run_id)
        if stored is None:
            raise KeyError(run_id)
        checkpoint = WorkflowPlanCheckpoint.from_stored(stored)
        if checkpoint.run_id != run_id:
            raise ValueError("Workflow checkpoint run ID does not match its storage key")
        self._head = (stored.revision, checkpoint)
        return self._head

    async def insert(self, checkpoint: WorkflowPlanCheckpoint) -> bool:
        """Create the run at store revision 1; report False when the run already exists."""
        async with self._commit_lock:
            if not await self._swap(None, checkpoint, (), plan_changed=True):
                return False
            self._head = (1, checkpoint)
            await self._notify(checkpoint)
            return True

    async def _commit(
        self,
        run_id: str,
        build: Callable[[WorkflowPlanCheckpoint], WorkflowPlanCheckpoint | None],
        changed_outputs: Sequence[str] = (),
        *,
        max_cas_retries: int = 16,
    ) -> WorkflowPlanCheckpoint | None:
        """Apply `build` to the head and swap the result in, reloading after each lost swap.

        `build` returns None to abandon the commit. A result equal to the head
        is returned with no write. The plan document is written only when the
        plan revision changes.
        """
        async with self._commit_lock:
            retries = 0
            while True:
                store_revision, current = self._head or await self.load(run_id)
                updated = build(current)
                if updated is None:
                    return None
                if updated == current:
                    return updated
                if await self._swap(
                    store_revision, updated, changed_outputs, plan_changed=updated.revision != current.revision
                ):
                    self._head = (store_revision + 1, updated)
                    await self._notify(updated)
                    return updated
                if retries >= max_cas_retries:
                    self._head = None
                    raise RuntimeError("Workflow checkpoint compare_and_swap retry limit exceeded")
                retries += 1
                await anyio.sleep(random.uniform(0.001, 0.005))
                await self.load(run_id)

    async def _swap(
        self,
        store_revision: int | None,
        checkpoint: WorkflowPlanCheckpoint,
        changed_outputs: Sequence[str],
        *,
        plan_changed: bool,
    ) -> bool:
        try:
            state, outputs, plan = checkpoint.to_stored(changed_outputs, include_plan=plan_changed)
            return await self.store.compare_and_swap(
                self.owner_id, checkpoint.run_id, store_revision, state, outputs, plan
            )
        except BaseException:
            self._head = None
            raise

    async def advance(self, run_id: str) -> WorkflowPlanCheckpoint:
        """Run rounds of ready steps from the head until none is ready, then settle the run.

        A round prepares up to `max_concurrent_steps` ready steps in plan order,
        writes every reservation in one commit, and dispatches the running steps
        concurrently. An error raised while preparing a step is re-raised after
        the steps prepared before it finish.
        """
        limit = self.engine.max_concurrent_steps
        cas_losses = 0
        while True:
            _, current = self._head or await self.load(run_id)
            if current.status in _TERMINAL_WORKFLOW_STATUSES:
                return current
            self.context.cancellation_token.raise_if_cancelled()
            completed = set(current.completed_nodes)
            finished = completed | set(current.failed_nodes) | set(current.skipped_nodes)
            ready = [
                step
                for step in current.plan.steps
                if step.id not in finished
                and set(step.depends_on) <= completed
                and self._can_advance(current.reservations.get(step.id))
            ][:limit]
            if not ready:
                settled = await self._commit(run_id, self._against(current, self.settle))
                if settled is not None:
                    return settled
                cas_losses += 1
                if cas_losses > 16:
                    raise RuntimeError("Workflow checkpoint compare_and_swap retry limit exceeded")
                continue
            batch: list[_PreparedStep] = []
            error: Exception | None = None
            try:
                for step in ready:
                    prepared = await self._prepare(current, step)
                    batch.append(prepared)
            except Exception as exc:
                _LOGGER.debug("Workflow step preparation raised exception", exc_info=True)
                error = exc
            except BaseException:
                self._reject_proposals(batch)
                raise
            if batch:
                committed = await self._run_round(current, batch)
                if committed:
                    cas_losses = 0
                else:
                    cas_losses += 1
                    if cas_losses > 16:
                        raise RuntimeError("Workflow checkpoint compare_and_swap retry limit exceeded")
            if error is not None:
                raise error

    def finalize(
        self,
        current: WorkflowPlanCheckpoint,
        step_id: str,
        *,
        outcome: Literal["completed", "not_applied", "failed", "uncertain"],
        output: Any = None,
        error: str | None = None,
    ) -> WorkflowPlanCheckpoint:
        completed, failed = set(current.completed_nodes), set(current.failed_nodes)
        reservations, outputs, errors = dict(current.reservations), dict(current.node_outputs), dict(current.errors)
        if outcome == "uncertain":
            reservations[step_id] = msgspec.structs.replace(reservations[step_id], status="uncertain")
        else:
            reservations.pop(step_id, None)
        if outcome == "completed":
            completed.add(step_id)
            outputs[step_id] = output
        elif outcome == "failed":
            failed.add(step_id)
        errors.pop(step_id, None)
        if error is not None:
            errors[step_id] = error
        return self.settle(
            msgspec.structs.replace(
                current,
                reservations=reservations,
                completed_nodes=tuple(sorted(completed)),
                failed_nodes=tuple(sorted(failed)),
                node_outputs=outputs,
                errors=errors,
            )
        )

    @staticmethod
    def settle(checkpoint: WorkflowPlanCheckpoint) -> WorkflowPlanCheckpoint:
        blocked = set(checkpoint.failed_nodes)
        while True:
            previous = len(blocked)
            blocked.update(step.id for step in checkpoint.plan.steps if blocked.intersection(step.depends_on))
            if len(blocked) == previous:
                break
        reservations = {record.status for record in checkpoint.reservations.values()}
        remaining = {step.id for step in checkpoint.plan.steps} - blocked - set(checkpoint.completed_nodes)
        if checkpoint.status == "cancelled":
            status = "cancelled"
        else:
            status = "running"
            if "uncertain" in reservations or any(
                record.status == "running" and _dispatch_lease_expired(record)
                for record in checkpoint.reservations.values()
            ):
                status = "reconciliation_required"
            elif "approval_required" in reservations:
                status = "approval_required"
            elif not remaining:
                status = "failed" if blocked else "completed"
        return msgspec.structs.replace(
            checkpoint, status=status, skipped_nodes=tuple(sorted(blocked - set(checkpoint.failed_nodes)))
        )

    @staticmethod
    def _against(
        expected: WorkflowPlanCheckpoint, build: Callable[[WorkflowPlanCheckpoint], WorkflowPlanCheckpoint]
    ) -> Callable[[WorkflowPlanCheckpoint], WorkflowPlanCheckpoint | None]:
        """Build only while the head is still the checkpoint a decision was made from.

        After a lost swap the head is a reloaded checkpoint, so the commit is
        abandoned and the caller decides again from the new head.
        """
        return lambda head: build(head) if head is expected else None

    def _can_advance(self, reservation: WorkflowReservation | None) -> bool:
        if reservation is None:
            return True
        if reservation.status != "approval_required" or self.gate is None:
            return False
        ticket = self.gate.get_ticket(reservation.confirmation_token or "")
        if ticket is not None:
            return ticket.status != "pending"
        expires = reservation.approval_expires_at_unix_ms
        return expires is None or expires <= int(time.time() * 1000)

    async def _prepare(self, current: WorkflowPlanCheckpoint, step: WorkflowPlanStep) -> _PreparedStep:
        """Check, bind, authorize, and resolve approval for one ready step without writing.

        Raises:
            PermissionError: If the action is unavailable to the caller.
            ValueError: If the action version, timeout, or confirmation gate is invalid.
        """
        action = self.actions.get(step.action)
        if action is None or not action.is_visible(self.context):
            raise PermissionError(f"Workflow step '{step.id}' references an unavailable action")
        if action.version != current.action_versions[step.id]:
            raise ValueError(f"Workflow action '{step.action}' changed version")
        arguments = dict(step.arguments)
        arguments.update((key, binding.resolve(current.node_outputs)) for key, binding in step.bindings.items())
        key = hashlib.sha256(
            encode_json_bytes(
                [self.owner_id, current.run_id, step.id, step.action, action.version, _ordered(arguments)]
            )
        ).hexdigest()
        call_context = AgentContext(
            identity=self.context.identity,
            session_id=current.run_id,
            turn_id=step.id,
            cancellation_token=self.context.cancellation_token,
            progress_reporter=self.context.progress_reporter,
            trace_context=self.context.trace_context,
            metadata={**self.context.metadata, "idempotency_key": key},
        )
        await action.tool.authorize(call_context)
        timeout = require_positive_finite(
            action.tool.timeout_seconds if action.tool.timeout_seconds is not None else _DEFAULT_ACTION_TIMEOUT,
            "Workflow action timeout",
        )

        running_reservation = WorkflowReservation(
            idempotency_key=key,
            status="running",
            attempt_id=uuid.uuid4().hex,
            lease_expires_at=time.time() + timeout + _RECONCILIATION_GRACE_SECONDS,
        )
        reservation: WorkflowReservation | None = running_reservation
        confirmation_token = proposed_token = failure = None
        ambiguous_on_failure = action.side_effecting or action.tool.requires_confirmation
        if ambiguous_on_failure:
            gate = self.gate
            if gate is None:
                raise ValueError("Workflow side effects require a ConfirmationGate")
            existing = current.reservations.get(step.id)
            ticket = gate.get_ticket(existing.confirmation_token or "") if existing is not None else None
            if ticket is not None and ticket.status == "rejected":
                reservation, failure = None, "Approval rejected"
            elif ticket is not None and gate.can_consume_call_approval(
                ticket.token,
                tool_name=step.action,
                arguments=arguments,
                owner_id=self.owner_id,
                scope=("workflow", current.run_id, key),
            ):
                confirmation_token = ticket.token
                reservation = msgspec.structs.replace(running_reservation, confirmation_token=ticket.token)
            else:
                proposed = gate.request_confirmation(
                    step.action,
                    key,
                    arguments,
                    owner_id=self.owner_id,
                    agent_name="workflow",
                    session_id=current.run_id,
                )
                proposed_token = proposed.token
                reservation = WorkflowReservation(
                    idempotency_key=key,
                    status="approval_required",
                    confirmation_token=proposed.token,
                    approval_expires_at_unix_ms=proposed.expires_at_unix_ms,
                )
        return _PreparedStep(
            step=step,
            tool=action.tool,
            arguments=arguments,
            key=key,
            context=call_context,
            ambiguous_on_failure=ambiguous_on_failure,
            timeout=timeout,
            reservation=reservation,
            confirmation_token=confirmation_token,
            proposed_token=proposed_token,
            failure=failure,
        )

    async def _run_round(self, current: WorkflowPlanCheckpoint, batch: Sequence[_PreparedStep]) -> bool:
        """Write every prepared result in one commit, then dispatch the running steps concurrently.

        Running attempt ids are registered before the write, so `reconcile_plan`
        in this process refuses them from the moment their reservation exists.
        """
        running = [
            prepared
            for prepared in batch
            if prepared.reservation is not None and prepared.reservation.status == "running"
        ]
        attempt_ids = [prepared.reservation.attempt_id for prepared in running if prepared.reservation is not None]

        def apply(head: WorkflowPlanCheckpoint) -> WorkflowPlanCheckpoint:
            reserved = {
                prepared.step.id: prepared.reservation for prepared in batch if prepared.reservation is not None
            }
            updated = msgspec.structs.replace(head, reservations={**head.reservations, **reserved})
            for prepared in batch:
                if prepared.failure is not None:
                    updated = self.finalize(updated, prepared.step.id, outcome="failed", error=prepared.failure)
            return self.settle(updated)

        with _ACTIVE_DISPATCH_LOCK:
            _ACTIVE_DISPATCHES.update(attempt_ids)
        try:
            if await self._commit(current.run_id, self._against(current, apply)) is None:
                self._reject_proposals(batch)
                return False
            if len(running) == 1:
                await self._run_prepared(current.run_id, running[0])
                return True
            try:
                async with anyio.create_task_group() as group:
                    for prepared in running:
                        group.start_soon(self._run_prepared, current.run_id, prepared)
            except BaseExceptionGroup as failures:
                raise _first_failure(failures) from None
            return True
        finally:
            with _ACTIVE_DISPATCH_LOCK:
                _ACTIVE_DISPATCHES.difference_update(attempt_ids)

    async def _run_prepared(self, run_id: str, prepared: _PreparedStep) -> None:
        """Consume the step's approval when it has one, then dispatch it and commit its outcome."""
        reservation = prepared.reservation
        assert reservation is not None
        step = prepared.step
        try:
            if prepared.confirmation_token is not None:
                assert self.gate is not None
                if not self.gate.consume_call_approval(
                    prepared.confirmation_token,
                    tool_name=step.action,
                    arguments=prepared.arguments,
                    owner_id=self.owner_id,
                    scope=("workflow", run_id, prepared.key),
                ):
                    with anyio.CancelScope(shield=True):
                        await self._commit_outcome(run_id, step.id, reservation, "not_applied")
                    return
            await self._dispatch(
                run_id,
                step,
                prepared.tool,
                prepared.arguments,
                prepared.context,
                reservation,
                prepared.ambiguous_on_failure,
                prepared.timeout,
            )
        finally:
            with _ACTIVE_DISPATCH_LOCK:
                _ACTIVE_DISPATCHES.discard(reservation.attempt_id)

    def _reject_proposals(self, batch: Sequence[_PreparedStep]) -> None:
        """Reject the approval tickets requested for a round whose reservations were not written."""
        if self.gate is None:
            return
        for prepared in batch:
            if prepared.proposed_token is not None:
                self.gate.reject(prepared.proposed_token, owner_id=self.owner_id)

    async def _dispatch(
        self,
        run_id: str,
        step: WorkflowPlanStep,
        tool: Tool,
        arguments: dict[str, Any],
        context: AgentContext,
        reservation: WorkflowReservation,
        ambiguous_on_failure: bool,
        timeout: float,
    ) -> None:
        output: Any = None
        error = None
        outcome: Literal["completed", "failed", "uncertain"] = "completed"
        try:
            context.cancellation_token.raise_if_cancelled()
            telemetry = self.engine.telemetry
            span = telemetry.span_plan_node(run_id, step.id, step.action) if telemetry is not None else nullcontext()
            with span, anyio.fail_after(timeout):
                output = await self._invoke_tool(tool, arguments, context)
                output = to_json_builtins(output)
        except anyio.get_cancelled_exc_class():
            with anyio.CancelScope(shield=True):
                await self._commit_outcome(
                    run_id,
                    step.id,
                    reservation,
                    "uncertain" if ambiguous_on_failure else "not_applied",
                )
            raise
        except Exception as exc:
            _LOGGER.debug("Workflow step execution failed", exc_info=True)
            outcome = "uncertain" if ambiguous_on_failure else "failed"
            error = type(exc).__name__
        with anyio.CancelScope(shield=True):
            await self._commit_outcome(run_id, step.id, reservation, outcome, output, error)

    @staticmethod
    async def _invoke_tool(tool: Tool, arguments: dict[str, Any], context: AgentContext) -> Any:
        output = None
        failure = None
        token = context.cancellation_token
        async with anyio.create_task_group() as group:

            async def cancel_dispatch() -> None:
                await token.wait_cancelled()
                group.cancel_scope.cancel()

            group.start_soon(cancel_dispatch)
            try:
                output = await tool.call(arguments, context=context)
            except Exception as exc:
                _LOGGER.debug("Workflow tool invocation raised exception", exc_info=True)
                failure = exc
            finally:
                group.cancel_scope.cancel()
        token.raise_if_cancelled()
        if failure is not None:
            raise failure
        return output

    async def _commit_outcome(
        self,
        run_id: str,
        step_id: str,
        reservation: WorkflowReservation,
        outcome: Literal["completed", "not_applied", "failed", "uncertain"],
        output: Any = None,
        error: str | None = None,
    ) -> None:
        def settle_outcome(current: WorkflowPlanCheckpoint) -> WorkflowPlanCheckpoint | None:
            if current.reservations.get(step_id) != reservation:
                return None
            return self.finalize(current, step_id, outcome=outcome, output=output, error=error)

        await self._commit(run_id, settle_outcome, (step_id,) if outcome == "completed" else ())

    async def _notify(self, checkpoint: WorkflowPlanCheckpoint) -> None:
        """Publish a committed checkpoint to its live room under the running loop's lock."""
        resolver = self.engine.plan_live_room
        if resolver is None:
            return
        run_id = checkpoint.run_id
        try:
            with anyio.move_on_after(_LIVE_NOTIFICATION_TIMEOUT, shield=True) as scope:
                async with self.engine._plan_notification_locks.get():
                    room = resolver(self.owner_id, run_id)
                    if room is None:
                        return
                    if not isinstance(room.state, WorkflowLiveState) or room.state.run_id != run_id:
                        room.state = WorkflowLiveState(run_id=run_id, workflow_name=checkpoint.workflow_name)
                    room.state.status = checkpoint.status
                    room.state.revision = checkpoint.revision
                    room.state.active_nodes = sorted(
                        step_id for step_id, record in checkpoint.reservations.items() if record.status == "running"
                    )
                    room.state.completed_nodes = list(checkpoint.completed_nodes)
                    room.state.node_outputs = dict(checkpoint.node_outputs)
                    await room.broadcast_pending()
            if scope.cancelled_caught:
                _LOGGER.warning("Workflow progress notification exceeded its timeout")
        except Exception as exc:
            _LOGGER.warning("Workflow progress notification failed (%s)", type(exc).__name__, exc_info=True)


def _ordered(value: Any) -> Any:
    """Normalize object key ordering for stable action ids across workers."""
    if isinstance(value, dict):
        return {key: _ordered(value[key]) for key in sorted(value)}
    if isinstance(value, (list, tuple)):
        return [_ordered(item) for item in value]
    return value


def _dispatch_lease_expired(reservation: WorkflowReservation) -> bool:
    return reservation.lease_expires_at is None or reservation.lease_expires_at <= time.time()


def _first_failure(failures: BaseExceptionGroup) -> BaseException:
    """Return the cancellation inside a dispatch task group failure, or its first exception."""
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
