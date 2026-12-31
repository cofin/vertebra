"""Workflow DAG execution engine with LiveState delta broadcasting.

Provides declarative DAG workflow specification and execution with Kahn's
topological wave parallelism, conditional edge branching, timeout enforcement,
resumable checkpoints, OpenTelemetry span instrumentation, and real-time
Hybrid Logical Clock (HLC) StateDeltaFrame broadcasting over vertebra.framework.realtime.live.
"""

import asyncio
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

import msgspec

from vertebra.agent.confirmation import AsyncConfirmationGate, SyncConfirmationGate
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.agent.workflow._schema import compile_response_schema, validate_json_schema
from vertebra.agent.workflow.graph import (
    WorkflowCheckpoint,
    WorkflowLiveState,
)
from vertebra.framework.realtime.live import LiveStateRoom
from vertebra.utils.concurrency import (
    SyncLoopShardedResource,
    TaskGroup,
    fail_after,
    shield_cleanup,
)
from vertebra.utils.serializers import decode_json, encode_json_bytes, to_json_builtins

if TYPE_CHECKING:
    from vertebra.agent.workflow_store import StoredCheckpoint, WorkflowCheckpointStore

__all__ = (
    "WorkflowAction",
    "WorkflowEngine",
    "WorkflowOutputBinding",
    "WorkflowPlan",
    "WorkflowPlanCheckpoint",
    "WorkflowPlanStep",
    "WorkflowReservation",
)

_DEFAULT_ACTION_TIMEOUT = 60.0
_RECONCILIATION_GRACE_SECONDS = 30.0
_LIVE_NOTIFICATION_TIMEOUT = 2.0
_ACTIVE_DISPATCHES: set[str] = set()
_ACTIVE_DISPATCH_LOCK = threading.Lock()
_LOGGER = logging.getLogger(__name__)
_PLAN_DOCUMENT_FIELDS = ("plan", "action_versions")
_TERMINAL_WORKFLOW_STATUSES = frozenset({"completed", "failed", "cancelled"})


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
    timeout_seconds: float | None = None

    def __post_init__(self) -> None:
        """Validate optional per-step timeout."""
        if self.timeout_seconds is not None:
            require_positive_finite(self.timeout_seconds, "WorkflowPlanStep.timeout_seconds")


def _compile_step_schema(step_id: str, raw_schema: Mapping[str, Any]) -> dict[str, Any]:
    try:
        compiled = compile_response_schema(dict(raw_schema))
    except ValueError as exc:
        raise ValueError(f"Workflow step '{step_id}' has an unsupported action schema") from exc
    if compiled is None:
        return {}
    return compiled


def _validate_literal_step_arguments(
    step_id: str,
    arguments: Mapping[str, Any],
    compiled_schema: Mapping[str, Any],
) -> None:
    defs_carrier: dict[str, Any] = {}
    for defs_key in ("$defs", "definitions"):
        if defs_key in compiled_schema:
            defs_carrier[defs_key] = compiled_schema[defs_key]
    props = compiled_schema.get("properties")
    addl = compiled_schema.get("additionalProperties")
    for arg_name, arg_value in arguments.items():
        prop_schema: Mapping[str, Any] | None = None
        if isinstance(props, Mapping) and arg_name in props and isinstance(props[arg_name], Mapping):
            prop_schema = props[arg_name]
        elif isinstance(addl, Mapping):
            prop_schema = addl
        if prop_schema is None:
            continue
        sub_schema = {**defs_carrier, **prop_schema} if defs_carrier else prop_schema
        try:
            validate_json_schema(arg_value, sub_schema)
        except ValueError as exc:
            raise ValueError(f"Workflow step '{step_id}' has invalid action arguments") from exc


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
            schema = _compile_step_schema(step.id, action.tool.input_schema)
            provided = step.arguments.keys() | step.bindings.keys()
            if set(schema.get("required", ())) - provided:
                raise ValueError(f"Workflow step '{step.id}' is missing a required action argument")
            if schema.get("additionalProperties") is False and provided - schema.get("properties", {}).keys():
                raise ValueError(f"Workflow step '{step.id}' contains an unknown action argument")
            if not step.bindings:
                try:
                    validate_json_schema(step.arguments, schema)
                except ValueError as exc:
                    raise ValueError(f"Workflow step '{step.id}' has invalid action arguments") from exc
            elif step.arguments:
                _validate_literal_step_arguments(step.id, step.arguments, schema)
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

        The three values are the ``state``, ``outputs``, and ``plan`` arguments of
        ``WorkflowCheckpointStore.compare_and_swap``, in that order.

        Args:
            step_ids: Steps whose outputs are encoded; ``None`` encodes every output.
            include_plan: Whether to encode the plan document; ``False`` leaves ``None`` in its place.
        """
        outputs = self.node_outputs
        return (
            self._state_document(),
            {step_id: encode_json_bytes(outputs[step_id]) for step_id in (outputs if step_ids is None else step_ids)},
            self._plan_document() if include_plan else None,
        )

    @classmethod
    def from_stored(cls, stored: "StoredCheckpoint") -> Self:
        """Decode a stored state document with its optional plan document and per-step outputs."""
        state_fields = decode_json(stored.state, type=dict[str, Any])
        if stored.plan:
            plan_fields = decode_json(stored.plan, type=dict[str, Any])
            duplicate_fields = state_fields.keys() & plan_fields.keys()
            if duplicate_fields:
                joined = ", ".join(sorted(duplicate_fields))
                msg = f"Stored workflow checkpoint state and plan share duplicate fields: {joined}"
                raise msgspec.ValidationError(msg)
            merged = {**state_fields, **plan_fields}
        else:
            merged = state_fields
        checkpoint: Self = msgspec.convert(merged, type=cls, strict=True)
        return msgspec.structs.replace(
            checkpoint,
            node_outputs={step_id: decode_json(output) for step_id, output in stored.outputs.items()},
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


class WorkflowEngine:
    """Executes durable workflow plans with bounded concurrency, telemetry, and live HLC broadcasting."""

    def __init__(
        self,
        *,
        telemetry: AgentTelemetryRecorder | None = None,
        live_room: LiveStateRoom | None = None,
        plan_live_room: Callable[[str, str], LiveStateRoom | None] | None = None,
        max_concurrent_steps: int = 16,
        run_timeout_seconds: float | None = None,
        store_ttl_seconds: int | None = None,
    ) -> None:
        """Configure telemetry, live publication, timeouts, retention, and plan step concurrency.

        Args:
            telemetry: Recorder for workflow and plan step spans.
            live_room: Room that receives graph run progress.
            plan_live_room: Resolver from ``(owner_id, run_id)`` to the room for a plan run.
            max_concurrent_steps: Most plan steps one round reserves and dispatches together.
            run_timeout_seconds: Optional overall workflow run timeout used to compute default store TTL.
            store_ttl_seconds: Explicit checkpoint store retention in seconds, or ``None`` to derive from
                ``run_timeout_seconds`` with a 24-hour minimum.

        Raises:
            ValueError: If any numeric limit or timing option is a ``bool``, non-finite, or not positive.
        """
        validated_concurrency = require_positive_int(max_concurrent_steps, "max_concurrent_steps")
        validated_run_timeout = (
            require_positive_finite(run_timeout_seconds, "run_timeout_seconds")
            if run_timeout_seconds is not None
            else None
        )
        resolved_store_ttl = (
            require_positive_int(store_ttl_seconds, "store_ttl_seconds")
            if store_ttl_seconds is not None
            else max(86_400, math.ceil(validated_run_timeout or 0) + 3600)
        )
        self.telemetry = telemetry
        self.live_room = live_room
        self.plan_live_room = plan_live_room
        self.max_concurrent_steps = validated_concurrency
        self.run_timeout_seconds = validated_run_timeout
        self.store_ttl_seconds = resolved_store_ttl
        self._plan_notification_locks = SyncLoopShardedResource(asyncio.Lock)

    async def run_plan(
        self,
        plan: WorkflowPlan,
        *,
        actions: Mapping[str, WorkflowAction],
        store: "WorkflowCheckpointStore",
        context: AgentContext,
        confirmation_gate: AsyncConfirmationGate | None = None,
        run_id: str | None = None,
    ) -> WorkflowPlanCheckpoint:
        """Start or continue an owner-scoped executable plan using durable dispatch reservations."""
        async with fail_after(self.run_timeout_seconds):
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
                if not SyncConfirmationGate.arguments_equal(existing.plan, plan):
                    raise ValueError("Workflow run ID already belongs to a different plan")
            return await run.advance(checkpoint.run_id)

    async def resume_plan(
        self,
        run_id: str,
        *,
        actions: Mapping[str, WorkflowAction],
        store: "WorkflowCheckpointStore",
        context: AgentContext,
        confirmation_gate: AsyncConfirmationGate | None = None,
    ) -> WorkflowPlanCheckpoint:
        """Continue ready nodes and return unresolved reservations for reconciliation."""
        async with fail_after(self.run_timeout_seconds):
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
        if cancelled is None:
            msg = f"Workflow plan '{run_id}' did not return a checkpoint after cancellation"
            raise RuntimeError(msg)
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
                    not SyncConfirmationGate.arguments_equal(step, proposed.get(step.id))
                    or current.action_versions[step.id] != versions.get(step.id)
                ):
                    raise ValueError(f"A workflow revision cannot change started step '{step.id}'")
            return run.settle(
                msgspec.structs.replace(
                    current, plan=plan, revision=current.revision + 1, action_versions=versions, skipped_nodes=()
                )
            )

        revised = await run._commit(run_id, revise)
        if revised is None:
            msg = f"Workflow plan '{run_id}' did not return a checkpoint after revision"
            raise RuntimeError(msg)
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
        if revised is None:
            msg = f"Workflow plan '{run_id}' did not return a checkpoint after reconciliation"
            raise RuntimeError(msg)
        return revised

    async def _prune_expired_checkpoints(self, store: "WorkflowCheckpointStore") -> None:
        """Perform best-effort retention cleanup when the store supports ``prune_expired``."""
        prune = getattr(store, "prune_expired", None)
        if not callable(prune):
            return
        try:
            await maybe_await(prune(max_age_seconds=self.store_ttl_seconds))
        except Exception:
            _LOGGER.debug("Best-effort workflow checkpoint pruning failed", exc_info=True)


class _PreparedStep(msgspec.Struct, frozen=True, kw_only=True):
    """One ready plan step after checks, binding, authorization, and approval resolution.

    ``reservation`` is None only when ``failure`` is set. Garbage-collector
    tracking stays on because the struct references a ``Tool`` and an ``AgentContext``.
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
        confirmation_gate: AsyncConfirmationGate | None = None,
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
        self._commit_lock = asyncio.Lock()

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

    async def advance(self, run_id: str) -> WorkflowPlanCheckpoint:
        """Run rounds of ready steps from the head until none is ready, then settle the run.

        A round prepares up to ``max_concurrent_steps`` ready steps in plan order,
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
            ready: list[WorkflowPlanStep] = []
            for step in current.plan.steps:
                if (
                    step.id not in finished
                    and set(step.depends_on) <= completed
                    and await self._can_advance(current.reservations.get(step.id))
                ):
                    ready.append(step)
                    if len(ready) >= limit:
                        break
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
            except Exception as exc:  # noqa: BLE001
                _LOGGER.debug("Workflow step preparation raised %s", type(exc).__name__)
                error = exc
            except BaseException:
                await shield_cleanup(self._reject_proposals(batch))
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

    async def _commit(
        self,
        run_id: str,
        build: Callable[[WorkflowPlanCheckpoint], WorkflowPlanCheckpoint | None],
        changed_outputs: Sequence[str] = (),
        *,
        max_cas_retries: int = 16,
    ) -> WorkflowPlanCheckpoint | None:
        """Apply ``build`` to the head and swap the result in, reloading after each lost swap.

        ``build`` returns None to abandon the commit. A result equal to the head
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
                await asyncio.sleep(random.uniform(0.001, 0.005))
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
                self.owner_id,
                checkpoint.run_id,
                store_revision,
                state,
                outputs,
                plan,
                ttl_seconds=self.engine.store_ttl_seconds,
            )
        except BaseException:
            self._head = None
            raise

    @staticmethod
    def _against(
        expected: WorkflowPlanCheckpoint, build: Callable[[WorkflowPlanCheckpoint], WorkflowPlanCheckpoint]
    ) -> Callable[[WorkflowPlanCheckpoint], WorkflowPlanCheckpoint | None]:
        """Build only while the head is still the checkpoint a decision was made from.

        After a lost swap the head is a reloaded checkpoint, so the commit is
        abandoned and the caller decides again from the new head.
        """
        return lambda head: build(head) if head is expected else None

    async def _can_advance(self, reservation: WorkflowReservation | None) -> bool:
        if reservation is None:
            return True
        if reservation.status != "approval_required" or self.gate is None:
            return False
        ticket = await self.gate.get_ticket(reservation.confirmation_token or "")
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
        compiled_schema = _compile_step_schema(step.id, action.tool.input_schema)
        try:
            validate_json_schema(arguments, compiled_schema)
        except ValueError as exc:
            raise ValueError(f"Workflow step '{step.id}' has invalid action arguments") from exc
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
        raw_timeout = (
            step.timeout_seconds
            if step.timeout_seconds is not None
            else (action.tool.timeout_seconds if action.tool.timeout_seconds is not None else _DEFAULT_ACTION_TIMEOUT)
        )
        timeout = require_positive_finite(raw_timeout, "Workflow action timeout")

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
                raise ValueError("Workflow side effects require an AsyncConfirmationGate")
            existing = current.reservations.get(step.id)
            ticket = await gate.get_ticket(existing.confirmation_token or "") if existing is not None else None
            if ticket is not None and ticket.status == "rejected":
                reservation, failure = None, "Approval rejected"
            elif ticket is not None and await gate.can_consume_call_approval(
                ticket.token,
                tool_name=step.action,
                arguments=arguments,
                owner_id=self.owner_id,
                scope=("workflow", current.run_id, key),
            ):
                confirmation_token = ticket.token
                reservation = msgspec.structs.replace(running_reservation, confirmation_token=ticket.token)
            else:
                proposed = await gate.request_confirmation(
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

        Running attempt ids are registered before the write, so ``reconcile_plan``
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
            try:
                committed = await self._commit(current.run_id, self._against(current, apply))
            except BaseException:
                await shield_cleanup(self._reject_proposals(batch))
                raise
            if committed is None:
                await shield_cleanup(self._reject_proposals(batch))
                return False
            if len(running) == 1:
                await self._run_prepared(current.run_id, running[0])
                return True
            try:
                async with TaskGroup() as group:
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
        if reservation is None:
            msg = f"Prepared workflow step '{prepared.step.id}' has no reservation"
            raise RuntimeError(msg)
        step = prepared.step
        try:
            if prepared.confirmation_token is not None:
                if self.gate is None:
                    msg = "Confirmation gate is required to consume workflow step approval"
                    raise RuntimeError(msg)
                try:
                    consumed = await self.gate.consume_call_approval(
                        prepared.confirmation_token,
                        tool_name=step.action,
                        arguments=prepared.arguments,
                        owner_id=self.owner_id,
                        scope=("workflow", run_id, prepared.key),
                    )
                except asyncio.CancelledError:
                    await shield_cleanup(self._commit_outcome(run_id, step.id, reservation, "not_applied"))
                    raise
                if not consumed:
                    await shield_cleanup(self._commit_outcome(run_id, step.id, reservation, "not_applied"))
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

    async def _reject_proposals(self, batch: Sequence[_PreparedStep]) -> None:
        """Reject the approval tickets requested for a round whose reservations were not written."""
        gate = self.gate
        if gate is None:
            return

        async def _reject_all() -> None:
            for prepared in batch:
                if prepared.proposed_token is not None:
                    await gate.reject(prepared.proposed_token, owner_id=self.owner_id)

        await shield_cleanup(_reject_all())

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
            with span:
                async with fail_after(timeout):
                    output = await self._invoke_tool(tool, arguments, context)
                    output = to_json_builtins(output)
        except asyncio.CancelledError:
            await shield_cleanup(
                self._commit_outcome(
                    run_id,
                    step.id,
                    reservation,
                    "uncertain" if ambiguous_on_failure else "not_applied",
                )
            )
            raise
        except TimeoutError:
            outcome = "uncertain" if ambiguous_on_failure else "failed"
            error = f"dispatch:timeout:{outcome}"
            _LOGGER.debug("Workflow step %s failed with %s", step.id, error)
        except Exception:  # noqa: BLE001
            outcome = "uncertain" if ambiguous_on_failure else "failed"
            error = f"dispatch:tool_failed:{outcome}"
            _LOGGER.debug("Workflow step %s failed with %s", step.id, error)
        await shield_cleanup(self._commit_outcome(run_id, step.id, reservation, outcome, output, error))

    @staticmethod
    async def _invoke_tool(tool: Tool, arguments: dict[str, Any], context: AgentContext) -> Any:
        output = None
        failure = None
        token = context.cancellation_token
        async with TaskGroup() as group:

            async def cancel_dispatch() -> None:
                await token.wait_cancelled()
                group.cancel()

            group.start_soon(cancel_dispatch)
            try:
                output = await tool.call(arguments, context=context)
            except Exception as exc:  # noqa: BLE001
                _LOGGER.debug("Workflow tool invocation failed with %s", type(exc).__name__)
                failure = exc
            finally:
                group.cancel()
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

        async def _broadcast() -> None:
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
                room.state.failed_nodes = list(checkpoint.failed_nodes)
                room.state.skipped_nodes = list(checkpoint.skipped_nodes)
                room.state.node_outputs = dict(checkpoint.node_outputs)
                room.state.node_errors = dict(checkpoint.errors)
                await room.broadcast_pending()

        try:
            await shield_cleanup(_broadcast(), timeout=_LIVE_NOTIFICATION_TIMEOUT)
        except TimeoutError:
            _LOGGER.warning("Workflow progress notification exceeded its timeout")
        except Exception as exc:  # noqa: BLE001
            _LOGGER.warning("Workflow progress notification failed (%s)", type(exc).__name__)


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
    return next((leaf for leaf in leaves if isinstance(leaf, asyncio.CancelledError)), leaves[0])
