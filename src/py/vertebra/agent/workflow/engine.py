"""Event-driven graph WorkflowEngine with owner-scoped durable persistence and HITL resume."""

import asyncio
import logging
import math
import threading
import uuid
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, cast

import msgspec

from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    CancellationToken,
    LoweredHeaders,
    ProgressReporter,
)
from vertebra.agent.core.schema import Tool
from vertebra.agent.core.validation import require_positive_int
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.agent.workflow import plan as plan_module
from vertebra.agent.workflow._schema import compile_response_schema, validate_json_schema
from vertebra.agent.workflow.graph import (
    Node,
    PendingInterrupt,
    RunStatus,
    WorkflowCheckpoint,
    WorkflowContext,
    WorkflowLiveState,
)
from vertebra.agent.workflow.graph import Workflow as GraphWorkflow
from vertebra.agent.workflow.nodes import ClassifierNode, FunctionNode, JoinNode, ToolNode
from vertebra.agent.workflow.scheduler import drive
from vertebra.agent.workflow_store import MemoryWorkflowCheckpointStore, StoredCheckpoint, WorkflowCheckpointStore
from vertebra.framework.realtime.live import LiveStateRoom
from vertebra.utils.concurrency import SyncLoopShardedResource, TaskGroup, fail_after, shield_cleanup
from vertebra.utils.serializers import decode_json, encode_json_bytes, to_json_builtins

__all__ = ("WorkflowEngine",)

_LOGGER = logging.getLogger(__name__)
_TERMINAL_WORKFLOW_STATUSES = frozenset({"completed", "failed", "cancelled"})
_FORBIDDEN_DURABLE_TYPES = (
    AgentContext,
    CallerIdentity,
    CancellationToken,
    LoweredHeaders,
    ProgressReporter,
    GraphWorkflow,
    FunctionNode,
    ClassifierNode,
    JoinNode,
    ToolNode,
    Tool,
)


class WorkflowEngine(plan_module.WorkflowEngine):
    """Event-driven graph workflow engine with owner-scoped durable checkpoints and HITL resume."""

    def __init__(
        self,
        *,
        telemetry: AgentTelemetryRecorder | None = None,
        live_room: LiveStateRoom | None = None,
        plan_live_room: Callable[[str, str], LiveStateRoom | None] | None = None,
        max_concurrent_steps: int = 16,
        run_timeout_seconds: float | None = None,
        store_ttl_seconds: int | None = None,
        store: WorkflowCheckpointStore | None = None,
        workflows: Sequence[GraphWorkflow] = (),
        max_live_states: int = 1024,
    ) -> None:
        """Configure telemetry, live publication, deadlines, checkpoint storage, and workflow registry.

        When ``live_room`` is provided, ``room.state`` updates and ``broadcast_pending()``
        are serialized per event loop. Sequential event loops may reuse the same engine,
        but a shared ``live_room`` must be driven by only one active event loop at a time.
        """
        super().__init__(
            telemetry=telemetry,
            live_room=live_room,
            plan_live_room=plan_live_room,
            max_concurrent_steps=max_concurrent_steps,
            run_timeout_seconds=run_timeout_seconds,
            store_ttl_seconds=store_ttl_seconds,
        )
        self._injected_store: WorkflowCheckpointStore | None = store
        self.store: WorkflowCheckpointStore = store if store is not None else MemoryWorkflowCheckpointStore()
        self._private_owner_id: str = f"__private__:{uuid.uuid4().hex}"
        self._workflows: dict[str, GraphWorkflow] = {}
        self._workflow_lock = threading.Lock()
        self._max_live_states = require_positive_int(max_live_states, "max_live_states")
        self._live_room_locks: SyncLoopShardedResource[asyncio.Lock] = SyncLoopShardedResource(asyncio.Lock)
        self._live_states: OrderedDict[str, WorkflowLiveState] = OrderedDict()
        self._live_state_ids: set[int] = set()
        for wf in workflows:
            self.register_workflow(wf)

    def live_state_for(self, run_id: str) -> WorkflowLiveState | None:
        """Return the isolated ``WorkflowLiveState`` tracked for ``run_id``, if any."""
        with self._workflow_lock:
            return self._live_states.get(run_id)

    def register_workflow(self, workflow: GraphWorkflow) -> None:
        """Register a graph ``Workflow`` by name for cross-instance ``resume`` resolution."""
        if not isinstance(cast("object", workflow), GraphWorkflow):
            msg = f"Expected graph Workflow instance, got {type(workflow).__name__}"
            raise TypeError(msg)
        with self._workflow_lock:
            existing = self._workflows.get(workflow.name)
            if existing is not None and existing is not workflow:
                msg = f"Workflow '{workflow.name}' is already registered with a distinct definition"
                raise ValueError(msg)
            self._workflows[workflow.name] = workflow

    def to_checkpoint(self, ctx: WorkflowContext, status: str | None = None) -> WorkflowCheckpoint:
        """Create a resumable graph checkpoint snapshot from ``ctx``."""
        resolved_status = ctx.status if status is None else status
        return WorkflowCheckpoint(
            run_id=ctx.run_id,
            workflow_name=ctx.workflow_name,
            status=resolved_status,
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
            ready=tuple(ctx.ready),
            frames={k: dict(v) for k, v in ctx.frames.items()},
        )

    async def run(
        self,
        workflow: GraphWorkflow,
        initial_state: Mapping[str, Any] | None = None,
        *,
        input: Any = None,
        run_id: str | None = None,
        store: WorkflowCheckpointStore | None = None,
        context: AgentContext | None = None,
        raise_on_error: bool = False,
        on_progress: Callable[[str, WorkflowContext], Awaitable[None] | None] | None = None,
    ) -> WorkflowContext:
        """Register ``workflow``, persist an initial checkpoint, and drive graph execution."""
        if not isinstance(cast("object", workflow), GraphWorkflow):
            msg = f"Expected Workflow instance, got {type(workflow).__name__}"
            raise TypeError(msg)

        self.register_workflow(workflow)
        validated_input = self._validate_workflow_input(workflow, input)
        state_copy = dict(initial_state or {})
        _validate_durable_value(state_copy, path="$.context_state")

        resolved_run_id = (
            _validate_non_empty_str(run_id, "run_id") if run_id is not None else f"run_{uuid.uuid4().hex[:12]}"
        )
        active_store, owner_id, _ = self._resolve_store_and_owner(store, context)
        await self._prune_expired_checkpoints(active_store)

        ctx = WorkflowContext(
            run_id=resolved_run_id,
            workflow_name=workflow.name,
            status="running",
            state=state_copy,
            agent_context=context,
            input=validated_input,
            ready=workflow.start_nodes,
        )
        initial_checkpoint = self.to_checkpoint(ctx, status="running")
        state_bytes = _validate_checkpoint_durability(initial_checkpoint)
        inserted = await active_store.compare_and_swap(
            owner_id,
            resolved_run_id,
            None,
            state_bytes,
            {},
            b"",
            ttl_seconds=self.store_ttl_seconds,
        )
        if not inserted:
            msg = f"Workflow run '{resolved_run_id}' already exists"
            raise ValueError(msg)

        await self._publish_live_state(ctx, revision=1)
        return await self._execute_driven_run(
            workflow,
            ctx,
            active_store=active_store,
            owner_id=owner_id,
            initial_revision=1,
            raise_on_error=raise_on_error,
            on_progress=on_progress,
            initial_checkpoint=initial_checkpoint,
        )

    async def resume(
        self,
        run_id: str,
        interrupt_id: str,
        response: Any,
        *,
        workflow: GraphWorkflow | None = None,
        store: WorkflowCheckpointStore | None = None,
        context: AgentContext | None = None,
        raise_on_error: bool = False,
        on_progress: Callable[[str, WorkflowContext], Awaitable[None] | None] | None = None,
    ) -> WorkflowContext:
        """Validate an interrupt reply, persist it with CAS, and resume graph scheduling once unblocked."""
        validated_run_id = _validate_non_empty_str(run_id, "run_id")
        validated_interrupt_id = _validate_non_empty_str(interrupt_id, "interrupt_id")
        active_store, owner_id, _ = self._resolve_store_and_owner(store, context)
        await self._prune_expired_checkpoints(active_store)

        stored = await active_store.load(owner_id, validated_run_id)
        if stored is None:
            msg = f"Unknown workflow run: {validated_run_id}"
            raise KeyError(msg)

        checkpoint = self._decode_graph_checkpoint(stored, run_id=validated_run_id)
        resolved_workflow = workflow if workflow is not None else self._lookup_workflow(checkpoint.workflow_name)
        if resolved_workflow is None:
            msg = f"Unregistered workflow: {checkpoint.workflow_name}"
            raise KeyError(msg)
        if not isinstance(cast("object", resolved_workflow), GraphWorkflow):
            msg = f"Expected graph Workflow instance, got {type(resolved_workflow).__name__}"
            raise TypeError(msg)
        if checkpoint.workflow_name != resolved_workflow.name:
            msg = f"Checkpoint workflow '{checkpoint.workflow_name}' does not match workflow '{resolved_workflow.name}'"
            raise ValueError(msg)

        if checkpoint.status in _TERMINAL_WORKFLOW_STATUSES:
            return self._context_from_checkpoint(checkpoint, agent_context=context)

        pending = next(
            (intr for intr in checkpoint.pending_interrupts if intr.interrupt_id == validated_interrupt_id),
            None,
        )
        if pending is None:
            msg = f"Interrupt '{validated_interrupt_id}' is not pending for workflow run '{validated_run_id}'"
            raise ValueError(msg)

        validated_response = self._validate_resume_response(pending, response)
        ctx = self._context_from_checkpoint(checkpoint, agent_context=context)
        ctx.pending_interrupts.pop(validated_interrupt_id, None)
        ctx.resume_inputs[validated_interrupt_id] = validated_response
        ctx.status = "paused" if ctx.pending_interrupts else "running"

        updated_checkpoint = self.to_checkpoint(ctx)
        state_bytes = _validate_checkpoint_durability(updated_checkpoint)
        swapped = await active_store.compare_and_swap(
            owner_id,
            validated_run_id,
            stored.revision,
            state_bytes,
            None,
            None,
            ttl_seconds=self.store_ttl_seconds,
        )
        if not swapped:
            await active_store.load(owner_id, validated_run_id)
            msg = f"Workflow run '{validated_run_id}' checkpoint changed concurrently; resume rejected"
            raise ValueError(msg)

        next_revision = stored.revision + 1
        await self._publish_live_state(ctx, revision=next_revision)
        if ctx.pending_interrupts:
            return ctx

        return await self._execute_driven_run(
            resolved_workflow,
            ctx,
            active_store=active_store,
            owner_id=owner_id,
            initial_revision=next_revision,
            raise_on_error=raise_on_error,
            on_progress=on_progress,
            initial_checkpoint=updated_checkpoint,
        )

    async def resume_run(
        self,
        workflow: GraphWorkflow,
        checkpoint: WorkflowCheckpoint,
        *,
        store: WorkflowCheckpointStore | None = None,
        context: AgentContext | None = None,
        raise_on_error: bool = False,
        on_progress: Callable[[str, WorkflowContext], Awaitable[None] | None] | None = None,
    ) -> WorkflowContext:
        """Resume a graph checkpoint from durable storage or an offline private-memory snapshot."""
        if not isinstance(cast("object", workflow), GraphWorkflow):
            msg = f"Expected Workflow instance, got {type(workflow).__name__}"
            raise TypeError(msg)
        if not isinstance(cast("object", checkpoint), WorkflowCheckpoint):
            msg = f"Expected WorkflowCheckpoint instance, got {type(checkpoint).__name__}"
            raise TypeError(msg)

        active_store, owner_id, is_injected = self._resolve_store_and_owner(store, context)
        await self._prune_expired_checkpoints(active_store)

        if is_injected:
            stored = await active_store.load(owner_id, checkpoint.run_id)
            if stored is None:
                msg = f"Unknown workflow run: {checkpoint.run_id}"
                raise KeyError(msg)
            active_cp = self._decode_graph_checkpoint(
                stored,
                run_id=checkpoint.run_id,
                expected_workflow=workflow.name,
            )
            if active_cp.status in _TERMINAL_WORKFLOW_STATUSES or active_cp.pending_interrupts:
                return self._context_from_checkpoint(active_cp, agent_context=context)
            ctx = self._context_from_checkpoint(active_cp, agent_context=context)
            ctx.status = "running"
            resumed_checkpoint = self.to_checkpoint(ctx, status="running")
            state_bytes = _validate_checkpoint_durability(resumed_checkpoint)
            swapped = await active_store.compare_and_swap(
                owner_id,
                checkpoint.run_id,
                stored.revision,
                state_bytes,
                None,
                None,
                ttl_seconds=self.store_ttl_seconds,
            )
            if not swapped:
                msg = f"Workflow run '{checkpoint.run_id}' checkpoint changed concurrently"
                raise ValueError(msg)
            next_revision = stored.revision + 1
            await self._publish_live_state(ctx, revision=next_revision)
            return await self._execute_driven_run(
                workflow,
                ctx,
                active_store=active_store,
                owner_id=owner_id,
                initial_revision=next_revision,
                raise_on_error=raise_on_error,
                on_progress=on_progress,
                initial_checkpoint=resumed_checkpoint,
            )

        if checkpoint.workflow_name != workflow.name:
            msg = f"Checkpoint workflow '{checkpoint.workflow_name}' does not match workflow '{workflow.name}'"
            raise ValueError(msg)
        if checkpoint.status in _TERMINAL_WORKFLOW_STATUSES or checkpoint.pending_interrupts:
            return self._context_from_checkpoint(checkpoint, agent_context=context)

        ctx = self._context_from_checkpoint(checkpoint, agent_context=context)
        ctx.status = "running"
        resumed_checkpoint = self.to_checkpoint(ctx, status="running")
        state_bytes = _validate_checkpoint_durability(resumed_checkpoint)
        existing = await active_store.load(owner_id, checkpoint.run_id)
        expected_rev = existing.revision if existing is not None else None
        swapped = await active_store.compare_and_swap(
            owner_id,
            checkpoint.run_id,
            expected_rev,
            state_bytes,
            {},
            b"",
            ttl_seconds=self.store_ttl_seconds,
        )
        if not swapped:
            msg = f"Workflow run '{checkpoint.run_id}' checkpoint changed concurrently"
            raise ValueError(msg)
        next_revision = (expected_rev or 0) + 1
        await self._publish_live_state(ctx, revision=next_revision)
        return await self._execute_driven_run(
            workflow,
            ctx,
            active_store=active_store,
            owner_id=owner_id,
            initial_revision=next_revision,
            raise_on_error=raise_on_error,
            on_progress=on_progress,
            initial_checkpoint=resumed_checkpoint,
        )

    def _lookup_workflow(self, name: str) -> GraphWorkflow | None:
        with self._workflow_lock:
            return self._workflows.get(name)

    def _resolve_store_and_owner(
        self,
        store: WorkflowCheckpointStore | None,
        context: AgentContext | None,
    ) -> tuple[WorkflowCheckpointStore, str, bool]:
        active_store = store if store is not None else self.store
        is_injected = (store is not None) or (self._injected_store is not None)
        owner_key = context.identity.owner_key() if context is not None else None
        if is_injected:
            if owner_key is None:
                msg = "An authenticated owner identity is required when using a durable checkpoint store"
                raise ValueError(msg)
            return (active_store, owner_key, True)
        return (active_store, owner_key if owner_key is not None else self._private_owner_id, False)

    @staticmethod
    def _context_from_checkpoint(
        checkpoint: WorkflowCheckpoint,
        *,
        agent_context: AgentContext | None = None,
    ) -> WorkflowContext:
        raw_status = checkpoint.status
        resolved_status: RunStatus
        if raw_status == "paused":
            resolved_status = "paused"
        elif raw_status == "completed":
            resolved_status = "completed"
        elif raw_status == "failed":
            resolved_status = "failed"
        elif raw_status == "cancelled":
            resolved_status = "cancelled"
        else:
            resolved_status = "running"
        return WorkflowContext(
            run_id=checkpoint.run_id,
            workflow_name=checkpoint.workflow_name,
            status=resolved_status,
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
            agent_context=agent_context,
            input=checkpoint.input,
            last_output=checkpoint.last_output,
            ready=checkpoint.ready,
            frames=checkpoint.frames,
        )

    @staticmethod
    def _validate_workflow_input(workflow: GraphWorkflow, raw_input: Any) -> Any:
        schema = workflow.input_schema
        if schema is None:
            _validate_durable_value(raw_input, path="$.input")
            return raw_input
        if isinstance(schema, Mapping):
            compiled = compile_response_schema(dict(schema))
            _validate_durable_value(raw_input, path="$.input")
            normalized = to_json_builtins(raw_input)
            if compiled is not None:
                validate_json_schema(normalized, compiled)
            return raw_input
        try:
            converted = msgspec.convert(raw_input, type=schema, strict=True)
        except (msgspec.ValidationError, TypeError) as exc:
            msg = f"Workflow '{workflow.name}' input validation failed: {exc}"
            raise ValueError(msg) from exc
        _validate_durable_value(converted, path="$.input")
        return converted

    @staticmethod
    def _validate_resume_response(pending: PendingInterrupt, response: Any) -> Any:
        try:
            _validate_durable_value(response, path="$.response")
            normalized = to_json_builtins(response)
        except (TypeError, ValueError) as exc:
            msg = f"Interrupt '{pending.interrupt_id}' response is not durable JSON: {exc}"
            raise ValueError(msg) from exc
        if pending.response_schema is not None:
            validate_json_schema(normalized, pending.response_schema)
        return normalized

    @staticmethod
    def _decode_graph_checkpoint(
        stored: StoredCheckpoint,
        *,
        run_id: str,
        expected_workflow: str | None = None,
    ) -> WorkflowCheckpoint:
        if stored.plan.strip():
            msg = f"Workflow run '{run_id}' is a workflow plan checkpoint, not a graph workflow"
            raise ValueError(msg)
        try:
            raw_fields = decode_json(stored.state, type=dict[str, Any])
        except (msgspec.DecodeError, msgspec.ValidationError) as exc:
            msg = f"Invalid stored workflow checkpoint state for run '{run_id}': {exc}"
            raise ValueError(msg) from exc
        if any(key in raw_fields for key in ("plan", "action_versions", "reservations")):
            msg = f"Workflow run '{run_id}' is a workflow plan checkpoint, not a graph workflow"
            raise ValueError(msg)
        try:
            checkpoint = WorkflowCheckpoint.from_bytes(stored.state)
        except (msgspec.DecodeError, msgspec.ValidationError) as exc:
            msg = f"Failed to decode workflow checkpoint for run '{run_id}': {exc}"
            raise ValueError(msg) from exc
        if stored.outputs:
            merged_outputs = dict(checkpoint.node_outputs)
            for node_name, encoded in stored.outputs.items():
                merged_outputs[node_name] = decode_json(encoded)
            checkpoint = msgspec.structs.replace(checkpoint, node_outputs=merged_outputs)
        if checkpoint.run_id != run_id:
            msg = f"Stored checkpoint run_id '{checkpoint.run_id}' does not match requested '{run_id}'"
            raise ValueError(msg)
        if expected_workflow is not None and checkpoint.workflow_name != expected_workflow:
            msg = f"Checkpoint workflow '{checkpoint.workflow_name}' does not match workflow '{expected_workflow}'"
            raise ValueError(msg)
        return checkpoint

    async def _publish_live_state(self, ctx: WorkflowContext, *, revision: int) -> None:
        """Update and broadcast the per-run ``WorkflowLiveState`` on the single active event loop."""
        if self.live_room is None:
            return
        room = self.live_room
        async with self._live_room_locks.get():
            with self._workflow_lock:
                live_state = self._live_states.get(ctx.run_id)
                if live_state is None:
                    current_state = room.state
                    if (
                        isinstance(current_state, WorkflowLiveState)
                        and current_state.run_id in ("", ctx.run_id)
                        and id(current_state) not in self._live_state_ids
                    ):
                        live_state = current_state
                    else:
                        live_state = WorkflowLiveState(run_id=ctx.run_id, workflow_name=ctx.workflow_name)
                    live_state.run_id = ctx.run_id
                    self._live_states[ctx.run_id] = live_state
                    self._live_state_ids.add(id(live_state))
                    while len(self._live_states) > self._max_live_states:
                        _, evicted = self._live_states.popitem(last=False)
                        self._live_state_ids.discard(id(evicted))
                else:
                    self._live_states.move_to_end(ctx.run_id)
                    live_state.run_id = ctx.run_id
            live_state.workflow_name = ctx.workflow_name
            live_state.status = ctx.status
            live_state.revision = revision
            live_state.active_nodes = _active_root_nodes(ctx)
            live_state.completed_nodes = sorted(ctx.completed_nodes)
            live_state.failed_nodes = sorted(ctx.failed_nodes)
            live_state.skipped_nodes = sorted(ctx.skipped_nodes)
            live_state.node_outputs = to_json_builtins(ctx.node_outputs)
            live_state.active_routes = {k: list(v) for k, v in ctx.active_routes.items()}
            live_state.pending_interrupts = [to_json_builtins(intr) for intr in ctx.pending_interrupts.values()]
            live_state.node_errors = dict(ctx.node_errors)
            room.state = live_state
            await room.broadcast_pending()

    async def _execute_driven_run(
        self,
        workflow: GraphWorkflow,
        ctx: WorkflowContext,
        *,
        active_store: WorkflowCheckpointStore,
        owner_id: str,
        initial_revision: int,
        raise_on_error: bool,
        on_progress: Callable[[str, WorkflowContext], Awaitable[None] | None] | None,
        initial_checkpoint: WorkflowCheckpoint | None = None,
    ) -> WorkflowContext:
        current_revision = initial_revision
        notified_interrupts: set[str] = set(ctx.pending_interrupts)
        validator = _CheckpointValidator()
        if initial_checkpoint is not None:
            validator.seed(initial_checkpoint)

        async def _commit_tick(updated_ctx: WorkflowContext, changed_outputs: tuple[str, ...]) -> None:
            nonlocal current_revision
            checkpoint = self.to_checkpoint(updated_ctx)
            state_bytes = validator.validate_to_bytes(checkpoint, changed_outputs=changed_outputs)
            outputs_payload = {
                node_name: encode_json_bytes(updated_ctx.node_outputs[node_name])
                for node_name in changed_outputs
                if node_name in updated_ctx.node_outputs
            }
            swapped = await active_store.compare_and_swap(
                owner_id,
                updated_ctx.run_id,
                current_revision,
                state_bytes,
                outputs_payload or None,
                None,
                ttl_seconds=self.store_ttl_seconds,
            )
            if not swapped:
                await active_store.load(owner_id, updated_ctx.run_id)
                msg = f"Workflow run '{updated_ctx.run_id}' checkpoint revision conflict during execution"
                raise ValueError(msg)
            current_revision += 1
            await self._publish_live_state(updated_ctx, revision=current_revision)
            if on_progress is not None:
                for node_name in changed_outputs:
                    await maybe_await(on_progress(node_name, updated_ctx))
                for intr_id, intr in updated_ctx.pending_interrupts.items():
                    if intr_id not in notified_interrupts:
                        notified_interrupts.add(intr_id)
                        await maybe_await(on_progress(intr.node_name, updated_ctx))

        try:
            async with fail_after(self.run_timeout_seconds):
                token = ctx.agent_context.cancellation_token if ctx.agent_context is not None else None
                if token is None:
                    await drive(self, workflow, ctx, commit=_commit_tick)
                else:
                    token.raise_if_cancelled()
                    async with TaskGroup() as drive_tg:

                        async def _watch_token() -> None:
                            await token.wait_cancelled()
                            drive_tg.cancel()

                        drive_tg.start_soon(_watch_token)
                        try:
                            await drive(self, workflow, ctx, commit=_commit_tick)
                        finally:
                            drive_tg.cancel()
                    token.raise_if_cancelled()
        except TimeoutError:
            ctx.status = "failed"
            ctx.ready = ()
            ctx.node_errors["__workflow__"] = (
                f"Workflow run timed out after {self.run_timeout_seconds}s"
                if self.run_timeout_seconds is not None
                else "Workflow run timed out"
            )
            try:
                await shield_cleanup(_commit_tick(ctx, ()))
            except Exception:
                _LOGGER.warning("Failed to commit timeout checkpoint for workflow run '%s'", ctx.run_id, exc_info=True)
            raise
        except asyncio.CancelledError:
            ctx.status = "cancelled"
            ctx.pending_interrupts.clear()
            ctx.ready = ()
            try:
                await shield_cleanup(_commit_tick(ctx, ()))
            except Exception:
                _LOGGER.warning(
                    "Failed to commit cancellation checkpoint for workflow run '%s'", ctx.run_id, exc_info=True
                )
            raise

        if ctx.status == "failed" and raise_on_error:
            if ctx._last_exception is not None:
                raise ctx._last_exception
            first_err = next(iter(ctx.node_errors.values()), f"Workflow '{workflow.name}' failed")
            raise RuntimeError(first_err)
        return ctx


def _validate_non_empty_str(value: object, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        msg = f"{label} must be a non-empty string"
        raise ValueError(msg)
    return value


def _validate_durable_value(value: Any, *, path: str = "$") -> None:
    if value is None or isinstance(value, (bool, int, str)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            msg = f"Non-finite float at {path} cannot be persisted in workflow checkpoints"
            raise ValueError(msg)
        return
    if isinstance(value, (*_FORBIDDEN_DURABLE_TYPES, Node)) or callable(value):
        msg = f"Forbidden non-durable object of type {type(value).__name__} at {path}"
        raise TypeError(msg)
    if isinstance(value, Mapping):
        for key, item in value.items():
            if not isinstance(key, str):
                msg = f"Workflow durable mapping keys must be strings at {path}, got {type(key).__name__}"
                raise TypeError(msg)
            _validate_durable_value(item, path=f"{path}.{key}")
        return
    if isinstance(value, (list, tuple)):
        for idx, item in enumerate(value):
            _validate_durable_value(item, path=f"{path}[{idx}]")
        return
    if isinstance(value, msgspec.Struct):
        for field in msgspec.structs.fields(type(value)):
            _validate_durable_value(getattr(value, field.name), path=f"{path}.{field.name}")


_UNSET: object = object()


def _is_durable_immutable(value: Any) -> bool:
    """Return True when ``value`` is an exact immutable scalar safe to skip by identity."""
    return value is None or type(value) in (bool, int, float, str)


class _CheckpointValidator:
    """Incrementally validates durable workflow checkpoint entries that changed since the last tick."""

    def __init__(self) -> None:
        self._seeded = False
        self._input: Any = _UNSET
        self._last_output: Any = _UNSET
        self._context_state: dict[str, Any] = {}
        self._node_outputs: dict[str, Any] = {}
        self._replay_log: dict[str, Any] = {}
        self._pending_interrupts: dict[str, Any] = {}
        self._frames: dict[str, dict[str, Any]] = {}

    def seed(self, checkpoint: WorkflowCheckpoint) -> None:
        """Record an already-validated checkpoint snapshot as the baseline for subsequent ticks."""
        self._seeded = True
        self._input = checkpoint.input
        self._last_output = checkpoint.last_output
        self._context_state = dict(checkpoint.context_state)
        self._node_outputs = dict(checkpoint.node_outputs)
        self._replay_log = dict(checkpoint.replay_log)
        self._pending_interrupts = {intr.interrupt_id: intr for intr in checkpoint.pending_interrupts}
        self._frames = {key: dict(frame) for key, frame in checkpoint.frames.items()}

    def validate_to_bytes(
        self,
        checkpoint: WorkflowCheckpoint,
        *,
        changed_outputs: Sequence[str] = (),
    ) -> bytes:
        """Validate new, mutable, or identity-changed durable entries and serialize ``checkpoint`` to JSON bytes."""
        if not self._seeded:
            state_bytes = _validate_checkpoint_durability(checkpoint)
            self.seed(checkpoint)
            return state_bytes

        if not (_is_durable_immutable(checkpoint.input) and checkpoint.input is self._input):
            _validate_durable_value(checkpoint.input, path="$.input")
        _validate_durable_value(checkpoint.resume_inputs, path="$.resume_inputs")

        changed_set = set(changed_outputs)
        validated_output_values: list[Any] = []

        next_node_outputs: dict[str, Any] = {}
        for key, item in checkpoint.node_outputs.items():
            if not isinstance(cast("object", key), str):
                msg = f"Workflow durable mapping keys must be strings at $.node_outputs, got {type(key).__name__}"
                raise TypeError(msg)
            if (
                key in changed_set
                or key not in self._node_outputs
                or not _is_durable_immutable(item)
                or self._node_outputs[key] is not item
            ):
                _validate_durable_value(item, path=f"$.node_outputs.{key}")
                validated_output_values.append(item)
            next_node_outputs[key] = item

        next_context_state: dict[str, Any] = {}
        for key, item in checkpoint.context_state.items():
            if not isinstance(cast("object", key), str):
                msg = f"Workflow durable mapping keys must be strings at $.context_state, got {type(key).__name__}"
                raise TypeError(msg)
            if (
                key not in self._context_state
                or not _is_durable_immutable(item)
                or self._context_state[key] is not item
            ):
                _validate_durable_value(item, path=f"$.context_state.{key}")
            next_context_state[key] = item

        if not (
            (_is_durable_immutable(checkpoint.last_output) and checkpoint.last_output is self._last_output)
            or any(checkpoint.last_output is validated for validated in validated_output_values)
        ):
            _validate_durable_value(checkpoint.last_output, path="$.last_output")

        next_replay_log: dict[str, Any] = {}
        for key, item in checkpoint.replay_log.items():
            if not isinstance(cast("object", key), str):
                msg = f"Workflow durable mapping keys must be strings at $.replay_log, got {type(key).__name__}"
                raise TypeError(msg)
            if key not in self._replay_log or not _is_durable_immutable(item) or self._replay_log[key] is not item:
                _validate_durable_value(item, path=f"$.replay_log.{key}")
            next_replay_log[key] = item

        next_interrupts: dict[str, Any] = {}
        for idx, intr in enumerate(checkpoint.pending_interrupts):
            intr_id = intr.interrupt_id
            if (
                intr_id not in self._pending_interrupts
                or not _is_durable_immutable(intr)
                or self._pending_interrupts[intr_id] is not intr
            ):
                _validate_durable_value(intr, path=f"$.pending_interrupts[{idx}]")
            next_interrupts[intr_id] = intr

        next_frames: dict[str, dict[str, Any]] = {}
        for frame_key, frame in checkpoint.frames.items():
            if not isinstance(cast("object", frame_key), str):
                msg = f"Workflow durable mapping keys must be strings at $.frames, got {type(frame_key).__name__}"
                raise TypeError(msg)
            prev_frame = self._frames.get(frame_key)
            if prev_frame is None:
                _validate_durable_value(frame, path=f"$.frames.{frame_key}")
            else:
                for field_key, field_value in frame.items():
                    if not isinstance(cast("object", field_key), str):
                        msg = (
                            f"Workflow durable mapping keys must be strings at $.frames.{frame_key}, "
                            f"got {type(field_key).__name__}"
                        )
                        raise TypeError(msg)
                    if (
                        field_key not in prev_frame
                        or not _is_durable_immutable(field_value)
                        or prev_frame[field_key] is not field_value
                    ) and not any(field_value is validated for validated in validated_output_values):
                        _validate_durable_value(field_value, path=f"$.frames.{frame_key}.{field_key}")
            next_frames[frame_key] = dict(frame)

        state_bytes = checkpoint.to_bytes()
        self._input = checkpoint.input
        self._last_output = checkpoint.last_output
        self._node_outputs = next_node_outputs
        self._context_state = next_context_state
        self._replay_log = next_replay_log
        self._pending_interrupts = next_interrupts
        self._frames = next_frames
        return state_bytes


def _validate_checkpoint_durability(checkpoint: WorkflowCheckpoint) -> bytes:
    _validate_durable_value(checkpoint.input, path="$.input")
    _validate_durable_value(checkpoint.last_output, path="$.last_output")
    _validate_durable_value(checkpoint.context_state, path="$.context_state")
    _validate_durable_value(checkpoint.node_outputs, path="$.node_outputs")
    _validate_durable_value(checkpoint.resume_inputs, path="$.resume_inputs")
    _validate_durable_value(checkpoint.frames, path="$.frames")
    _validate_durable_value(checkpoint.replay_log, path="$.replay_log")
    _validate_durable_value(checkpoint.pending_interrupts, path="$.pending_interrupts")
    return checkpoint.to_bytes()


def _active_root_nodes(ctx: WorkflowContext) -> list[str]:
    if ctx.status in _TERMINAL_WORKFLOW_STATUSES or ctx.status == "paused":
        return []
    active = [parsed[1] for _key, parsed, frame in ctx.frames.iter_path(()) if frame.get("status") == "running"]
    return sorted(dict.fromkeys(active))
