"""Task execution, agent cards, A2UI artifacts, and push notifications."""

import asyncio
import contextlib
import functools
import hashlib
import logging
import re
import secrets
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra.agent.a2a.models import (
    TERMINAL_A2A_STATES,
    A2ASendOptions,
    A2ATaskUpdate,
    AgentCard,
    AgentSkill,
    Artifact,
    DataPart,
    Message,
    PushNotificationConfig,
    Task,
    TaskArtifactUpdateEvent,
    TaskStatus,
    TaskStatusUpdateEvent,
    TextPart,
)
from vertebra.agent.a2a.service import core as _service_core
from vertebra.agent.a2a.service.streaming import HUB_WIRE, publish_event
from vertebra.agent.a2a.signing import AgentCardSigner
from vertebra.agent.a2a.tasks import CancellationListener, TaskReservation, task_not_found
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    CancellationToken,
    bind_agent_context,
    reset_agent_context,
)
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.agent.core.sse import SseFrame
from vertebra.utils.concurrency import move_on_after
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_sorted

if TYPE_CHECKING:
    from vertebra.agent.a2a.service.core import A2AService
    from vertebra.agent.mcp.registry import ToolRegistry

__all__ = (
    "await_message",
    "await_settlement",
    "begin_message",
    "build_a2ui_artifact",
    "build_a2ui_data_part",
    "cancellation_listener",
    "emit_a2ui_artifact",
    "execute_message",
    "execute_settled_message",
    "execution_context",
    "public_push_config",
    "resolve_agent_card",
    "run_message",
    "validate_push_url",
)

_logger = logging.getLogger(__name__)
_A2UI_MIME_TYPE: str = "application/a2ui+json"


def resolve_agent_card(
    service: "A2AService",
    headers: Mapping[str, str] | None = None,
    *,
    base_url: str | None = None,
    extended: bool = False,
    registry: "ToolRegistry | None" = None,
) -> AgentCard | None:
    """Resolve the public or extended AgentCard with auto-populated interface, URL, and ToolSpec skills."""
    card = service.config.extended_card if extended else service.config.agent_card
    if card is None:
        return None
    resolved = card.resolve_for_request(
        route_path=service.config.path,
        base_url=base_url if base_url is not None else service.config.base_url,
        headers=headers,
    )
    deduped_skills: list[AgentSkill] = []
    existing_ids: set[str] = set()
    for skill in resolved.skills:
        if skill.id not in existing_ids:
            existing_ids.add(skill.id)
            deduped_skills.append(skill)
    effective_registry = registry if registry is not None else service.tool_registry
    if effective_registry is not None:
        for spec in effective_registry.list_specs(exposure="a2a"):
            if spec.name not in existing_ids:
                existing_ids.add(spec.name)
                deduped_skills.append(
                    AgentSkill(
                        id=spec.name,
                        name=spec.title or spec.name,
                        description=spec.description,
                    )
                )
    if tuple(deduped_skills) != resolved.skills:
        resolved = msgspec.structs.replace(resolved, skills=tuple(deduped_skills))
    advertise_a2ui = service.a2ui_enabled is True or (
        service.a2ui_enabled is None and effective_registry is not None and effective_registry.has_a2ui_surface()
    )
    if advertise_a2ui:
        a2ui_mod = ensure_module("vertebra.agent.ui.a2ui")
        updated_caps = a2ui_mod.with_a2ui_capabilities(
            resolved.capabilities,
            catalog_ids=service.a2ui_catalog_ids,
            accept_inline_catalogs=service.a2ui_accept_inline_catalogs,
            required=service.a2ui_required,
        )
        output_modes = resolved.default_output_modes
        if _A2UI_MIME_TYPE not in output_modes:
            output_modes = (*output_modes, _A2UI_MIME_TYPE)
        resolved = msgspec.structs.replace(
            resolved,
            capabilities=updated_caps,
            default_output_modes=output_modes,
        )
    if service.config.card_secret and not resolved.signatures:
        resolved = AgentCardSigner.sign(resolved, service.config.card_secret)
    return resolved


def build_a2ui_data_part(
    service: "A2AService",
    payload: Any,
    *,
    metadata: Mapping[str, Any] | None = None,
) -> DataPart:
    """Build an A2A ``DataPart`` carrying an A2UI v1.0 surface or message payload."""
    a2ui_mod = ensure_module("vertebra.agent.ui.a2ui")
    return cast("DataPart", a2ui_mod.a2ui_data_part(payload, metadata=metadata))


def build_a2ui_artifact(
    service: "A2AService",
    payload: Any,
    *,
    artifact_id: str | None = None,
    name: str | None = None,
    description: str | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> Artifact:
    """Build an A2A ``Artifact`` carrying A2UI v1.0 ``DataPart`` items and extension metadata."""
    a2ui_mod = ensure_module("vertebra.agent.ui.a2ui")
    return cast(
        "Artifact",
        a2ui_mod.a2ui_artifact(
            payload,
            artifact_id=artifact_id,
            name=name,
            description=description,
            metadata=metadata,
        ),
    )


def emit_a2ui_artifact(
    service: "A2AService",
    task_id: str,
    payload: Any,
    *,
    context_id: str | None = None,
    owner_id: str | None = None,
    context: AgentContext | None = None,
    artifact_id: str | None = None,
    name: str | None = None,
    description: str | None = None,
    metadata: Mapping[str, Any] | None = None,
    append: bool = False,
    last_chunk: bool = True,
) -> Artifact:
    """Publish an A2UI v1.0 ``Artifact`` update event onto a task's live stream and push queue."""
    artifact = service.build_a2ui_artifact(
        payload,
        artifact_id=artifact_id,
        name=name,
        description=description,
        metadata=metadata,
    )
    event = TaskArtifactUpdateEvent(
        task_id=task_id,
        context_id=context_id,
        artifact=artifact,
        append=append,
        last_chunk=last_chunk,
    )
    publish_event(service, task_id, event)
    resolved_owner = owner_id if owner_id is not None else _service_core.get_owner_key(context)
    service._dispatch_update(resolved_owner, event)
    return artifact


async def validate_push_url(service: "A2AService", config: PushNotificationConfig) -> None:
    if config.authentication is not None and config.authentication.credentials:
        credentials = config.authentication.credentials
        if (
            not config.authentication.schemes
            or not re.fullmatch(r"[A-Za-z][A-Za-z0-9!#$%&'*+.^_`|~-]*", config.authentication.schemes[0])
            or any(not 32 <= ord(char) <= 126 for char in credentials)
        ):
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Invalid webhook authentication credentials or scheme")
            )
    if config.token and any(not 33 <= ord(char) <= 126 for char in config.token):
        raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Invalid webhook token"))
    try:
        await service.push_dispatcher._ensure_target(config.url)
    except ValueError as exc:
        raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc


async def begin_message(
    service: "A2AService",
    message: Message,
    owner_id: str,
    context: AgentContext | None,
    options: A2ASendOptions,
    *,
    tenant: str = "",
    v03: bool = False,
    launch: bool = True,
    on_task: Callable[[str], None] | None = None,
) -> tuple[TaskReservation, SseFrame | None]:
    service._validate_incoming_message(message)
    message = service._sanitize_incoming_message(message)

    push_config = options.push_notification_config
    if push_config is not None:
        service._require_push()
        if message.task_id and not v03:
            await service._store(service.task_store.get, message.task_id, owner_id)
        await validate_push_url(service, push_config)

    inputs = {
        "message": message,
        "push": push_config,
        "metadata": options.metadata,
        "accepted_output_modes": options.accepted_output_modes,
    }
    digest = hashlib.sha256(encode_json_sorted(inputs)).digest()
    reservation, claimed = await service._store(
        functools.partial(service.task_store.reserve, allow_client_task_id=v03), message, owner_id, digest
    )
    task = reservation.task
    frame = None
    if claimed:
        if push_config is not None:
            try:
                service.push_dispatcher.add_config(task.task_id, push_config, owner_id)
            except Exception:
                failed = TaskStatus(state="failed", timestamp=datetime.now(UTC).isoformat())
                await service._store(
                    service.task_store.finish, reservation, msgspec.structs.replace(task, status=failed)
                )
                raise
        if on_task is None and (request := HUB_WIRE.get()) is not None and service.hub_broker is not None:
            on_task = request.open_for(service, owner_id)
        if on_task is not None:
            on_task(task.task_id)
        initial_event = TaskStatusUpdateEvent(task_id=task.task_id, context_id=task.context_id, status=task.status)
        frame = publish_event(service, task.task_id, initial_event)
        if launch:
            runner_context = execution_context(context, tenant, options, message_metadata=message.metadata)
            job = asyncio.create_task(run_message(service, reservation, initial_event, runner_context))
            service._running[reservation.key] = job
            service._running_contexts[job] = runner_context
            listener = cancellation_listener(service, job, runner_context)
            service.task_store.watch_cancellation(task.task_id, owner_id, listener)
            job.add_done_callback(
                lambda completed: service._forget_job(reservation.key, task.task_id, listener, completed)
            )
        else:
            await service._store(service.task_store.finish, reservation, task)
    return reservation, frame


def cancellation_listener(
    service: "A2AService", job: asyncio.Task[Task], context: AgentContext
) -> CancellationListener:
    def notify(updated: Task, source: object | None) -> None:
        def interrupt() -> None:
            if source is not None and source is not service.stream_broker:
                publish_event(service, updated.task_id, service._status_update(updated))
            if not job.done():
                context.cancellation_token.cancel("Task canceled by caller")
                job.cancel()

        loop = job.get_loop()
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(interrupt)

    return notify


async def await_message(service: "A2AService", reservation: TaskReservation) -> Task:
    current = reservation
    while not current.settled:
        running = service._running.get(current.key)
        if running is not None and running.get_loop() is asyncio.get_running_loop():
            try:
                return await asyncio.shield(running)
            except asyncio.CancelledError:
                requester = asyncio.current_task()
                if not running.cancelled() or (requester is not None and requester.cancelling()):
                    raise
        else:
            await await_settlement(service, current)
        found = await service._store(service.task_store.message_outcome, current.key)
        if found is None:
            raise task_not_found(current.task.task_id)
        current = found
    return current.task


async def await_settlement(service: "A2AService", reservation: TaskReservation) -> None:
    """Wait until the reservation's task settles; re-check every 25 ms on a store without notifications."""
    loop = asyncio.get_running_loop()
    settled = asyncio.Event()

    def notify(_task: Task) -> None:
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(settled.set)

    store = service.task_store
    task_id = reservation.task.task_id
    try:
        store.watch_settlement(task_id, reservation.key[0], notify)
    except JSONRPCException:
        return
    try:
        if store.settlement_notifications:
            await settled.wait()
        else:
            async with move_on_after(0.025):
                await settled.wait()
    finally:
        store.unwatch_settlement(task_id, notify)


async def execute_settled_message(service: "A2AService", task: Task) -> tuple[TaskStatus, tuple[Artifact, ...]]:
    status, artifacts = await execute_message(service, task)
    if status.state in {"submitted", "working"}:
        msg = "An A2A executor must return a settled or interrupted task state"
        raise ValueError(msg)
    return status, artifacts


async def run_message(
    service: "A2AService", reservation: TaskReservation, initial_event: TaskStatusUpdateEvent, context: AgentContext
) -> Task:
    task = reservation.task
    task_id = task.task_id
    token = bind_agent_context(context)
    try:
        with service.telemetry.span_a2a_task(task_id, "working"):
            service._dispatch_update(reservation.key[0], initial_event)
            status, artifacts = await execute_settled_message(service, task)
            policy = service.config.file_uri_policy
            if policy is not None:
                if status.message is not None:
                    status = msgspec.structs.replace(
                        status,
                        message=policy.sanitize_message(status.message),
                    )
                if artifacts:
                    artifacts = tuple(policy.sanitize_artifact(artifact) for artifact in artifacts)
    except asyncio.CancelledError:
        current = await service._store(service.task_store.get, task_id, reservation.key[0])
        if current.status.state == "canceled":
            return current
        status, artifacts = TaskStatus(state="failed"), ()
    except Exception:
        _logger.debug("A2A task execution failed", exc_info=True)
        status, artifacts = TaskStatus(state="failed"), ()
    finally:
        reset_agent_context(token)

    response_message = status.message
    if response_message is not None:
        response_message = msgspec.structs.replace(response_message, task_id=task_id, context_id=task.context_id)
    status = msgspec.structs.replace(
        status, message=response_message, timestamp=status.timestamp or datetime.now(UTC).isoformat()
    )
    completed = msgspec.structs.replace(
        task,
        status=status,
        history=(*task.history, response_message) if response_message is not None else task.history,
        artifacts=(*task.artifacts, *artifacts),
    )
    committed, won = await service._store(service.task_store.finish, reservation, completed)
    if not won:
        return committed
    updates: list[A2ATaskUpdate] = [
        TaskArtifactUpdateEvent(task_id=task_id, context_id=task.context_id, artifact=item, last_chunk=True)
        for item in artifacts
    ]
    updates.append(
        TaskStatusUpdateEvent(
            task_id=task_id,
            context_id=task.context_id,
            status=status,
            final=status.state in TERMINAL_A2A_STATES,
        )
    )
    with service.telemetry.span_a2a_task(task_id, status.state):
        for update in updates:
            publish_event(service, task_id, update)
        for update in updates:
            service._dispatch_update(reservation.key[0], update)
    return committed


async def execute_message(service: "A2AService", task: Task) -> tuple[TaskStatus, tuple[Artifact, ...]]:
    message = task.status.message
    if message is None:
        msg = f"A2A task '{task.task_id}' has no status message to execute"
        raise RuntimeError(msg)
    if service.executor is not None:
        result = await service.executor(message, task.context_id, task.task_id)
        if isinstance(result, Task):
            return result.status, result.artifacts
        return result
    return (
        TaskStatus(
            state="completed",
            message=Message(
                message_id=f"msg-reply-{secrets.token_hex(4)}",
                role="agent",
                parts=(TextPart(text=f"Processed: {message.message_id}"),),
            ),
        ),
        (),
    )


def execution_context(
    context: AgentContext | None,
    tenant: str,
    options: A2ASendOptions,
    *,
    cancellation_token: CancellationToken | None = None,
    message_metadata: Mapping[str, Any] | None = None,
) -> AgentContext:
    """Fork the caller context for one execution, sharing `cancellation_token` when one is given."""
    a2a = {"accepted_output_modes": options.accepted_output_modes, "request_metadata": options.metadata}
    extra_meta: dict[str, Any] = {"a2a": a2a}
    for source in (message_metadata, options.metadata):
        if isinstance(source, Mapping):
            raw_caps = source.get("a2uiRendererCapabilities")
            if isinstance(raw_caps, Mapping):
                extra_meta["a2ui.renderer_capabilities"] = dict(raw_caps)
            raw_model = source.get("a2uiRendererDataModel")
            if isinstance(raw_model, Mapping):
                extra_meta["a2ui.renderer_data_model"] = dict(raw_model)
    if context is None:
        identity = CallerIdentity(tenant_id=tenant) if tenant else None
        return AgentContext(identity, cancellation_token=cancellation_token, metadata=extra_meta)
    identity = msgspec.structs.replace(context.identity, tenant_id=tenant) if tenant else context.identity
    return type(context)(
        identity,
        session_id=context.session_id,
        turn_id=context.turn_id,
        cancellation_token=cancellation_token,
        progress_reporter=context.progress_reporter,
        trace_context=context.trace_context,
        metadata={**context.metadata, **extra_meta},
    )


def public_push_config(config: PushNotificationConfig) -> PushNotificationConfig:
    authentication = config.authentication
    if authentication is not None:
        authentication = msgspec.structs.replace(authentication, credentials=None)
    return msgspec.structs.replace(config, token=None, authentication=authentication)
