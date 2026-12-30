"""Run task attempts, manage dependency scopes and settle queue claims."""

import asyncio
import contextlib
import inspect
import logging
import time
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, Literal, cast

import msgspec

from vertebra.di import DIContext, DIRegistrationError, MissingProviderError
from vertebra.di.core import inspect_callable_bindings, unwrap_optional_type
from vertebra.framework.queues.base import (
    TASK_RELEASED,
    DeadLetterEntry,
    EnvelopeOutcome,
    JobCancelledError,
    NonRetryableError,
    QueueCancelTaskCapable,
    TaskDef,
    TaskEnvelope,
    TaskLane,
    TaskReleasedError,
    TaskResultRecord,
    TaskRetryPolicy,
    resolve_queue_retry_policy,
)
from vertebra.framework.queues.events import TaskExecutionContext, bind_task_context
from vertebra.framework.queues.service import identity
from vertebra.framework.queues.service.identity import ClaimIdCapable

if TYPE_CHECKING:
    from vertebra.di import DependencyKey, DIRegistry
    from vertebra.framework.queues.service.core import QueueService

__all__ = (
    "call_task_callable",
    "create_execution_context",
    "drain_once",
    "get_or_create_owned_app_context",
    "get_task_registry",
    "inject_runtime_context_kwargs",
    "invoke_task_body",
    "persist_result",
    "process_envelope_with_outcome",
    "resolve_task_kwargs",
    "run_next",
    "settle_job_cancelled",
)

_logger = logging.getLogger(__name__)


async def _record_dead_letter_failure(
    service: "QueueService",
    envelope: TaskEnvelope,
    task_ctx: Any,
    exc: Exception,
    *,
    effective_attempt: int,
    sanitized_error: str,
    sanitizer: Any,
    log_message: str,
    event_extra: dict[str, Any],
    outcome: EnvelopeOutcome | None,
) -> None:
    """Log, persist, release identity, and emit event for a dead-lettered task failure."""
    _logger.log(
        logging.ERROR,
        log_message,
        envelope.task_name,
        effective_attempt,
        max(1, envelope.max_retries),
        sanitized_error,
        exc_info=None if (sanitizer is not None or isinstance(exc, NonRetryableError)) else exc,
        extra=_failure_log_extra(
            envelope,
            task_ctx,
            effective_attempt=effective_attempt,
            error_type=type(exc).__name__,
            sanitized_error=sanitized_error,
            dead_lettered=True,
        ),
    )
    await persist_result(
        service,
        TaskResultRecord(
            task_id=envelope.task_id,
            status="dead_letter",
            error=f"{type(exc).__name__}: {sanitized_error}",
            completed_at=time.time(),
        ),
    )
    await identity.release_terminal_identity(service, envelope.task_id, envelope=envelope)
    await service._event_log.emit(
        envelope.task_id,
        "dead_lettered",
        {"error_type": type(exc).__name__, "error": sanitized_error, **event_extra},
        task_name=envelope.task_name,
        queue=envelope.queue,
        lane=envelope.lane,
        worker_id=task_ctx.worker_id,
        attempt=effective_attempt,
    )
    if outcome is not None:
        outcome.status = "failed"
        outcome.dead_lettered = True


async def _handle_non_retryable_error(
    service: "QueueService",
    envelope: TaskEnvelope,
    exec_envelope: TaskEnvelope,
    task_ctx: Any,
    exc: NonRetryableError,
    *,
    effective_attempt: int,
    outcome: EnvelopeOutcome | None,
) -> None:
    """Settle a ``NonRetryableError`` directly to DLQ unless the claim was lost."""
    if task_ctx.is_claim_lost:
        if outcome is not None:
            outcome.status = "fenced"
            outcome.dead_lettered = False
        return
    sanitizer = getattr(service._config, "error_sanitizer", None)
    sanitized_error = _sanitize_error(service, exc, exec_envelope)
    nack_error: Exception | str = exc if sanitizer is None else NonRetryableError(sanitized_error)
    dlq_entry = await service._backend.nack(
        envelope,
        error=nack_error,
        delay_seconds=None,
        send_to_dlq=True,
    )
    if dlq_entry is not None:
        await _record_dead_letter_failure(
            service,
            envelope,
            task_ctx,
            exc,
            effective_attempt=effective_attempt,
            sanitized_error=sanitized_error,
            sanitizer=sanitizer,
            log_message="Task %s failed permanently (non-retryable) on attempt %d/%d: %s",
            event_extra={"non_retryable": True},
            outcome=outcome,
        )
    elif outcome is not None:
        outcome.status = "fenced"
        outcome.dead_lettered = False


async def _handle_cancelled_error(
    service: "QueueService",
    envelope: TaskEnvelope,
    task_ctx: Any,
    *,
    effective_attempt: int,
    outcome: EnvelopeOutcome | None,
) -> None:
    """Settle cooperative or task-level cancellation while shielding backend release."""
    if task_ctx.is_claim_lost:
        if outcome is not None:
            outcome.status = "fenced"
        return
    if task_ctx.is_backend_cancelled:
        if outcome is not None:
            outcome.status = "cancelled"
        return
    if task_ctx.is_cancelled:
        settled = await settle_job_cancelled(
            service,
            envelope,
            task_ctx,
            JobCancelledError(task_ctx.cancel_reason or "Task cancelled", task_id=envelope.task_id),
        )
        if outcome is not None:
            outcome.status = "cancelled" if settled else "fenced"
        return
    released = True
    release_fn = getattr(service._backend, "release", None)
    if callable(release_fn):
        released = False
        with contextlib.suppress(Exception, asyncio.CancelledError):
            rel_res = release_fn(envelope)
            if inspect.isawaitable(rel_res):
                rel_res = await asyncio.shield(rel_res)
            released = rel_res is not False
    if not released:
        if outcome is not None:
            outcome.status = "fenced"
        return
    with contextlib.suppress(Exception, asyncio.CancelledError):
        await asyncio.shield(
            service._event_log.emit(
                envelope.task_id,
                "cancelled",
                {"released": True},
                task_name=envelope.task_name,
                queue=envelope.queue,
                lane=envelope.lane,
                worker_id=task_ctx.worker_id,
                attempt=effective_attempt,
            )
        )
    if outcome is not None:
        outcome.status = "cancelled"


async def _handle_retryable_exception(
    service: "QueueService",
    tdef: Any,
    envelope: TaskEnvelope,
    exec_envelope: TaskEnvelope,
    task_ctx: Any,
    exc: Exception,
    *,
    effective_attempt: int,
    nack_on_retry: bool,
    outcome: EnvelopeOutcome | None,
) -> None:
    """Retry or dead-letter a generic exception raised by a task body."""
    if task_ctx.is_claim_lost:
        if outcome is not None:
            outcome.status = "fenced"
            outcome.dead_lettered = False
        return
    retry_policy = _resolve_retry_policy(service, tdef, exec_envelope)
    delay = retry_policy.compute_delay(effective_attempt)
    send_dlq = effective_attempt >= max(1, envelope.max_retries)
    sanitizer = getattr(service._config, "error_sanitizer", None)
    sanitized_error = _sanitize_error(service, exc, exec_envelope)
    nack_error: Exception | str = exc if sanitizer is None else sanitized_error
    nack_settled = True
    retry_dlq_entry: DeadLetterEntry | None = None
    if send_dlq or nack_on_retry:
        nack_settled, retry_dlq_entry = await _nack_envelope(
            service._backend,
            envelope,
            error=nack_error,
            delay_seconds=delay,
            send_to_dlq=send_dlq,
        )
    if retry_dlq_entry is not None:
        await _record_dead_letter_failure(
            service,
            envelope,
            task_ctx,
            exc,
            effective_attempt=effective_attempt,
            sanitized_error=sanitized_error,
            sanitizer=sanitizer,
            log_message="Task %s failed permanently on attempt %d/%d: %s",
            event_extra={},
            outcome=outcome,
        )
    elif not nack_settled:
        if outcome is not None:
            outcome.status = "fenced"
            outcome.dead_lettered = False
    else:
        _logger.warning(
            "Task %s failed on attempt %d/%d; retrying in %.3fs: %s",
            envelope.task_name,
            effective_attempt,
            max(1, envelope.max_retries),
            delay,
            sanitized_error,
            exc_info=None if sanitizer is not None else exc,
            extra=_failure_log_extra(
                envelope,
                task_ctx,
                effective_attempt=effective_attempt,
                error_type=type(exc).__name__,
                sanitized_error=sanitized_error,
                retry_delay_seconds=delay,
            ),
        )
        await service._event_log.emit(
            envelope.task_id,
            "failed",
            {"error_type": type(exc).__name__, "error": sanitized_error, "retry_delay_seconds": delay},
            task_name=envelope.task_name,
            queue=envelope.queue,
            lane=envelope.lane,
            worker_id=task_ctx.worker_id,
            attempt=effective_attempt,
        )
        if outcome is not None:
            outcome.status = "failed"
            outcome.dead_lettered = False


async def process_envelope_with_outcome(
    service: "QueueService",
    envelope: TaskEnvelope,
    *,
    di_registry: "DIRegistry | None" = None,
    app_di_context: DIContext | None = None,
    outcome: EnvelopeOutcome | None = None,
    _attempt_override: int | None = None,
    _nack_on_retry: bool = True,
) -> Any:
    """Execute callable bound to envelope while recording settlement outcome metadata."""
    tdef = service._tasks[envelope.task_name]
    effective_attempt = _attempt_override if _attempt_override is not None else envelope.attempt
    exec_envelope = (
        msgspec.structs.replace(envelope, attempt=effective_attempt)
        if effective_attempt != envelope.attempt
        else envelope
    )
    task_ctx = create_execution_context(service, exec_envelope)
    current_async_task = asyncio.current_task()
    with service._state_lock:
        service._running_contexts[envelope.task_id] = task_ctx
        if current_async_task is not None:
            service._running_tasks[envelope.task_id] = current_async_task

    try:
        await service._event_log.emit(
            envelope.task_id,
            "started",
            {"attempt": effective_attempt},
            task_name=envelope.task_name,
            queue=envelope.queue,
            lane=envelope.lane,
            worker_id=task_ctx.worker_id,
            attempt=effective_attempt,
        )
        result = await invoke_task_body(
            service,
            tdef,
            exec_envelope,
            task_ctx,
            di_registry=di_registry,
            app_di_context=app_di_context,
        )
        if result is TASK_RELEASED:
            if outcome is not None:
                outcome.status = "released"
            return TASK_RELEASED
        if task_ctx.is_claim_lost:
            if outcome is not None:
                outcome.status = "fenced"
        else:
            ack_res = await service._backend.ack(envelope)
            if ack_res is not False:
                await persist_result(
                    service,
                    TaskResultRecord(
                        task_id=envelope.task_id,
                        status="completed",
                        result=result,
                        error=None,
                        completed_at=time.time(),
                    ),
                )
                await identity.release_terminal_identity(service, envelope.task_id, envelope=envelope)
                await service._event_log.emit(
                    envelope.task_id,
                    "completed",
                    {"status": "completed"},
                    task_name=envelope.task_name,
                    queue=envelope.queue,
                    lane=envelope.lane,
                    worker_id=task_ctx.worker_id,
                    attempt=effective_attempt,
                )
            if outcome is not None:
                outcome.status = "fenced" if ack_res is False else "acked"
    except TaskReleasedError:
        if outcome is not None:
            outcome.status = "released"
        return TASK_RELEASED
    except JobCancelledError as exc:
        if task_ctx.is_claim_lost:
            if outcome is not None:
                outcome.status = "fenced"
            raise
        if task_ctx.is_backend_cancelled:
            if outcome is not None:
                outcome.status = "cancelled"
            raise
        settled = await settle_job_cancelled(service, envelope, task_ctx, exc)
        if outcome is not None:
            outcome.status = "cancelled" if settled else "fenced"
        raise
    except NonRetryableError as exc:
        await _handle_non_retryable_error(
            service,
            envelope,
            exec_envelope,
            task_ctx,
            exc,
            effective_attempt=effective_attempt,
            outcome=outcome,
        )
        raise
    except asyncio.CancelledError:
        await _handle_cancelled_error(
            service,
            envelope,
            task_ctx,
            effective_attempt=effective_attempt,
            outcome=outcome,
        )
        raise
    except Exception as exc:
        await _handle_retryable_exception(
            service,
            tdef,
            envelope,
            exec_envelope,
            task_ctx,
            exc,
            effective_attempt=effective_attempt,
            nack_on_retry=_nack_on_retry,
            outcome=outcome,
        )
        raise
    else:
        return result
    finally:
        with service._state_lock:
            if service._running_contexts.get(envelope.task_id) is task_ctx:
                service._running_contexts.pop(envelope.task_id, None)
                service._running_tasks.pop(envelope.task_id, None)


async def drain_once(
    service: "QueueService",
    lanes: Sequence[TaskLane] | None = None,
    *,
    batch_size: int = 100,
) -> list[Any]:
    """Execute ready tasks across selected lanes in FIFO order and return results."""
    target_lanes = lanes or ("cpu", "io", "agent")
    await service._backend.promote_scheduled()
    envelopes = await service._backend.dequeue(target_lanes, batch_size=batch_size)
    results: list[Any] = []
    for env in envelopes:
        out = await service.process_envelope(env)
        results.append(out)
    return results


async def run_next(
    service: "QueueService",
    *,
    di_registry: "DIRegistry | None" = None,
    app_di_context: DIContext | None = None,
) -> Any:
    """Pop and execute the next ready task across all lanes with full DI, context, and retry handling."""
    target_lanes: tuple[TaskLane, ...] = ("cpu", "io", "agent")
    await service._backend.promote_scheduled()
    envelopes = await service._backend.dequeue(target_lanes, batch_size=1)
    if not envelopes:
        return None
    envelope = envelopes[0]
    tdef = service._tasks[envelope.task_name]
    attempt = envelope.attempt
    max_attempts = max(1, envelope.max_retries)
    while True:
        outcome = service.new_envelope_outcome()
        try:
            return await service.process_envelope_with_outcome(
                envelope,
                di_registry=di_registry,
                app_di_context=app_di_context,
                outcome=outcome,
                _attempt_override=attempt,
                _nack_on_retry=False,
            )
        except (JobCancelledError, NonRetryableError, asyncio.CancelledError):
            raise
        except Exception:
            if outcome.status == "fenced" or outcome.dead_lettered or attempt >= max_attempts:
                raise
            delay = _resolve_retry_policy(service, tdef, envelope).compute_delay(attempt)
            if delay > 0:
                await asyncio.sleep(delay)
            attempt += 1


def create_execution_context(service: "QueueService", envelope: TaskEnvelope) -> TaskExecutionContext:
    """Identify the worker by its backend claim or the configured consumer name."""
    claim_id = service._backend.claim_id if isinstance(service._backend, ClaimIdCapable) else None
    worker_id = str(claim_id or service._config.consumer_name)
    return TaskExecutionContext(
        task_id=envelope.task_id,
        task_name=envelope.task_name,
        lane=envelope.lane,
        queue=envelope.queue,
        worker_id=worker_id,
        attempt=envelope.attempt,
        max_retries=envelope.max_retries,
        event_log=service._event_log,
    )


async def invoke_task_body(
    service: "QueueService",
    tdef: TaskDef,
    envelope: TaskEnvelope,
    task_ctx: TaskExecutionContext,
    *,
    di_registry: "DIRegistry | None" = None,
    app_di_context: DIContext | None = None,
) -> Any:
    """Bind the attempt context and enter its dependency scopes for the lifetime of the call."""
    eff_app_ctx = app_di_context if app_di_context is not None else service._app_di_context
    eff_registry = di_registry if di_registry is not None else service._di_registry
    if eff_registry is None and eff_app_ctx is not None:
        eff_registry = eff_app_ctx.registry

    di_plugins = eff_registry.di_plugins if eff_registry is not None else ()
    meta = identity.get_task_inspection_meta(service, tdef.fn, di_plugins)

    with bind_task_context(task_ctx):
        if not meta.has_di_or_context:
            return await call_task_callable(tdef, envelope.args, dict(envelope.kwargs))

        if eff_registry is not None:
            task_registry = get_task_registry(service, eff_registry)
            parent_app_ctx = eff_app_ctx
            if (
                parent_app_ctx is None
                and "app" in task_registry.scopes
                and any(provider.scope == "app" for provider in task_registry.providers.values())
            ):
                parent_app_ctx = get_or_create_owned_app_context(service, task_registry)

            request_seeds: dict[DependencyKey, Any] = {}
            for seed_key, seed_val in (
                (TaskEnvelope, envelope),
                (TaskExecutionContext, task_ctx),
                ("task_id", envelope.task_id),
                ("_task_context", task_ctx),
            ):
                provider = task_registry.providers.get(seed_key)
                if provider is not None and provider.is_seed and provider.scope == "request":
                    request_seeds[seed_key] = seed_val

            async with contextlib.AsyncExitStack() as exit_stack:
                if parent_app_ctx is None and "app" in task_registry.scopes:
                    parent_app_ctx = await exit_stack.enter_async_context(
                        DIContext(task_registry, "app", allow_lazy_seeds=True)
                    )
                if "request" in task_registry.scopes and "handler" in task_registry.scopes:
                    request_ctx = await exit_stack.enter_async_context(
                        DIContext(
                            task_registry,
                            "request",
                            parent=parent_app_ctx,
                            seeds=request_seeds,
                            allow_lazy_seeds=True,
                        )
                    )
                    handler_ctx = await exit_stack.enter_async_context(
                        DIContext(
                            task_registry,
                            "handler",
                            parent=request_ctx,
                            allow_lazy_seeds=True,
                        )
                    )
                    resolved_kwargs = await resolve_task_kwargs(
                        tdef.fn,
                        envelope,
                        task_ctx,
                        task_registry,
                        handler_ctx,
                        bindings=meta.bindings,
                    )
                    return await call_task_callable(tdef, envelope.args, resolved_kwargs)
                if "request" in task_registry.scopes:
                    request_ctx = await exit_stack.enter_async_context(
                        DIContext(
                            task_registry,
                            "request",
                            parent=parent_app_ctx,
                            seeds=request_seeds,
                            allow_lazy_seeds=True,
                        )
                    )
                    resolved_kwargs = await resolve_task_kwargs(
                        tdef.fn,
                        envelope,
                        task_ctx,
                        task_registry,
                        request_ctx,
                        bindings=meta.bindings,
                    )
                    return await call_task_callable(tdef, envelope.args, resolved_kwargs)
                innermost_scope = task_registry.scopes[-1]
                if parent_app_ctx is not None and parent_app_ctx.scope == innermost_scope:
                    resolved_kwargs = await resolve_task_kwargs(
                        tdef.fn,
                        envelope,
                        task_ctx,
                        task_registry,
                        parent_app_ctx,
                        bindings=meta.bindings,
                    )
                    return await call_task_callable(tdef, envelope.args, resolved_kwargs)
                active_ctx = await exit_stack.enter_async_context(
                    DIContext(
                        task_registry,
                        innermost_scope,
                        parent=parent_app_ctx,
                        allow_lazy_seeds=True,
                    )
                )
                resolved_kwargs = await resolve_task_kwargs(
                    tdef.fn,
                    envelope,
                    task_ctx,
                    task_registry,
                    active_ctx,
                    bindings=meta.bindings,
                )
                return await call_task_callable(tdef, envelope.args, resolved_kwargs)

        resolved_kwargs = inject_runtime_context_kwargs(
            tdef.fn,
            envelope,
            task_ctx,
            runtime_context_params=meta.runtime_context_params,
        )
        return await call_task_callable(tdef, envelope.args, resolved_kwargs)


async def call_task_callable(
    tdef: TaskDef,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> Any:
    """Apply the task threading policy and await any returned coroutine."""
    if inspect.iscoroutinefunction(tdef.fn):
        return await tdef.fn(*args, **kwargs)
    if tdef.sync_to_thread is not False:
        result = await asyncio.to_thread(tdef.fn, *args, **kwargs)
    else:
        result = tdef.fn(*args, **kwargs)
    if inspect.isawaitable(result):
        return await result
    return result


async def settle_job_cancelled(
    service: "QueueService",
    envelope: TaskEnvelope,
    task_ctx: TaskExecutionContext,
    exc: JobCancelledError,
) -> bool:
    """Cancel or acknowledge the active claim with owner fencing before recording the terminal result."""
    backend_settled = False
    cancel_claimed_fn: Callable[..., Any] | None = getattr(service._backend, "cancel_claimed", None)
    if callable(cancel_claimed_fn):
        try:
            backend_settled = bool(await cancel_claimed_fn(envelope, error=str(exc)))
        except Exception:
            _logger.exception(
                "Failed to cancel claimed task %r in queue backend",
                envelope.task_id,
            )
    else:
        if isinstance(service._backend, QueueCancelTaskCapable):
            try:
                backend_settled = bool(await service._backend.cancel_task(envelope.task_id, include_running=True))
            except Exception:
                _logger.exception(
                    "Failed to cancel task %r in queue backend",
                    envelope.task_id,
                )
        if not backend_settled:
            try:
                ack_res = await service._backend.ack(envelope)
                backend_settled = ack_res is not False
            except Exception:
                _logger.exception(
                    "Failed to acknowledge cancelled task %r in queue backend",
                    envelope.task_id,
                )
    if not backend_settled:
        return False
    await persist_result(
        service,
        TaskResultRecord(
            task_id=envelope.task_id,
            status="cancelled",
            error=str(exc),
            completed_at=time.time(),
        ),
    )
    await identity.release_terminal_identity(service, envelope.task_id, envelope=envelope)
    await service._event_log.emit(
        envelope.task_id,
        "cancelled",
        {"reason": str(exc)},
        task_name=envelope.task_name,
        queue=envelope.queue,
        lane=envelope.lane,
        worker_id=task_ctx.worker_id,
        attempt=envelope.attempt,
    )
    return True


async def persist_result(service: "QueueService", record: TaskResultRecord) -> None:
    """Cache a result locally and attempt durable storage when supported."""
    service._cache_result(record)
    astore_fn: Callable[..., Any] | None = getattr(service._backend, "astore_result", None)
    if callable(astore_fn):
        try:
            await astore_fn(record)
        except Exception:
            _logger.exception(
                "Failed to persist result for task %r via astore_result",
                record.task_id,
            )
        else:
            return
    store_fn: Callable[..., Any] | None = getattr(service._backend, "store_result", None)
    if callable(store_fn):
        try:
            res = store_fn(record)
            if inspect.isawaitable(res):
                await res
        except Exception:
            _logger.exception(
                "Failed to persist result for task %r via store_result",
                record.task_id,
            )


def get_task_registry(service: "QueueService", registry: "DIRegistry") -> "DIRegistry":
    """Return a cached frozen registry containing request-scope TaskEnvelope, context, and task_id seeds."""
    if (
        registry.is_frozen
        and TaskEnvelope in registry.providers
        and TaskExecutionContext in registry.providers
        and "task_id" in registry.providers
        and "_task_context" in registry.providers
    ):
        return registry

    provider_count = len(registry.providers)
    is_frozen = registry.is_frozen
    with service._di_lock:
        cached = service._task_registry_cache.get(registry)
        if cached is not None and cached[0] == provider_count and cached[1] == is_frozen:
            return cached[2]

        derived = registry.merge()
        if "request" in derived.scopes:
            for seed_key in (TaskEnvelope, TaskExecutionContext, "task_id", "_task_context"):
                if seed_key not in derived.providers:
                    derived.register_seed(seed_key, scope="request")
        derived.freeze()
        service._task_registry_cache[registry] = (provider_count, is_frozen, derived)
        return derived


def get_or_create_owned_app_context(service: "QueueService", task_registry: "DIRegistry") -> DIContext:
    """Lazily create and cache a service-owned app-scoped DIContext for task_registry."""
    with service._di_lock:
        existing = service._owned_app_di_contexts.get(task_registry)
        if existing is not None:
            return existing
        created = DIContext(task_registry, "app", allow_lazy_seeds=True).__enter__()
        service._owned_app_di_contexts[task_registry] = created
        return created


def inject_runtime_context_kwargs(
    fn: Callable[..., Any],
    envelope: TaskEnvelope,
    task_ctx: TaskExecutionContext,
    *,
    runtime_context_params: Sequence[tuple[str, Literal["envelope", "context"]]] | None = None,
) -> dict[str, Any]:
    """Supply runtime parameters to a task running without a dependency registry."""
    resolved_kwargs = dict(envelope.kwargs)
    if runtime_context_params is not None:
        for param_name, param_kind in runtime_context_params:
            if param_name in resolved_kwargs:
                continue
            resolved_kwargs[param_name] = envelope if param_kind == "envelope" else task_ctx
        return resolved_kwargs
    bindings = inspect_callable_bindings(fn)
    for binding in bindings:
        if binding.is_variadic or binding.name in resolved_kwargs:
            continue
        candidate = unwrap_optional_type(binding.annotation)
        if candidate is TaskEnvelope:
            resolved_kwargs[binding.name] = envelope
        elif candidate is TaskExecutionContext or binding.name == "_task_context":
            resolved_kwargs[binding.name] = task_ctx
    return resolved_kwargs


async def resolve_task_kwargs(
    fn: Callable[..., Any],
    envelope: TaskEnvelope,
    task_ctx: TaskExecutionContext,
    task_registry: "DIRegistry",
    active_ctx: DIContext,
    *,
    bindings: Sequence[Any] | None = None,
) -> dict[str, Any]:
    """Resolve explicit Dependency markers and typed TaskEnvelope/TaskExecutionContext seeds."""
    resolved_bindings = bindings if bindings is not None else task_registry.resolve_callable_bindings(fn)
    resolved_kwargs = dict(envelope.kwargs)
    for binding in resolved_bindings:
        if binding.is_variadic:
            continue
        candidate = unwrap_optional_type(binding.annotation)
        is_runtime_seed = (
            candidate is TaskEnvelope or candidate is TaskExecutionContext or binding.name == "_task_context"
        )
        if binding.marker is None and not is_runtime_seed:
            continue
        if binding.name in resolved_kwargs:
            continue

        dep_key: DependencyKey | None = None
        if binding.marker is not None:
            dep_key = binding.dependency_key
            if dep_key is None:
                if binding.has_default:
                    continue
                msg = (
                    f"Task {envelope.task_name!r} parameter {binding.name!r} "
                    "declares a TypeDependency marker without a concrete type annotation"
                )
                raise DIRegistrationError(msg)
            if dep_key not in task_registry.providers:
                if binding.has_default:
                    continue
                raise MissingProviderError(
                    dep_key,
                    registry_name=task_registry.name,
                    known_keys=task_registry.providers,
                )
        elif candidate is TaskEnvelope:
            if TaskEnvelope in task_registry.providers:
                dep_key = TaskEnvelope
            else:
                resolved_kwargs[binding.name] = envelope
                continue
        elif candidate is TaskExecutionContext or binding.name == "_task_context":
            if TaskExecutionContext in task_registry.providers:
                dep_key = TaskExecutionContext
            else:
                resolved_kwargs[binding.name] = task_ctx
                continue

        if dep_key is not None:
            resolved_kwargs[binding.name] = await active_ctx.solve(dep_key)
    return resolved_kwargs


def _resolve_retry_policy(
    service: "QueueService",
    tdef: TaskDef,
    envelope: TaskEnvelope,
) -> TaskRetryPolicy:
    if envelope.retry_policy is not None:
        return envelope.retry_policy
    if tdef.explicit_retry_policy:
        return tdef.retry_policy
    queue_policy = resolve_queue_retry_policy(service._config)
    if queue_policy is not None:
        return queue_policy
    return tdef.retry_policy


def _sanitize_error(service: "QueueService", exc: BaseException, envelope: TaskEnvelope) -> str:
    sanitizer = getattr(service._config, "error_sanitizer", None)
    if sanitizer is None:
        return str(exc)
    return str(sanitizer(exc, envelope))


def _failure_log_extra(
    envelope: TaskEnvelope,
    task_ctx: TaskExecutionContext,
    *,
    effective_attempt: int,
    error_type: str,
    sanitized_error: str,
    dead_lettered: bool = False,
    retry_delay_seconds: float | None = None,
) -> dict[str, Any]:
    extra: dict[str, Any] = {
        "queue_task_id": envelope.task_id,
        "queue_task_name": envelope.task_name,
        "queue_task_queue": envelope.queue,
        "queue_task_lane": envelope.lane,
        "queue_task_worker_id": task_ctx.worker_id,
        "queue_task_attempt": effective_attempt,
        "queue_task_max_retries": max(1, envelope.max_retries),
        "queue_task_error_type": error_type,
        "queue_task_error": sanitized_error,
    }
    if dead_lettered:
        extra["queue_task_dead_lettered"] = True
    if retry_delay_seconds is not None:
        extra["queue_task_retry_delay_seconds"] = retry_delay_seconds
    return extra


async def _nack_envelope(
    backend: Any,
    envelope: TaskEnvelope,
    *,
    error: Exception | str,
    delay_seconds: float | None,
    send_to_dlq: bool,
) -> tuple[bool, DeadLetterEntry | None]:
    """Invoke backend ``nack_with_status`` unless a subclass overrode ``nack`` directly."""
    cls = type(backend)
    use_status = False
    for base in cls.__mro__:
        if "nack_with_status" in base.__dict__:
            use_status = True
            break
        if "nack" in base.__dict__:
            break
    if use_status:
        nack_status_fn = cast("Callable[..., Any]", backend.nack_with_status)
        settled, entry = await nack_status_fn(
            envelope,
            error=error,
            delay_seconds=delay_seconds,
            send_to_dlq=send_to_dlq,
        )
        return bool(settled), entry
    entry = await backend.nack(
        envelope,
        error=error,
        delay_seconds=delay_seconds,
        send_to_dlq=send_to_dlq,
    )
    if send_to_dlq and entry is None:
        return False, None
    return True, entry
