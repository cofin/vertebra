"""Multi-lane background task queue service and backend factory routing."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import threading
import time
import urllib.parse
import uuid
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, cast

from vertebra.db.driver.capabilities import QueueEntry
from vertebra.framework.di import DIContext, DIRegistrationError, MissingProviderError
from vertebra.framework.di._core import unwrap_optional_type
from vertebra.framework.queues.base import (
    TASK_RELEASED,
    EnvelopeOutcome,
    QueueBackendSettings,
    QueueConfig,
    TaskEnvelope,
    TaskReleasedError,
)
from vertebra.framework.queues.memory import MemoryQueueBackend
from vertebra.telemetry.otel import TraceContext
from vertebra.typing import UnsupportedBackendError
from vertebra.utils.module_loader import import_string
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from vertebra.framework.di import DependencyKey, DIRegistry
    from vertebra.framework.queues.base import QueueBackend, TaskDef, TaskLane
    from vertebra.framework.queues.scheduler import CronScheduler

__all__ = ("QueueService",)

_logger = logging.getLogger(__name__)


class QueueService:
    """Multi-lane background task queue service supporting pluggable distributed backends."""

    __slots__ = (
        "_app_di_context",
        "_backend",
        "_config",
        "_di_lock",
        "_di_registry",
        "_owned_app_di_contexts",
        "_scheduler",
        "_task_registry_cache",
        "_tasks",
    )

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | None = None,
        *,
        backend: QueueBackend | None = None,
        di_registry: DIRegistry | None = None,
        app_di_context: DIContext | None = None,
        scheduler: CronScheduler | None = None,
    ) -> None:
        self._config: QueueConfig | QueueBackendSettings = config or QueueBackendSettings()
        self._tasks: dict[str, TaskDef] = {}
        self._backend: QueueBackend = backend or self._build_backend(self._config)
        self._di_registry: DIRegistry | None = di_registry
        self._app_di_context: DIContext | None = app_di_context
        self._di_lock: threading.Lock = threading.Lock()
        self._task_registry_cache: dict[DIRegistry, tuple[int, bool, DIRegistry]] = {}
        self._owned_app_di_contexts: dict[DIRegistry, DIContext] = {}
        self._scheduler = scheduler

    @property
    def config(self) -> QueueConfig | QueueBackendSettings:
        """Active queue configuration or declarative backend settings."""
        return self._config

    @property
    def backend(self) -> QueueBackend:
        """Underlying active QueueBackend implementation."""
        return self._backend

    @property
    def registered_tasks(self) -> dict[str, TaskDef]:
        """Shallow copy of registered task definitions keyed by task name."""
        return dict(self._tasks)

    @property
    def di_registry(self) -> DIRegistry | None:
        """Bound dependency injection registry, or ``None`` if unset."""
        return self._di_registry

    @property
    def app_di_context(self) -> DIContext | None:
        """Bound application-scoped DIContext, or ``None`` if unset."""
        return self._app_di_context

    @property
    def scheduler(self) -> CronScheduler | None:
        """Bound CronScheduler instance, or ``None`` if unset."""
        return self._scheduler

    def register(self, task_def: TaskDef) -> TaskDef:
        """Register a TaskDef with the queue service."""
        self._tasks[task_def.name] = task_def
        return task_def

    def bind_di(
        self,
        di_registry: DIRegistry | None,
        app_di_context: DIContext | None = None,
    ) -> None:
        """Bind application DI registry and root app scope context for task execution."""
        with self._di_lock:
            self._di_registry = di_registry
            self._app_di_context = app_di_context
            self._task_registry_cache.clear()

    def enqueue_sync(
        self,
        task_name: str,
        *args: Any,
        lane: TaskLane | None = None,
        delay_seconds: float | None = None,
        scheduled_at: float | None = None,
        idempotency_key: str | None = None,
        **kwargs: Any,
    ) -> TaskEnvelope:
        """Synchronously enqueue a task by name with optional scheduling, lane override, and idempotency key."""
        if task_name not in self._tasks:
            msg = f"Task {task_name!r} is not registered"
            raise KeyError(msg)
        tdef = self._tasks[task_name]
        now = time.time()
        computed_sched = scheduled_at or (now + delay_seconds if delay_seconds and delay_seconds > 0 else None)
        active_trace = TraceContext.current()
        envelope = TaskEnvelope(
            task_id=uuid.uuid4().hex,
            task_name=task_name,
            lane=lane or tdef.lane,
            args=args,
            kwargs=kwargs,
            attempt=1,
            max_retries=tdef.retry_policy.max_retries,
            enqueued_at=now,
            scheduled_at=computed_sched,
            idempotency_key=idempotency_key,
            traceparent=active_trace.format() if active_trace else None,
        )
        sync_fn = getattr(self._backend, "enqueue_sync", None)
        if callable(sync_fn):
            return cast("TaskEnvelope", sync_fn(envelope))
        store = getattr(self._backend, "sync_store", None) or getattr(self._backend, "store", None)
        if store is not None and hasattr(store, "enqueue") and callable(store.enqueue):
            sched_ms = int(envelope.scheduled_at * 1000) if envelope.scheduled_at is not None else None
            headers_dict: dict[str, str] = {}
            if envelope.idempotency_key:
                headers_dict["idempotency_key"] = envelope.idempotency_key
            entry = QueueEntry(
                job_id=envelope.task_id,
                queue=envelope.lane,
                task_name=envelope.task_name,
                payload=encode_json_bytes(envelope),
                attempt=envelope.attempt,
                max_attempts=envelope.max_retries,
                scheduled_at_ms=sched_ms,
                headers=headers_dict,
            )
            store.enqueue(entry)
            return envelope
        msg = f"Queue backend {type(self._backend).__name__} does not support synchronous enqueue"
        raise UnsupportedBackendError(msg)

    async def enqueue(
        self,
        task_name: str,
        *args: Any,
        lane: TaskLane | None = None,
        delay_seconds: float | None = None,
        scheduled_at: float | None = None,
        idempotency_key: str | None = None,
        **kwargs: Any,
    ) -> TaskEnvelope:
        """Enqueue a task by name with optional scheduling, lane override, and idempotency key."""
        if task_name not in self._tasks:
            msg = f"Task {task_name!r} is not registered"
            raise KeyError(msg)
        tdef = self._tasks[task_name]
        now = time.time()
        computed_sched = scheduled_at or (now + delay_seconds if delay_seconds and delay_seconds > 0 else None)
        active_trace = TraceContext.current()
        envelope = TaskEnvelope(
            task_id=uuid.uuid4().hex,
            task_name=task_name,
            lane=lane or tdef.lane,
            args=args,
            kwargs=kwargs,
            attempt=1,
            max_retries=tdef.retry_policy.max_retries,
            enqueued_at=now,
            scheduled_at=computed_sched,
            idempotency_key=idempotency_key,
            traceparent=active_trace.format() if active_trace else None,
        )
        return await self._backend.enqueue(envelope)

    async def enqueue_delayed(
        self,
        delay_seconds: float,
        task_name: str,
        *args: Any,
        **kwargs: Any,
    ) -> TaskEnvelope:
        """Enqueue a task to be executed after delay_seconds elapses."""
        return await self.enqueue(task_name, *args, delay_seconds=delay_seconds, **kwargs)

    async def process_envelope(
        self,
        envelope: TaskEnvelope,
        *,
        di_registry: DIRegistry | None = None,
        app_di_context: DIContext | None = None,
    ) -> Any:
        """Execute callable bound to envelope, settling with ack or nack unless released."""
        return await self.process_envelope_with_outcome(
            envelope,
            di_registry=di_registry,
            app_di_context=app_di_context,
            outcome=None,
        )

    @staticmethod
    def new_envelope_outcome() -> EnvelopeOutcome:
        """Create a fresh EnvelopeOutcome holder for tracking envelope settlement."""
        return EnvelopeOutcome()

    async def process_envelope_with_outcome(
        self,
        envelope: TaskEnvelope,
        *,
        di_registry: DIRegistry | None = None,
        app_di_context: DIContext | None = None,
        outcome: EnvelopeOutcome | None = None,
    ) -> Any:
        """Execute callable bound to envelope while recording settlement outcome metadata."""
        tdef = self._tasks[envelope.task_name]
        eff_app_ctx = app_di_context if app_di_context is not None else self._app_di_context
        eff_registry = di_registry if di_registry is not None else self._di_registry
        if eff_registry is None and eff_app_ctx is not None:
            eff_registry = eff_app_ctx.registry

        result: Any = None
        try:
            if eff_registry is not None:
                task_registry = self._get_task_registry(eff_registry)
                parent_app_ctx = eff_app_ctx
                if (
                    parent_app_ctx is None
                    and "app" in task_registry.scopes
                    and any(provider.scope == "app" for provider in task_registry.providers.values())
                ):
                    parent_app_ctx = self._get_or_create_owned_app_context(task_registry)

                request_seeds: dict[DependencyKey, Any] = {}
                env_provider = task_registry.providers.get(TaskEnvelope)
                if env_provider is not None and env_provider.is_seed and env_provider.scope == "request":
                    request_seeds[TaskEnvelope] = envelope
                task_id_provider = task_registry.providers.get("task_id")
                if task_id_provider is not None and task_id_provider.is_seed and task_id_provider.scope == "request":
                    request_seeds["task_id"] = envelope.task_id

                if "request" in task_registry.scopes and "handler" in task_registry.scopes:
                    async with (
                        DIContext(
                            task_registry,
                            "request",
                            parent=parent_app_ctx,
                            seeds=request_seeds,
                            allow_lazy_seeds=True,
                        ) as request_ctx,
                        DIContext(
                            task_registry,
                            "handler",
                            parent=request_ctx,
                            allow_lazy_seeds=True,
                        ) as handler_ctx,
                    ):
                        resolved_kwargs = await self._resolve_task_kwargs(tdef.fn, envelope, task_registry, handler_ctx)
                        result = tdef.fn(*envelope.args, **resolved_kwargs)
                        if inspect.isawaitable(result):
                            result = await result
                elif "request" in task_registry.scopes:
                    async with DIContext(
                        task_registry,
                        "request",
                        parent=parent_app_ctx,
                        seeds=request_seeds,
                        allow_lazy_seeds=True,
                    ) as request_ctx:
                        resolved_kwargs = await self._resolve_task_kwargs(tdef.fn, envelope, task_registry, request_ctx)
                        result = tdef.fn(*envelope.args, **resolved_kwargs)
                        if inspect.isawaitable(result):
                            result = await result
                else:
                    innermost_scope = task_registry.scopes[-1]
                    if parent_app_ctx is not None and parent_app_ctx.scope == innermost_scope:
                        resolved_kwargs = await self._resolve_task_kwargs(
                            tdef.fn,
                            envelope,
                            task_registry,
                            parent_app_ctx,
                        )
                        result = tdef.fn(*envelope.args, **resolved_kwargs)
                        if inspect.isawaitable(result):
                            result = await result
                    else:
                        async with DIContext(
                            task_registry,
                            innermost_scope,
                            parent=parent_app_ctx,
                            allow_lazy_seeds=True,
                        ) as active_ctx:
                            resolved_kwargs = await self._resolve_task_kwargs(
                                tdef.fn,
                                envelope,
                                task_registry,
                                active_ctx,
                            )
                            result = tdef.fn(*envelope.args, **resolved_kwargs)
                            if inspect.isawaitable(result):
                                result = await result
            else:
                result = tdef.fn(*envelope.args, **envelope.kwargs)
                if inspect.isawaitable(result):
                    result = await result
            if result is TASK_RELEASED:
                if outcome is not None:
                    outcome.status = "released"
                return TASK_RELEASED
            ack_res = await self._backend.ack(envelope)
            if outcome is not None:
                outcome.status = "fenced" if ack_res is False else "acked"
        except TaskReleasedError:
            if outcome is not None:
                outcome.status = "released"
            return TASK_RELEASED
        except asyncio.CancelledError:
            release_fn = getattr(self._backend, "release", None)
            if callable(release_fn):
                with contextlib.suppress(Exception, asyncio.CancelledError):
                    rel_res = release_fn(envelope)
                    if inspect.isawaitable(rel_res):
                        await asyncio.shield(rel_res)
            if outcome is not None:
                outcome.status = "cancelled"
            raise
        except Exception as exc:
            delay = tdef.retry_policy.compute_delay(envelope.attempt)
            send_dlq = envelope.attempt >= envelope.max_retries
            dlq_entry = await self._backend.nack(
                envelope,
                error=exc,
                delay_seconds=delay,
                send_to_dlq=send_dlq,
            )
            if outcome is not None:
                outcome.status = "failed"
                outcome.dead_lettered = dlq_entry is not None
            raise
        else:
            return result

    async def drain_once(
        self,
        lanes: Sequence[TaskLane] | None = None,
        *,
        batch_size: int = 100,
    ) -> list[Any]:
        """Execute ready tasks across selected lanes in FIFO order and return results."""
        target_lanes = lanes or ("cpu", "io", "agent")
        await self._backend.promote_scheduled()
        envelopes = await self._backend.dequeue(target_lanes, batch_size=batch_size)
        results: list[Any] = []
        for env in envelopes:
            out = await self.process_envelope(env)
            results.append(out)
        return results

    async def run_next(self) -> Any:
        """Pop and execute the next ready task across all lanes, retrying on transient failure."""
        target_lanes: tuple[TaskLane, ...] = ("cpu", "io", "agent")
        await self._backend.promote_scheduled()
        envelopes = await self._backend.dequeue(target_lanes, batch_size=1)
        if not envelopes:
            return None
        envelope = envelopes[0]
        tdef = self._tasks[envelope.task_name]
        attempt = envelope.attempt
        while True:
            try:
                result = tdef.fn(*envelope.args, **envelope.kwargs)
                if inspect.isawaitable(result):
                    result = await result
                if result is TASK_RELEASED:
                    return TASK_RELEASED
                await self._backend.ack(envelope)
            except TaskReleasedError:
                return TASK_RELEASED
            except asyncio.CancelledError:
                release_fn = getattr(self._backend, "release", None)
                if callable(release_fn):
                    with contextlib.suppress(Exception, asyncio.CancelledError):
                        rel_res = release_fn(envelope)
                        if inspect.isawaitable(rel_res):
                            await asyncio.shield(rel_res)
                raise
            except Exception as exc:
                if attempt > tdef.retry_policy.max_retries:
                    await self._backend.nack(envelope, error=exc, send_to_dlq=True)
                    raise
                delay = tdef.retry_policy.compute_delay(attempt)
                if delay > 0:
                    await asyncio.sleep(delay)
                attempt += 1
            else:
                return result

    async def run_due_schedules(
        self,
        *,
        minute: int = 0,
        hour: int = 0,
        day_of_month: int = 1,
        month: int = 1,
        day_of_week: int = 0,
    ) -> list[Any]:
        """Enqueue and execute all registered cron tasks matching the specified timestamp components.

        The first call binds a `CronScheduler` to the service when none is configured, so repeated calls
        keep one node identity and re-acquire the leader lease they already hold.
        """
        if self._scheduler is None:
            scheduler_cls = import_string("vertebra.framework.queues.scheduler.CronScheduler")
            self._scheduler = scheduler_cls(self)
        sched = self._scheduler
        target_dt = datetime(2026, month, day_of_month, hour, minute, 0, tzinfo=UTC)
        count = await sched.tick(now=target_dt)
        if count == 0:
            return []
        return await self.drain_once(batch_size=count)

    async def close(self) -> None:
        """Close service-owned DI contexts and underlying backend resources."""
        with self._di_lock:
            owned_contexts = list(self._owned_app_di_contexts.values())
            self._owned_app_di_contexts.clear()
        first_exc: BaseException | None = None
        try:
            for ctx in reversed(owned_contexts):
                try:
                    await ctx.aclose()
                except BaseException as exc:
                    _logger.debug("QueueService DI context close raised exception", exc_info=True)
                    if first_exc is None:
                        first_exc = exc
        finally:
            await self._backend.close()
        if first_exc is not None:
            raise first_exc

    def _get_task_registry(self, registry: DIRegistry) -> DIRegistry:
        """Return a cached frozen registry containing request-scope TaskEnvelope and task_id seeds."""
        if registry.is_frozen and TaskEnvelope in registry.providers and "task_id" in registry.providers:
            return registry

        provider_count = len(registry.providers)
        is_frozen = registry.is_frozen
        with self._di_lock:
            cached = self._task_registry_cache.get(registry)
            if cached is not None and cached[0] == provider_count and cached[1] == is_frozen:
                return cached[2]

            derived = registry.merge()
            if "request" in derived.scopes:
                if TaskEnvelope not in derived.providers:
                    derived.register_seed(TaskEnvelope, scope="request")
                if "task_id" not in derived.providers:
                    derived.register_seed("task_id", scope="request")
            derived.freeze()
            self._task_registry_cache[registry] = (provider_count, is_frozen, derived)
            return derived

    def _get_or_create_owned_app_context(self, task_registry: DIRegistry) -> DIContext:
        """Lazily create and cache a service-owned app-scoped DIContext for task_registry."""
        with self._di_lock:
            existing = self._owned_app_di_contexts.get(task_registry)
            if existing is not None:
                return existing
            created = DIContext(task_registry, "app", allow_lazy_seeds=True)
            self._owned_app_di_contexts[task_registry] = created
            return created

    async def _resolve_task_kwargs(
        self,
        fn: Callable[..., Any],
        envelope: TaskEnvelope,
        task_registry: DIRegistry,
        active_ctx: DIContext,
    ) -> dict[str, Any]:
        """Resolve explicit Dependency markers and typed TaskEnvelope seeds not supplied by the caller."""
        bindings = task_registry.resolve_callable_bindings(fn)
        resolved_kwargs = dict(envelope.kwargs)
        num_pos = len(envelope.args)
        saw_variadic = False
        for idx, binding in enumerate(bindings):
            if binding.is_variadic:
                saw_variadic = True
                continue
            if not saw_variadic and idx < num_pos:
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
                        consumer=f"task {envelope.task_name!r} parameter {binding.name!r}",
                    )
            else:
                candidate = unwrap_optional_type(binding.annotation)
                if candidate is TaskEnvelope and TaskEnvelope in task_registry.providers:
                    dep_key = TaskEnvelope

            if dep_key is not None:
                resolved_kwargs[binding.name] = await active_ctx.solve(dep_key)
        return resolved_kwargs

    @staticmethod
    def _build_backend(config: QueueConfig | QueueBackendSettings) -> QueueBackend:
        """Construct matching QueueBackend based on QueueBackendSettings or QueueConfig."""
        if isinstance(config, QueueBackendSettings):
            key = config.kind.lower()
            if key == "memory":
                return MemoryQueueBackend(QueueConfig(backend_url="memory://"))
            import_path = _QUEUE_BACKEND_KIND_PATHS.get(key)
            if import_path is None:
                msg = f"Unsupported queue backend kind: {key!r}"
                raise UnsupportedBackendError(msg)
        else:
            key = urllib.parse.urlparse(config.backend_url).scheme.lower()
            if key in ("", "memory"):
                return MemoryQueueBackend(config)
            import_path = _QUEUE_BACKEND_SCHEME_PATHS.get(key)
            if import_path is None:
                msg = f"Unsupported queue backend URL scheme: {key!r}"
                raise UnsupportedBackendError(msg)

        backend_cls = import_string(import_path)
        backend = backend_cls(config=config) if key == "shm" else backend_cls(config)
        return cast("QueueBackend", backend)


_QUEUE_BACKEND_KIND_PATHS: Final[dict[str, str]] = {
    "shm": "vertebra.framework.queues.backends.SHMQueueBackend",
    "redis": "vertebra.framework.queues.redis.RedisQueueBackend",
    "valkey": "vertebra.framework.queues.valkey.ValkeyQueueBackend",
    "postgres": "vertebra.framework.queues.postgres.PostgreSQLQueueBackend",
    "postgresql": "vertebra.framework.queues.postgres.PostgreSQLQueueBackend",
    "oracle": "vertebra.framework.queues.oracle.OracleQueueBackend",
    "spanner": "vertebra.framework.queues.spanner.SpannerQueueBackend",
    "spanner+googlesql": "vertebra.framework.queues.spanner.SpannerQueueBackend",
    "spangres": "vertebra.framework.queues.spanner.SpannerQueueBackend",
    "spanner+spangres": "vertebra.framework.queues.spanner.SpannerQueueBackend",
}

_QUEUE_BACKEND_SCHEME_PATHS: Final[dict[str, str]] = {
    **_QUEUE_BACKEND_KIND_PATHS,
    "rediss": "vertebra.framework.queues.redis.RedisQueueBackend",
    "valkeys": "vertebra.framework.queues.valkey.ValkeyQueueBackend",
}
