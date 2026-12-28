"""Construct queue backends and submit prepared task envelopes."""

import asyncio
import concurrent.futures
import inspect
import time
import urllib.parse
import uuid
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, Final, cast

from vertebra.framework.queues.backends.memory import MemoryQueueBackend
from vertebra.framework.queues.backends.sql import envelope_to_queue_entry
from vertebra.framework.queues.base import (
    QueueBackendSettings,
    QueueConfig,
    TaskEnvelope,
    TaskLane,
    TaskRetryPolicy,
    UniqueBy,
    UniqueUntil,
    resolve_queue_retry_policy,
)
from vertebra.framework.queues.identity import arguments_identity, task_identity
from vertebra.framework.queues.service import identity
from vertebra.telemetry.otel import TraceContext
from vertebra.typing import UnsupportedBackendError
from vertebra.utils.concurrency import run_async
from vertebra.utils.module_loader import import_string

if TYPE_CHECKING:
    from vertebra.framework.queues.base import QueueBackend
    from vertebra.framework.queues.service.core import QueueService

__all__ = ("build_backend", "enqueue_sync_with_options", "enqueue_with_options", "prepare_envelope")

_QUEUE_BACKEND_KIND_PATHS: Final[dict[str, str]] = {
    "shm": "vertebra.framework.queues.backends.core.SharedQueueBackend",
    "sqlite": "vertebra.framework.queues.backends.sqlite.SQLiteQueueBackend",
    "duckdb": "vertebra.framework.queues.backends.duckdb.DuckDBQueueBackend",
    "mongodb": "vertebra.framework.queues.backends.mongodb.MongoDBQueueBackend",
    "redis": "vertebra.framework.queues.backends.redis.RedisQueueBackend",
    "valkey": "vertebra.framework.queues.backends.valkey.ValkeyQueueBackend",
    "postgres": "vertebra.framework.queues.backends.postgres.PostgreSQLQueueBackend",
    "postgresql": "vertebra.framework.queues.backends.postgres.PostgreSQLQueueBackend",
    "mysql": "vertebra.framework.queues.backends.mysql.MySQLQueueBackend",
    "mariadb": "vertebra.framework.queues.backends.mysql.MySQLQueueBackend",
    "mssql": "vertebra.framework.queues.backends.mssql.MSSQLQueueBackend",
    "sqlserver": "vertebra.framework.queues.backends.mssql.MSSQLQueueBackend",
    "oracle": "vertebra.framework.queues.backends.oracle.OracleQueueBackend",
    "spanner": "vertebra.framework.queues.backends.spanner.SpannerQueueBackend",
    "spanner+googlesql": "vertebra.framework.queues.backends.spanner.SpannerQueueBackend",
    "spangres": "vertebra.framework.queues.backends.spanner.SpannerQueueBackend",
    "spanner+spangres": "vertebra.framework.queues.backends.spanner.SpannerQueueBackend",
}

_QUEUE_BACKEND_SCHEME_PATHS: Final[dict[str, str]] = {
    **_QUEUE_BACKEND_KIND_PATHS,
    "mongodb+srv": "vertebra.framework.queues.backends.mongodb.MongoDBQueueBackend",
    "rediss": "vertebra.framework.queues.backends.redis.RedisQueueBackend",
    "valkeys": "vertebra.framework.queues.backends.valkey.ValkeyQueueBackend",
}


def prepare_envelope(
    service: "QueueService",
    task_name: str,
    args: tuple[Any, ...],
    kwargs: Mapping[str, Any],
    *,
    options: Mapping[str, Any],
) -> tuple[TaskEnvelope, UniqueBy | None, UniqueUntil]:
    """Bind user arguments separately from injected dependencies and resolve task options."""
    if task_name not in service._tasks:
        msg = f"Task {task_name!r} is not registered"
        raise KeyError(msg)
    tdef = service._tasks[task_name]
    di_plugins = service._di_registry.di_plugins if service._di_registry is not None else ()
    meta = identity.get_task_inspection_meta(service, tdef.fn, di_plugins)
    di_params = meta.di_params
    forbidden = sorted(k for k in kwargs if k in di_params)
    if forbidden:
        msg = (
            f"Task {task_name!r} does not accept dependency-injected parameter(s) at enqueue time: "
            f"{', '.join(forbidden)}"
        )
        raise TypeError(msg)

    payload_sig = meta.payload_sig
    if di_params and args:
        bound = payload_sig.bind(*args, **kwargs)
        if not meta.has_positional_special:
            converted_kwargs: dict[str, Any] = {}
            for pname, pval in bound.arguments.items():
                if payload_sig.parameters[pname].kind is inspect.Parameter.VAR_KEYWORD:
                    converted_kwargs.update(pval)
                else:
                    converted_kwargs[pname] = pval
            args = ()
            kwargs = converted_kwargs

    effective_unique_by: UniqueBy | None = (
        options["unique_by"] if options.get("unique_by") is not None else tdef.unique_by
    )
    effective_unique_until: UniqueUntil = (
        options["unique_until"] if options.get("unique_until") is not None else tdef.unique_until
    )
    resolved_key: str | None = options.get("idempotency_key") or tdef.key
    if resolved_key is None and effective_unique_by == "task":
        resolved_key = task_identity(task_name)
    elif resolved_key is None and effective_unique_by == "arguments":
        resolved_key = arguments_identity(task_name, payload_sig, args, kwargs)

    now = time.time()
    delay_seconds = options.get("delay_seconds")
    scheduled_at = options.get("scheduled_at")
    computed_sched = scheduled_at or (now + delay_seconds if delay_seconds and delay_seconds > 0 else None)

    expires_at = options.get("expires_at")
    expires_in = options.get("expires_in")
    if expires_at is None:
        eff_expires_in = expires_in if expires_in is not None else tdef.expires_in
        if eff_expires_in is not None:
            expires_at = now + float(eff_expires_in)

    active_trace = TraceContext.current()
    resolved_lane: TaskLane = options.get("lane") or tdef.lane
    resolved_queue: str | None = options["queue"] if options.get("queue") is not None else tdef.queue
    resolved_priority: int = int(options["priority"]) if options.get("priority") is not None else tdef.priority
    options_retry_policy: TaskRetryPolicy | None = options.get("retry_policy")
    queue_retry_policy = resolve_queue_retry_policy(service._config)
    if options.get("retries") is not None:
        resolved_retries = int(options["retries"])
    elif options_retry_policy is not None:
        resolved_retries = options_retry_policy.max_retries
    elif tdef.explicit_retry_policy or tdef.explicit_max_retries:
        resolved_retries = tdef.retry_policy.max_retries
    elif queue_retry_policy is not None:
        resolved_retries = queue_retry_policy.max_retries
    else:
        resolved_retries = tdef.retry_policy.max_retries

    envelope = TaskEnvelope(
        task_id=uuid.uuid4().hex,
        task_name=task_name,
        lane=resolved_lane,
        args=args,
        kwargs=dict(kwargs),
        attempt=1,
        max_retries=resolved_retries,
        enqueued_at=now,
        scheduled_at=computed_sched,
        idempotency_key=resolved_key,
        traceparent=active_trace.format() if active_trace else None,
        priority=resolved_priority,
        queue=resolved_queue,
        expires_at=expires_at,
        retry_policy=options_retry_policy,
    )
    return envelope, effective_unique_by, effective_unique_until


def enqueue_sync_with_options(
    service: "QueueService",
    task_name: str,
    args: tuple[Any, ...],
    kwargs: Mapping[str, Any],
    *,
    options: Mapping[str, Any],
) -> TaskEnvelope:
    """Return the existing owner or enqueue synchronously and undo the reservation on failure."""
    envelope, unique_by, unique_until = prepare_envelope(service, task_name, args, kwargs, options=options)
    reserved_key: str | None = None
    if envelope.idempotency_key is not None:
        existing, acquired = identity.reserve_identity_sync(
            service, envelope, unique_by=unique_by, unique_until=unique_until
        )
        if existing is not None:
            return existing
        if acquired:
            reserved_key = envelope.idempotency_key

    try:
        sync_fn = getattr(service._backend, "enqueue_sync", None)
        if callable(sync_fn):
            enqueued = cast("TaskEnvelope", sync_fn(envelope))
        else:
            enqueued = _enqueue_via_store(service._backend, envelope)
    except BaseException:
        if reserved_key is not None:
            identity.rollback_reservation_sync(service, reserved_key, envelope.task_id)
        raise
    identity.record_identity_sync(service, enqueued, unique_by=unique_by, unique_until=unique_until)
    service._event_log.emit_sync(
        enqueued.task_id,
        "enqueued",
        {"lane": enqueued.lane, "queue": enqueued.queue, "priority": enqueued.priority},
        task_name=enqueued.task_name,
        queue=enqueued.queue,
        lane=enqueued.lane,
        attempt=enqueued.attempt,
    )
    return enqueued


async def enqueue_with_options(
    service: "QueueService",
    task_name: str,
    args: tuple[Any, ...],
    kwargs: Mapping[str, Any],
    *,
    options: Mapping[str, Any],
) -> TaskEnvelope:
    """Return the existing owner or enqueue and undo the reservation on failure or cancellation."""
    envelope, unique_by, unique_until = prepare_envelope(service, task_name, args, kwargs, options=options)
    reserved_key: str | None = None
    if envelope.idempotency_key is not None:
        existing, acquired = await identity.reserve_identity_async(
            service, envelope, unique_by=unique_by, unique_until=unique_until
        )
        if existing is not None:
            return existing
        if acquired:
            reserved_key = envelope.idempotency_key

    try:
        enqueued = await service._backend.enqueue(envelope)
    except BaseException:
        if reserved_key is not None:
            await identity.rollback_reservation_async(service, reserved_key, envelope.task_id)
        raise
    identity.record_identity_sync(service, enqueued, unique_by=unique_by, unique_until=unique_until)
    await service._event_log.emit(
        enqueued.task_id,
        "enqueued",
        {"lane": enqueued.lane, "queue": enqueued.queue, "priority": enqueued.priority},
        task_name=enqueued.task_name,
        queue=enqueued.queue,
        lane=enqueued.lane,
        attempt=enqueued.attempt,
    )
    return enqueued


def build_backend(config: QueueConfig | QueueBackendSettings) -> "QueueBackend":
    """Construct matching QueueBackend based on QueueBackendSettings or QueueConfig."""
    effective_config: QueueConfig | QueueBackendSettings = config
    if isinstance(effective_config, QueueConfig) and effective_config.backend is not None:
        effective_config = effective_config.backend

    if isinstance(effective_config, QueueBackendSettings):
        key = effective_config.kind.lower()
        if key == "memory":
            return MemoryQueueBackend(QueueConfig(backend_url="memory://"))
        import_path = _QUEUE_BACKEND_KIND_PATHS.get(key)
        if import_path is None:
            msg = f"Unsupported queue backend kind: {key!r}"
            raise UnsupportedBackendError(msg)
    else:
        key = urllib.parse.urlparse(effective_config.backend_url).scheme.lower()
        if key in ("", "memory"):
            return MemoryQueueBackend(effective_config)
        import_path = _QUEUE_BACKEND_SCHEME_PATHS.get(key)
        if import_path is None:
            msg = f"Unsupported queue backend URL scheme: {key!r}"
            raise UnsupportedBackendError(msg)

    backend_cls = import_string(import_path)
    backend = backend_cls(config=effective_config) if key == "shm" else backend_cls(effective_config)
    return cast("QueueBackend", backend)


def _run_enqueue_coro_sync(
    enqueue_fn: Callable[[TaskEnvelope], Any],
    envelope: TaskEnvelope,
) -> TaskEnvelope:
    """Run an async backend enqueue on a dedicated event loop, offloading if a loop is active."""

    async def _invoke() -> TaskEnvelope:
        result = enqueue_fn(envelope)
        if inspect.isawaitable(result):
            resolved = await result
            return envelope if resolved is None else cast("TaskEnvelope", resolved)
        return envelope if result is None else cast("TaskEnvelope", result)

    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return run_async(_invoke())
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(run_async, _invoke()).result()


def _enqueue_via_store(backend: "QueueBackend", envelope: TaskEnvelope) -> TaskEnvelope:
    """Delegate synchronous inserts to a native store or bridge an async-only backend."""
    for store_attr in ("sync_store", "_sync_store", "store"):
        store = getattr(backend, store_attr, None)
        enqueue = getattr(store, "enqueue", None) if store is not None else None
        if callable(enqueue) and not inspect.iscoroutinefunction(enqueue):
            enqueue(envelope_to_queue_entry(envelope))
            return envelope
    async_enqueue = getattr(backend, "enqueue", None)
    if callable(async_enqueue):
        return _run_enqueue_coro_sync(async_enqueue, envelope)
    msg = f"Queue backend {type(backend).__name__} does not support synchronous enqueue"
    raise UnsupportedBackendError(msg)
