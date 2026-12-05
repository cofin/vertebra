"""Core protocols, value objects, in-memory reference backend, and service for distributed queues."""

from __future__ import annotations

import asyncio
import collections
import contextlib
import inspect
import os
import random
import sys
import threading
import time
import types
import urllib.parse
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import (
    TYPE_CHECKING,
    Any,
    Final,
    Literal,
    Protocol,
    Union,
    cast,
    get_args,
    get_origin,
    overload,
    runtime_checkable,
)

import msgspec

from vertebra.db.driver.capabilities import QueueEntry
from vertebra.framework.di import DIContext, DIRegistrationError, DIRegistry, MissingProviderError
from vertebra.telemetry.otel import TraceContext
from vertebra.typing import UnsupportedBackendError
from vertebra.utils.module_loader import import_string
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Sequence

    from vertebra.framework.di import DependencyKey
    from vertebra.framework.queues.scheduler import CronScheduler

__all__ = (
    "TASK_RELEASED",
    "CronLease",
    "CronSchedule",
    "DeadLetterEntry",
    "EnvelopeOutcome",
    "MemoryQueueBackend",
    "QueueBackend",
    "QueueBackendSettings",
    "QueueConfig",
    "QueueService",
    "TaskDef",
    "TaskEnvelope",
    "TaskLane",
    "TaskReleasedError",
    "TaskResultRecord",
    "TaskRetryPolicy",
    "make_claim_id",
    "task",
)

type TaskLane = Literal["cpu", "io", "agent"]


def make_claim_id(consumer_name: str) -> str:
    """Build a unique per-instance worker claim identifier bounded to 128 characters."""
    suffix = f":{os.getpid()}:{uuid.uuid4().hex[:8]}"
    prefix = (consumer_name or "worker")[: 128 - len(suffix)]
    return f"{prefix}{suffix}"


class TaskReleasedError(Exception):
    """Raised by a task handler that has already released or handed off its queue claim.

    Raising this error tells ``QueueService`` to skip ``ack`` and ``nack``. The handler must
    have already released or handed off the claim on the backend; otherwise the lease remains
    held until its visibility timeout expires and burns an attempt.
    """


class _TaskReleasedSentinel:
    """Sentinel returned by a task handler that has already released its queue claim.

    Returning ``TASK_RELEASED`` tells ``QueueService`` to skip ``ack`` and ``nack``. The handler
    must have already released or handed off the claim on the backend; otherwise the lease
    remains held until its visibility timeout expires and burns an attempt.
    """

    __slots__ = ()

    def __repr__(self) -> str:
        return "TASK_RELEASED"


TASK_RELEASED: Final[_TaskReleasedSentinel] = _TaskReleasedSentinel()


class EnvelopeOutcome:
    """Mutable settlement outcome captured while processing a single task envelope."""

    __slots__ = ("dead_lettered", "status")

    def __init__(self) -> None:
        self.status: Literal["acked", "fenced", "released", "failed", "cancelled"] = "acked"
        self.dead_lettered: bool = False


class TaskRetryPolicy(msgspec.Struct, frozen=True, gc=False, kw_only=True, cache_hash=True):
    """Retry and exponential backoff policy for background tasks."""

    max_retries: int = 3
    initial_backoff_seconds: float = 1.0
    max_backoff_seconds: float = 60.0
    backoff_multiplier: float = 2.0
    jitter_ratio: float = 0.1

    def compute_delay(self, attempt: int) -> float:
        """Compute exponential backoff delay with jitter for a given retry attempt."""
        exponent = max(0, attempt - 1)
        base_delay = min(
            self.max_backoff_seconds,
            self.initial_backoff_seconds * (self.backoff_multiplier**exponent),
        )
        if self.jitter_ratio <= 0.0:
            return max(0.0, base_delay)
        jitter_range = base_delay * self.jitter_ratio
        jittered = base_delay + random.uniform(-jitter_range, jitter_range)
        return max(0.0, min(self.max_backoff_seconds, jittered))


class CronSchedule(msgspec.Struct, frozen=True, gc=False, kw_only=True, cache_hash=True):
    """Recurring cron schedule descriptor for background jobs."""

    expression: str
    timezone: str = "UTC"


class TaskDef(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Registered background task definition bound to a worker execution lane."""

    name: str
    fn: Callable[..., Any]
    lane: TaskLane = "io"
    retry_policy: TaskRetryPolicy = msgspec.field(default_factory=TaskRetryPolicy)
    cron: CronSchedule | None = None
    timeout_seconds: float = 300.0


class TaskEnvelope(msgspec.Struct, frozen=True, kw_only=True, array_like=True):
    """Wire-serializable background task execution envelope."""

    task_id: str
    task_name: str
    lane: TaskLane
    args: tuple[Any, ...] = ()
    kwargs: dict[str, Any] = msgspec.field(default_factory=dict)
    attempt: int = 1
    max_retries: int = 3
    enqueued_at: float = 0.0
    scheduled_at: float | None = None
    idempotency_key: str | None = None
    traceparent: str | None = None
    receipt_handle: str | None = None


class DeadLetterEntry(msgspec.Struct, frozen=True, kw_only=True, array_like=True):
    """Dead-letter queue payload capturing exhausted task envelopes and error metadata."""

    dlq_id: str
    envelope: TaskEnvelope
    error_type: str
    error_message: str
    failed_at: float


class TaskResultRecord(msgspec.Struct, frozen=True, kw_only=True):
    """Durable record of a completed or failed background task execution."""

    task_id: str
    status: str
    result: Any = None
    error: str | None = None
    completed_at: float = 0.0


def _default_queue_backend_kind() -> Literal["shm", "memory"]:
    """Return the platform default queue backend kind (memory on Windows, shm on POSIX)."""
    return "memory" if sys.platform == "win32" else "shm"


class QueueBackendSettings(msgspec.Struct, frozen=True):
    """Declarative configuration settings for QueueService backend initialization."""

    kind: Literal[
        "postgres",
        "postgresql",
        "oracle",
        "redis",
        "valkey",
        "spanner",
        "spanner+googlesql",
        "spangres",
        "spanner+spangres",
        "shm",
        "memory",
    ] = msgspec.field(default_factory=_default_queue_backend_kind)
    """Queue backend identifier."""

    dsn: str | None = None
    """Optional connection URI overriding the default scheme."""

    visibility_timeout_seconds: float = 30.0
    """Visibility lease duration in seconds for claimed jobs."""

    poll_interval_seconds: float = 1.0
    """Fallback polling interval in seconds when no wakeup push channel exists."""

    consumer_name: str = "vertebra-worker"
    """Worker consumer identifier recorded on claimed jobs."""

    driver: Any = None
    """Optional pre-constructed asynchronous database driver."""

    sync_driver: Any = None
    """Optional pre-constructed synchronous database driver."""

    store: Any = None
    """Optional pre-constructed AsyncQueueStore."""

    sync_store: Any = None
    """Optional pre-constructed SyncQueueStore."""

    on_drain: Callable[[], Awaitable[None] | None] | None = None
    """Optional sync or async callback invoked once when a worker begins lame-duck drain."""

    @property
    def backend_url(self) -> str:
        """Return the equivalent connection URL string."""
        if self.dsn:
            return self.dsn
        return f"{self.kind}://"


class CronLease(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Distributed leader lease metadata for cron tick scheduling."""

    lease_key: str
    owner_id: str
    expires_at: float
    last_slot: str | None = None


class QueueConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration for QueueService across memory, Redis, Valkey, PostgreSQL, Oracle, and Spanner backends."""

    backend_url: str = "memory://"
    default_lane: TaskLane = "io"
    max_concurrency: int = 32
    visibility_timeout_seconds: float = 60.0
    poll_interval_seconds: float = 0.25
    consumer_group: str = "vertebra-workers"
    consumer_name: str = "worker-0"
    stream_prefix: str = "vtb:queue"
    dlq_max_len: int = 10_000
    lease_ttl_seconds: float = 30.0
    on_drain: Callable[[], Awaitable[None] | None] | None = None
    """Optional sync or async callback invoked once when a worker begins lame-duck drain."""


@runtime_checkable
class QueueBackend(Protocol):
    """Asynchronous pluggable queue backend contract."""

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Enqueue a task envelope for worker delivery."""
        ...

    async def dequeue(
        self,
        lanes: Sequence[TaskLane],
        *,
        batch_size: int = 1,
        timeout_seconds: float = 0.0,
    ) -> list[TaskEnvelope]:
        """Claim a batch of ready task envelopes across the specified lanes."""
        ...

    async def ack(self, envelope: TaskEnvelope) -> bool | None:
        """Acknowledge successful completion of a task envelope."""
        ...

    async def nack(
        self,
        envelope: TaskEnvelope,
        *,
        error: Exception | str,
        delay_seconds: float | None = None,
        send_to_dlq: bool = False,
    ) -> DeadLetterEntry | None:
        """Negatively acknowledge a task envelope, triggering delayed retry or DLQ routing."""
        ...

    async def promote_scheduled(self, *, now: float | None = None, batch_size: int = 100) -> int:
        """Promote due delayed and scheduled jobs into active lane queues."""
        ...

    async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
        """List dead-letter queue entries up to limit."""
        ...

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        """Replay a dead-letter queue entry by re-enqueuing it into its active lane."""
        ...

    async def acquire_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> CronLease | None:
        """Attempt to acquire a distributed leader lease for a cron scheduling slot."""
        ...

    async def renew_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> CronLease | None:
        """Attempt to renew an existing distributed leader lease."""
        ...

    async def close(self) -> None:
        """Release underlying network and pool resources."""
        ...


class MemoryQueueBackend:
    """In-memory reference QueueBackend implementation supporting visibility timeout and DLQ."""

    __slots__ = (
        "_config",
        "_dlq",
        "_idempotency_keys",
        "_in_flight",
        "_lanes",
        "_leases",
        "_scheduled",
    )

    def __init__(self, config: QueueConfig | None = None) -> None:
        self._config = config or QueueConfig()
        self._lanes: dict[TaskLane, collections.deque[TaskEnvelope]] = {
            "cpu": collections.deque(),
            "io": collections.deque(),
            "agent": collections.deque(),
        }
        self._in_flight: dict[str, tuple[TaskEnvelope, float]] = {}
        self._scheduled: list[TaskEnvelope] = []
        self._idempotency_keys: set[str] = set()
        self._dlq: dict[str, DeadLetterEntry] = {}
        self._leases: dict[str, CronLease] = {}

    def enqueue_sync(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Synchronously enqueue an envelope into scheduled storage or active lane deque."""
        if envelope.idempotency_key:
            if envelope.idempotency_key in self._idempotency_keys:
                return envelope
            self._idempotency_keys.add(envelope.idempotency_key)

        now = time.time()
        if envelope.scheduled_at is not None and envelope.scheduled_at > now:
            self._scheduled.append(envelope)
            self._scheduled.sort(key=lambda env: env.scheduled_at or 0.0)
            return envelope

        lane = envelope.lane if envelope.lane in self._lanes else self._config.default_lane
        self._lanes[lane].append(envelope)
        return envelope

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Enqueue an envelope into scheduled storage or active lane deque."""
        return self.enqueue_sync(envelope)

    async def dequeue(
        self,
        lanes: Sequence[TaskLane],
        *,
        batch_size: int = 1,
        timeout_seconds: float = 0.0,
    ) -> list[TaskEnvelope]:
        """Claim ready tasks across lanes, reclaiming visibility-timed-out unacked tasks first."""
        await self.promote_scheduled()
        now = time.time()
        claimed: list[TaskEnvelope] = []

        target_lanes = set(lanes) if lanes else set(self._lanes.keys())

        expired_handles = [
            handle
            for handle, (env, locked_until) in self._in_flight.items()
            if locked_until <= now and env.lane in target_lanes
        ]
        for handle in expired_handles:
            if len(claimed) >= batch_size:
                break
            env, _ = self._in_flight.pop(handle)
            new_handle = uuid.uuid4().hex
            reclaimed_env = TaskEnvelope(
                task_id=env.task_id,
                task_name=env.task_name,
                lane=env.lane,
                args=env.args,
                kwargs=env.kwargs,
                attempt=env.attempt + 1,
                max_retries=env.max_retries,
                enqueued_at=env.enqueued_at,
                scheduled_at=env.scheduled_at,
                idempotency_key=env.idempotency_key,
                traceparent=env.traceparent,
                receipt_handle=new_handle,
            )
            self._in_flight[new_handle] = (
                reclaimed_env,
                now + self._config.visibility_timeout_seconds,
            )
            claimed.append(reclaimed_env)

        for lane in lanes:
            if len(claimed) >= batch_size:
                break
            queue = self._lanes.get(lane)
            if not queue:
                continue
            while queue and len(claimed) < batch_size:
                raw_env = queue.popleft()
                handle = uuid.uuid4().hex
                active_env = TaskEnvelope(
                    task_id=raw_env.task_id,
                    task_name=raw_env.task_name,
                    lane=raw_env.lane,
                    args=raw_env.args,
                    kwargs=raw_env.kwargs,
                    attempt=raw_env.attempt,
                    max_retries=raw_env.max_retries,
                    enqueued_at=raw_env.enqueued_at,
                    scheduled_at=raw_env.scheduled_at,
                    idempotency_key=raw_env.idempotency_key,
                    traceparent=raw_env.traceparent,
                    receipt_handle=handle,
                )
                self._in_flight[handle] = (
                    active_env,
                    now + self._config.visibility_timeout_seconds,
                )
                claimed.append(active_env)

        return claimed

    async def ack(self, envelope: TaskEnvelope) -> bool | None:
        """Acknowledge completed task by removing receipt handle from in-flight registry."""
        if not envelope.receipt_handle:
            return False
        return self._in_flight.pop(envelope.receipt_handle, None) is not None

    async def release(
        self,
        envelope: TaskEnvelope,
        *,
        delay_seconds: float | None = None,
    ) -> bool:
        """Release an in-flight task back to ready or scheduled status without incrementing attempt."""
        if not envelope.receipt_handle or self._in_flight.pop(envelope.receipt_handle, None) is None:
            return False
        now = time.time()
        has_delay = delay_seconds is not None and delay_seconds > 0
        released_env = TaskEnvelope(
            task_id=envelope.task_id,
            task_name=envelope.task_name,
            lane=envelope.lane,
            args=envelope.args,
            kwargs=envelope.kwargs,
            attempt=envelope.attempt,
            max_retries=envelope.max_retries,
            enqueued_at=envelope.enqueued_at,
            scheduled_at=(now + delay_seconds) if has_delay and delay_seconds is not None else None,
            idempotency_key=envelope.idempotency_key,
            traceparent=envelope.traceparent,
            receipt_handle=None,
        )
        if has_delay:
            self._scheduled.append(released_env)
            self._scheduled.sort(key=lambda env: env.scheduled_at or 0.0)
        else:
            lane = released_env.lane if released_env.lane in self._lanes else self._config.default_lane
            self._lanes[lane].append(released_env)
        return True

    async def nack(
        self,
        envelope: TaskEnvelope,
        *,
        error: Exception | str,
        delay_seconds: float | None = None,
        send_to_dlq: bool = False,
    ) -> DeadLetterEntry | None:
        """Negatively acknowledge task, routing to DLQ when exhausted or re-enqueuing for retry."""
        if not envelope.receipt_handle or self._in_flight.pop(envelope.receipt_handle, None) is None:
            return None

        err_type = type(error).__name__ if isinstance(error, Exception) else "TaskExecutionError"
        err_msg = str(error)

        if send_to_dlq or envelope.attempt >= envelope.max_retries:
            dlq_id = uuid.uuid4().hex
            entry = DeadLetterEntry(
                dlq_id=dlq_id,
                envelope=envelope,
                error_type=err_type,
                error_message=err_msg,
                failed_at=time.time(),
            )
            self._dlq[dlq_id] = entry
            return entry

        retry_attempt = envelope.attempt + 1
        now = time.time()
        sched_at = now + (delay_seconds if delay_seconds is not None else 0.0)
        rescheduled_env = TaskEnvelope(
            task_id=envelope.task_id,
            task_name=envelope.task_name,
            lane=envelope.lane,
            args=envelope.args,
            kwargs=envelope.kwargs,
            attempt=retry_attempt,
            max_retries=envelope.max_retries,
            enqueued_at=envelope.enqueued_at,
            scheduled_at=sched_at if delay_seconds and delay_seconds > 0 else None,
            idempotency_key=envelope.idempotency_key,
            traceparent=envelope.traceparent,
            receipt_handle=None,
        )
        if delay_seconds and delay_seconds > 0:
            self._scheduled.append(rescheduled_env)
            self._scheduled.sort(key=lambda env: env.scheduled_at or 0.0)
        else:
            self._lanes[envelope.lane].append(rescheduled_env)
        return None

    async def promote_scheduled(self, *, now: float | None = None, batch_size: int = 100) -> int:
        """Promote due scheduled envelopes to active lanes."""
        current_time = now if now is not None else time.time()
        promoted = 0
        remaining: list[TaskEnvelope] = []
        for env in self._scheduled:
            if promoted < batch_size and env.scheduled_at is not None and env.scheduled_at <= current_time:
                lane = env.lane if env.lane in self._lanes else self._config.default_lane
                self._lanes[lane].append(env)
                promoted += 1
            else:
                remaining.append(env)
        self._scheduled = remaining
        return promoted

    async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
        """List dead-letter entries up to limit."""
        return list(self._dlq.values())[:limit]

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        """Replay dead-letter entry by re-enqueuing with reset attempt count."""
        entry = self._dlq.pop(dlq_id, None)
        if not entry:
            return None
        replayed_env = TaskEnvelope(
            task_id=entry.envelope.task_id,
            task_name=entry.envelope.task_name,
            lane=entry.envelope.lane,
            args=entry.envelope.args,
            kwargs=entry.envelope.kwargs,
            attempt=1,
            max_retries=entry.envelope.max_retries,
            enqueued_at=time.time(),
            scheduled_at=None,
            idempotency_key=entry.envelope.idempotency_key,
            traceparent=entry.envelope.traceparent,
            receipt_handle=None,
        )
        lane = replayed_env.lane if replayed_env.lane in self._lanes else self._config.default_lane
        self._lanes[lane].append(replayed_env)
        return replayed_env

    async def acquire_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> CronLease | None:
        """Acquire lease if free, expired, or owned by caller."""
        now = time.time()
        existing = self._leases.get(lease_key)
        if existing is None or existing.expires_at <= now or existing.owner_id == owner_id:
            lease = CronLease(
                lease_key=lease_key,
                owner_id=owner_id,
                expires_at=now + ttl_seconds,
                last_slot=slot or (existing.last_slot if existing else None),
            )
            self._leases[lease_key] = lease
            return lease
        return None

    async def renew_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> CronLease | None:
        """Renew lease only if owner_id matches existing holder."""
        now = time.time()
        existing = self._leases.get(lease_key)
        if existing is not None and existing.owner_id == owner_id:
            lease = CronLease(
                lease_key=lease_key,
                owner_id=owner_id,
                expires_at=now + ttl_seconds,
                last_slot=slot or existing.last_slot,
            )
            self._leases[lease_key] = lease
            return lease
        return None

    async def on_drain(self) -> None:
        """Optional drain lifecycle hook invoked when a worker enters lame-duck shutdown."""
        return None

    async def close(self) -> None:
        """In-memory cleanup."""
        self._in_flight.clear()
        self._scheduled.clear()
        self._idempotency_keys.clear()
        self._dlq.clear()
        self._leases.clear()


def _unwrap_optional_annotation(annotation: Any) -> Any:
    """Return the non-None member of a single-member Optional union, or the original annotation."""
    origin = get_origin(annotation)
    if origin is Union or origin is types.UnionType:
        non_none = [arg for arg in get_args(annotation) if arg is not type(None)]
        if len(non_none) == 1:
            return non_none[0]
    return annotation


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
        """Return the active QueueConfig or QueueBackendSettings."""
        return self._config

    @property
    def backend(self) -> QueueBackend:
        """Return the underlying active QueueBackend instance."""
        return self._backend

    @property
    def registered_tasks(self) -> dict[str, TaskDef]:
        """Return registered task definitions keyed by name."""
        return dict(self._tasks)

    @property
    def di_registry(self) -> DIRegistry | None:
        """Return the bound DIRegistry if configured."""
        return self._di_registry

    @property
    def app_di_context(self) -> DIContext | None:
        """Return the bound app-scoped DIContext if configured."""
        return self._app_di_context

    @property
    def scheduler(self) -> CronScheduler | None:
        """Return the bound CronScheduler if configured."""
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
                candidate = _unwrap_optional_annotation(binding.annotation)
                if candidate is TaskEnvelope and TaskEnvelope in task_registry.providers:
                    dep_key = TaskEnvelope

            if dep_key is not None:
                resolved_kwargs[binding.name] = await active_ctx.solve(dep_key)
        return resolved_kwargs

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
            return result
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
                return result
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
                    if first_exc is None:
                        first_exc = exc
        finally:
            await self._backend.close()
        if first_exc is not None:
            raise first_exc

    @staticmethod
    def _build_backend(config: QueueConfig | QueueBackendSettings) -> QueueBackend:
        """Construct matching QueueBackend based on QueueBackendSettings or QueueConfig."""
        if isinstance(config, QueueBackendSettings):
            kind = config.kind.lower()
            if kind == "shm":
                shm_cls = import_string("vertebra.framework.queues.backends.SHMQueueBackend")
                return cast("QueueBackend", shm_cls(config=config))
            if kind == "memory":
                return MemoryQueueBackend(QueueConfig(backend_url="memory://"))
            if kind in ("redis",):
                backend_cls = import_string("vertebra.framework.queues.redis.RedisQueueBackend")
                return cast("QueueBackend", backend_cls(config))
            if kind in ("valkey",):
                backend_cls = import_string("vertebra.framework.queues.valkey.ValkeyQueueBackend")
                return cast("QueueBackend", backend_cls(config))
            if kind in ("postgres", "postgresql"):
                backend_cls = import_string("vertebra.framework.queues.postgres.PostgreSQLQueueBackend")
                return cast("QueueBackend", backend_cls(config))
            if kind in ("oracle",):
                backend_cls = import_string("vertebra.framework.queues.oracle.OracleQueueBackend")
                return cast("QueueBackend", backend_cls(config))
            if kind in ("spanner", "spanner+googlesql", "spangres", "spanner+spangres"):
                backend_cls = import_string("vertebra.framework.queues.spanner.SpannerQueueBackend")
                return cast("QueueBackend", backend_cls(config))
            msg = f"Unsupported queue backend kind: {kind!r}"
            raise UnsupportedBackendError(msg)

        parsed = urllib.parse.urlparse(config.backend_url)
        scheme = parsed.scheme.lower()
        if scheme in ("", "memory"):
            return MemoryQueueBackend(config)
        if scheme in ("shm",):
            shm_cls = import_string("vertebra.framework.queues.backends.SHMQueueBackend")
            return cast("QueueBackend", shm_cls(config=config))
        if scheme in ("redis", "rediss"):
            backend_cls = import_string("vertebra.framework.queues.redis.RedisQueueBackend")
            return cast("QueueBackend", backend_cls(config))
        if scheme in ("valkey", "valkeys"):
            backend_cls = import_string("vertebra.framework.queues.valkey.ValkeyQueueBackend")
            return cast("QueueBackend", backend_cls(config))
        if scheme in ("postgresql", "postgres"):
            backend_cls = import_string("vertebra.framework.queues.postgres.PostgreSQLQueueBackend")
            return cast("QueueBackend", backend_cls(config))
        if scheme in ("oracle",):
            backend_cls = import_string("vertebra.framework.queues.oracle.OracleQueueBackend")
            return cast("QueueBackend", backend_cls(config))
        if scheme in ("spanner", "spanner+googlesql", "spangres", "spanner+spangres"):
            backend_cls = import_string("vertebra.framework.queues.spanner.SpannerQueueBackend")
            return cast("QueueBackend", backend_cls(config))
        msg = f"Unsupported queue backend URL scheme: {scheme!r}"
        raise UnsupportedBackendError(msg)


@overload
def task(
    fn: Callable[..., Any],
    /,
    *,
    name: str | None = None,
    lane: TaskLane = "io",
    retry_policy: TaskRetryPolicy | None = None,
    retry: TaskRetryPolicy | None = None,
    cron: CronSchedule | None = None,
    timeout_seconds: float = 300.0,
) -> TaskDef: ...


@overload
def task(
    fn: None = None,
    *,
    name: str | None = None,
    lane: TaskLane = "io",
    retry_policy: TaskRetryPolicy | None = None,
    retry: TaskRetryPolicy | None = None,
    cron: CronSchedule | None = None,
    timeout_seconds: float = 300.0,
) -> Callable[[Callable[..., Any]], TaskDef]: ...


def task(
    fn: Callable[..., Any] | None = None,
    *,
    name: str | None = None,
    lane: TaskLane = "io",
    retry_policy: TaskRetryPolicy | None = None,
    retry: TaskRetryPolicy | None = None,
    cron: CronSchedule | None = None,
    timeout_seconds: float = 300.0,
) -> TaskDef | Callable[[Callable[..., Any]], TaskDef]:
    """Decorator registering a callable as a TaskDef."""
    effective_retry = retry_policy or retry or TaskRetryPolicy()

    def _decorator(target: Callable[..., Any]) -> TaskDef:
        return TaskDef(
            name=name or target.__name__,
            fn=target,
            lane=lane,
            retry_policy=effective_retry,
            cron=cron,
            timeout_seconds=timeout_seconds,
        )

    if fn is not None:
        return _decorator(fn)
    return _decorator
