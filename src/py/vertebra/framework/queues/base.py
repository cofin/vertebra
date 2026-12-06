"""Core protocols, value objects, exceptions, and task decorator for distributed queues."""

from __future__ import annotations

import os
import random
import sys
import uuid
from collections.abc import Awaitable, Callable
from typing import (
    TYPE_CHECKING,
    Any,
    Final,
    Literal,
    Protocol,
    overload,
    runtime_checkable,
)

import msgspec

if TYPE_CHECKING:
    from collections.abc import Sequence

__all__ = (
    "TASK_RELEASED",
    "CronLease",
    "CronSchedule",
    "DeadLetterEntry",
    "EnvelopeOutcome",
    "QueueBackend",
    "QueueBackendSettings",
    "QueueConfig",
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
        """Equivalent connection URL string derived from ``dsn`` or ``kind``."""
        if self.dsn:
            return self.dsn
        return f"{self.kind}://"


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
