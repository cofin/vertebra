"""Core protocols, value objects, exceptions, and capability contracts for distributed queues."""

import os
import random
import uuid
from collections.abc import Awaitable, Callable, Mapping
from typing import (
    TYPE_CHECKING,
    Any,
    Final,
    Literal,
    Protocol,
    runtime_checkable,
)

import msgspec

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Sequence

    from vertebra.framework.queues.tasks import task as task

__all__ = (
    "QUEUE_SERVICE_STATE_KEY",
    "TASK_RELEASED",
    "TERMINAL_STATUSES",
    "CronLease",
    "CronSchedule",
    "DeadLetterEntry",
    "EnvelopeOutcome",
    "JobCancelledError",
    "MaintenanceSweepResult",
    "NonRetryableError",
    "QueueBackend",
    "QueueBackendSettings",
    "QueueCancelTaskCapable",
    "QueueConfig",
    "QueueControlCapable",
    "QueueEventCapable",
    "QueueGetTaskCapable",
    "QueueHasIdentityCapable",
    "QueueIdentityCapable",
    "QueueIntrospectionCapable",
    "QueueListTasksCapable",
    "QueuePurgeCapable",
    "QueueReserveIdentityCapable",
    "QueueResetIdentityCapable",
    "QueueRetryTaskCapable",
    "QueueStatistics",
    "QueueStatisticsCapable",
    "TaskDef",
    "TaskEnvelope",
    "TaskIdentityError",
    "TaskIdentityTooLargeError",
    "TaskLane",
    "TaskListPage",
    "TaskRecord",
    "TaskReleasedError",
    "TaskResultRecord",
    "TaskRetryPolicy",
    "TaskStatus",
    "job_cancelled",
    "make_claim_id",
    "non_retryable",
    "resolve_queue_retry_policy",
    "task",
)

type TaskLane = Literal["cpu", "io", "agent"]

type TaskStatus = Literal[
    "pending",
    "ready",
    "scheduled",
    "claimed",
    "running",
    "in_flight",
    "completed",
    "failed",
    "dead_letter",
    "cancelled",
    "expired",
]

type UniqueBy = Literal["task", "arguments"]
type UniqueUntil = Literal["terminal", "forever"]

TERMINAL_STATUSES: Final[frozenset[str]] = frozenset({"completed", "failed", "dead_letter", "cancelled", "expired"})
QUEUE_SERVICE_STATE_KEY: Final[str] = "vertebra_queue_service"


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


class NonRetryableError(Exception):
    """Raised by a task handler to bypass retries and route directly to the dead-letter queue."""

    def __init__(self, message: str = "", *, cause: BaseException | None = None) -> None:
        """Initialize the non-retryable error with an optional underlying cause."""
        super().__init__(message)
        self.cause = cause


def non_retryable(error_or_message: BaseException | str) -> NonRetryableError:
    """Wrap an exception or error message in ``NonRetryableError``."""
    if isinstance(error_or_message, NonRetryableError):
        return error_or_message
    if isinstance(error_or_message, BaseException):
        wrapped = NonRetryableError(str(error_or_message), cause=error_or_message)
        wrapped.__cause__ = error_or_message
        return wrapped
    return NonRetryableError(str(error_or_message))


class JobCancelledError(Exception):
    """Raised when a running task is cancelled explicitly or via claim loss."""

    def __init__(
        self,
        message: str = "Task execution cancelled",
        *,
        task_id: str | None = None,
        cause: BaseException | None = None,
    ) -> None:
        """Initialize the cancellation error with optional task identity and cause."""
        super().__init__(message)
        self.task_id = task_id
        self.cause = cause


def job_cancelled(
    message: str = "Task execution cancelled",
    *,
    task_id: str | None = None,
    cause: BaseException | None = None,
) -> JobCancelledError:
    """Build a ``JobCancelledError`` with optional task identity and cause."""
    err = JobCancelledError(message, task_id=task_id, cause=cause)
    if cause is not None:
        err.__cause__ = cause
    return err


class TaskIdentityError(ValueError):
    """Raised when task arguments cannot be deterministically encoded for uniqueness identity."""


class TaskIdentityTooLargeError(TaskIdentityError):
    """Raised when the encoded uniqueness identity payload exceeds the configured byte limit."""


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


class MaintenanceSweepResult(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Summary emitted after a periodic worker maintenance sweep."""

    kind: Literal["reap_stale", "purge_terminal"]
    """Sweep category (`"reap_stale"` or `"purge_terminal"`)."""
    count: int = 0
    """Number of tasks reaped or purged during the sweep."""
    queue: str | None = None
    """Optional queue scope of the sweep, or ``None`` for cross-queue sweeps."""
    duration_seconds: float = 0.0
    """Wall-clock sweep duration in seconds."""


class TaskDef(msgspec.Struct, frozen=True, kw_only=True):
    """Registered background task definition bound to a worker execution lane."""

    name: str
    fn: Callable[..., Any]
    lane: TaskLane = "io"
    retry_policy: TaskRetryPolicy = msgspec.field(default_factory=TaskRetryPolicy)
    cron: CronSchedule | None = None
    timeout_seconds: float = 300.0
    queue: str | None = None
    priority: int = 0
    expires_in: float | None = None
    key: str | None = None
    unique_by: UniqueBy | None = None
    unique_until: UniqueUntil = "terminal"
    sync_to_thread: bool | None = None
    interval_seconds: float | None = None
    initial_delay_seconds: float = 0.0
    jitter_seconds: float = 0.0
    explicit_retry_policy: bool = False
    explicit_max_retries: bool = False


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
    priority: int = 0
    queue: str | None = None
    expires_at: float | None = None
    metadata: dict[str, Any] = msgspec.field(default_factory=dict)
    retry_policy: TaskRetryPolicy | None = None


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


class TaskRecord(msgspec.Struct, frozen=True, kw_only=True):
    """Introspectable snapshot of a queued, running, or terminal task."""

    task_id: str
    task_name: str
    status: str
    lane: TaskLane = "io"
    queue: str | None = None
    priority: int = 0
    attempt: int = 1
    max_retries: int = 3
    enqueued_at: float = 0.0
    scheduled_at: float | None = None
    expires_at: float | None = None
    completed_at: float | None = None
    idempotency_key: str | None = None
    worker_id: str | None = None
    result: Any = None
    error: str | None = None
    envelope: TaskEnvelope | None = None
    metadata: dict[str, Any] = msgspec.field(default_factory=dict)

    @property
    def id(self) -> str:
        """Alias for ``task_id``."""
        return self.task_id


class TaskListPage(msgspec.Struct, frozen=True, kw_only=True):
    """Paginated listing of ``TaskRecord`` snapshots with total count."""

    items: tuple[TaskRecord, ...] = ()
    total: int = 0
    limit: int = 50
    offset: int = 0

    @property
    def has_more(self) -> bool:
        """Return True when additional pages exist beyond ``offset + len(items)``."""
        return (self.offset + len(self.items)) < self.total


class QueueStatistics(msgspec.Struct, frozen=True, kw_only=True):
    """Aggregated queue counts across lifecycle states and dead-letter storage."""

    pending: int = 0
    ready: int = 0
    scheduled: int = 0
    running: int = 0
    completed: int = 0
    failed: int = 0
    dead_letter: int = 0
    cancelled: int = 0
    expired: int = 0
    total: int = 0
    dlq: int = 0
    by_status: dict[str, int] = msgspec.field(default_factory=dict)
    queue: str | None = None


class CronLease(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Distributed leader lease metadata for cron tick scheduling."""

    lease_key: str
    owner_id: str
    expires_at: float
    last_slot: str | None = None


def _default_queue_backend_kind() -> Literal["shm"]:
    """Return the default queue backend kind across all platforms."""
    return "shm"


class QueueBackendSettings(msgspec.Struct, frozen=True):
    """Declarative configuration settings for QueueService backend initialization."""

    kind: Literal[
        "postgres",
        "postgresql",
        "mysql",
        "mariadb",
        "mssql",
        "sqlserver",
        "duckdb",
        "mongodb",
        "mongodb+srv",
        "oracle",
        "redis",
        "valkey",
        "spanner",
        "spanner+googlesql",
        "spangres",
        "spanner+spangres",
        "sqlite",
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

    heartbeat_miss_threshold: int = 2
    """Consecutive missed heartbeats required before cancelling an in-flight task (clamped to >= 1)."""

    retry_policy: TaskRetryPolicy | None = None
    """Optional queue-wide default retry policy applied when neither the call nor task specifies one."""

    retry_backoff: float | TaskRetryPolicy | None = None
    """Optional queue-wide default initial backoff seconds or retry policy."""

    error_sanitizer: Callable[[BaseException, TaskEnvelope], str] | None = None
    """Optional callable sanitizing task failure messages before logging and persistence."""

    on_maintenance_complete: Callable[[MaintenanceSweepResult], Awaitable[None] | None] | None = None
    """Optional sync or async callback invoked after periodic stale-reap or terminal-purge sweeps."""

    capacity: int | None = None
    """Optional ring and record slot capacity for shared-memory queue backends."""

    slot_bytes: int | None = None
    """Optional inline slot byte limit for shared-memory queue backends."""

    spill_dir: str | None = None
    """Optional directory path for oversized shared-memory payload spill files."""

    def __post_init__(self) -> None:
        """Clamp heartbeat_miss_threshold to at least one and validate numeric retry_backoff."""
        if self.heartbeat_miss_threshold < 1:
            msgspec.structs.force_setattr(self, "heartbeat_miss_threshold", 1)
        raw_backoff: Any = self.retry_backoff
        if isinstance(raw_backoff, bool):
            msg = "retry_backoff must be a non-negative float, TaskRetryPolicy, or None"
            raise ValueError(msg)
        if isinstance(raw_backoff, (int, float)) and raw_backoff < 0:
            msg = f"retry_backoff must be non-negative, got {raw_backoff!r}"
            raise ValueError(msg)

    @property
    def backend_url(self) -> str:
        """Equivalent connection URL string derived from ``dsn`` or ``kind``."""
        if self.dsn:
            return self.dsn
        return f"{self.kind}://"


class QueueConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration for QueueService across memory, SQLite, SHM, Redis, Valkey, PostgreSQL, Oracle, and Spanner."""

    backend_url: str = "memory://"
    backend: QueueBackendSettings | None = None
    default_lane: TaskLane = "io"
    max_concurrency: int = 32
    visibility_timeout_seconds: float = 60.0
    poll_interval_seconds: float = 0.25
    consumer_group: str = "vertebra-workers"
    consumer_name: str = "worker-0"
    stream_prefix: str = "vtb:queue"
    dlq_max_len: int = 10_000
    lease_ttl_seconds: float = 30.0
    heartbeat_miss_threshold: int = 2
    """Consecutive missed heartbeats required before cancelling an in-flight task (clamped to >= 1)."""
    retry_policy: TaskRetryPolicy | None = None
    """Optional queue-wide default retry policy applied when neither the call nor task specifies one."""
    retry_backoff: float | TaskRetryPolicy | None = None
    """Optional queue-wide default initial backoff seconds or retry policy."""
    error_sanitizer: Callable[[BaseException, TaskEnvelope], str] | None = None
    """Optional callable sanitizing task failure messages before logging and persistence."""
    on_drain: Callable[[], Awaitable[None] | None] | None = None
    """Optional sync or async callback invoked once when a worker begins lame-duck drain."""
    on_maintenance_complete: Callable[[MaintenanceSweepResult], Awaitable[None] | None] | None = None
    """Optional sync or async callback invoked after periodic stale-reap or terminal-purge sweeps."""

    def __post_init__(self) -> None:
        """Clamp heartbeat_miss_threshold to at least one and validate numeric retry_backoff."""
        if self.heartbeat_miss_threshold < 1:
            msgspec.structs.force_setattr(self, "heartbeat_miss_threshold", 1)
        raw_backoff: Any = self.retry_backoff
        if isinstance(raw_backoff, bool):
            msg = "retry_backoff must be a non-negative float, TaskRetryPolicy, or None"
            raise ValueError(msg)
        if isinstance(raw_backoff, (int, float)) and raw_backoff < 0:
            msg = f"retry_backoff must be non-negative, got {raw_backoff!r}"
            raise ValueError(msg)


def resolve_queue_retry_policy(config: QueueConfig | QueueBackendSettings) -> TaskRetryPolicy | None:
    """Resolve the effective queue-level default ``TaskRetryPolicy`` from ``retry_policy`` and ``retry_backoff``."""
    base_policy: TaskRetryPolicy | None = config.retry_policy
    backoff: Any = config.retry_backoff
    if base_policy is not None:
        if isinstance(backoff, (int, float)) and not isinstance(backoff, bool):
            initial = max(0.0, float(backoff))
            return msgspec.structs.replace(
                base_policy,
                initial_backoff_seconds=initial,
                max_backoff_seconds=max(base_policy.max_backoff_seconds, initial),
            )
        return base_policy
    if isinstance(backoff, TaskRetryPolicy):
        return backoff
    if isinstance(backoff, (int, float)) and not isinstance(backoff, bool):
        initial = max(0.0, float(backoff))
        return TaskRetryPolicy(
            initial_backoff_seconds=initial,
            max_backoff_seconds=max(60.0, initial),
        )
    return None


@runtime_checkable
class QueueBackend(Protocol):
    """Asynchronous pluggable queue backend contract."""

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Enqueue a task envelope for worker delivery."""
        ...

    async def dequeue(
        self,
        lanes: "Sequence[TaskLane]",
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


@runtime_checkable
class QueueGetTaskCapable(Protocol):
    """Optional backend capability protocol for single-task inspection."""

    async def get_task(self, task_id: str) -> Any:
        """Retrieve metadata and current status for a single task."""
        ...


@runtime_checkable
class QueueListTasksCapable(Protocol):
    """Optional backend capability protocol for paginated task listing."""

    async def list_tasks(
        self,
        status: str | None = None,
        queue: str | None = None,
        lane: str | None = None,
        task_name: str | None = None,
        key: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> Any:
        """List tasks matching optional filters with pagination and total count."""
        ...


@runtime_checkable
class QueueStatisticsCapable(Protocol):
    """Optional backend capability protocol for aggregated queue statistics."""

    async def get_statistics(self, queue: str | None = None) -> Any:
        """Return aggregated per-status and DLQ counts."""
        ...


@runtime_checkable
class QueueIntrospectionCapable(
    QueueGetTaskCapable,
    QueueListTasksCapable,
    QueueStatisticsCapable,
    Protocol,
):
    """Optional backend capability protocol for task inspection, listing, and statistics."""


@runtime_checkable
class QueueCancelTaskCapable(Protocol):
    """Optional backend capability protocol for task cancellation."""

    async def cancel_task(self, task_id: str, include_running: bool = False) -> bool:
        """Cancel a pending, scheduled, or optionally running task."""
        ...


@runtime_checkable
class QueueRetryTaskCapable(Protocol):
    """Optional backend capability protocol for manual task retries."""

    async def retry_task(self, task_id: str) -> TaskEnvelope | None:
        """Re-enqueue a failed, dead-lettered, cancelled, or expired task."""
        ...


@runtime_checkable
class QueueControlCapable(
    QueueCancelTaskCapable,
    QueueRetryTaskCapable,
    Protocol,
):
    """Optional backend capability protocol for task cancellation and manual retries."""


@runtime_checkable
class QueuePurgeCapable(Protocol):
    """Optional backend capability protocol for purging terminal task history."""

    async def purge_terminal(
        self,
        older_than_seconds: float | None = None,
        limit: int | None = None,
    ) -> int:
        """Delete terminal task records older than ``older_than_seconds`` up to ``limit``."""
        ...


@runtime_checkable
class QueueReserveIdentityCapable(Protocol):
    """Optional backend capability protocol for reserving uniqueness identity keys."""

    async def reserve_identity(
        self,
        key: str,
        task_id: str,
        *,
        ttl_seconds: float | None = None,
    ) -> bool:
        """Reserve a uniqueness identity key, returning True when newly acquired."""
        ...


@runtime_checkable
class QueueHasIdentityCapable(Protocol):
    """Optional backend capability protocol for checking active uniqueness identity reservations."""

    async def has_identity(self, key: str) -> bool:
        """Return True when an active reservation exists for ``key``."""
        ...


@runtime_checkable
class QueueResetIdentityCapable(Protocol):
    """Optional backend capability protocol for releasing uniqueness identity reservations."""

    async def reset_identity(self, key: str, *, expected_task_id: str | None = None) -> bool:
        """Release a uniqueness identity reservation."""
        ...


@runtime_checkable
class QueueIdentityCapable(
    QueueReserveIdentityCapable,
    QueueHasIdentityCapable,
    QueueResetIdentityCapable,
    Protocol,
):
    """Optional backend capability protocol for durable uniqueness identity reservations."""


@runtime_checkable
class QueueEventCapable(Protocol):
    """Optional backend capability protocol for durable task lifecycle event storage."""

    async def append_event(
        self,
        task_id: str,
        event_type: str,
        payload: bytes | str | Mapping[str, Any] = b"",
    ) -> Any:
        """Append a lifecycle event record for ``task_id``."""
        ...

    async def list_events(
        self,
        task_id: str | None = None,
        *,
        event_type: str | None = None,
        after_sequence: int | None = None,
        limit: int = 100,
    ) -> list[Any]:
        """List persisted lifecycle events ordered by ascending sequence."""
        ...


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


def __getattr__(name: str) -> Any:
    """Lazily re-export the ``task`` decorator from ``vertebra.framework.queues.tasks``."""
    if name == "task":
        value = ensure_module("vertebra.framework.queues.tasks").task
        globals()["task"] = value
        return value
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
