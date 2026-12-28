"""Shared UTC time, record codec, mutation, and query helpers for Litestar queue backends."""

import functools
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID, uuid4

from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from litestar_queues.models import QueuedTaskRecord, TaskListPage, TaskStatus

__all__ = (
    "_build_task_record",
    "_bytes_to_record",
    "_dispatch_repair_sort_key",
    "_dt_to_ms",
    "_ensure_utc",
    "_expire_record",
    "_filter_completed_by_task",
    "_filter_due_pending_records",
    "_fmt_dt",
    "_is_dispatch_repair_candidate",
    "_lq_base",
    "_lq_models",
    "_ms_to_dt",
    "_mutate_fenced_execution_ref",
    "_mutate_finalize_external_dispatch",
    "_mutate_release_external_dispatch",
    "_mutate_scheduled_execution_ref",
    "_now_ms",
    "_paginate_task_records",
    "_parse_dt",
    "_record_to_bytes",
    "_record_to_dict",
    "_set_execution_fields",
    "_utc_now",
)

_VALID_STATUSES: frozenset[str] = frozenset(
    {"pending", "scheduled", "running", "completed", "failed", "cancelled", "expired"}
)


@functools.lru_cache(maxsize=1)
def _lq_base() -> Any:
    """Return the cached ``litestar_queues.backends.base`` module."""
    return ensure_module("litestar_queues.backends.base", package="litestar-queues")


@functools.lru_cache(maxsize=1)
def _lq_models() -> Any:
    """Return the cached ``litestar_queues.models`` module."""
    return ensure_module("litestar_queues.models", package="litestar-queues")


def _utc_now() -> datetime:
    """Return the current UTC-aware datetime."""
    return datetime.now(UTC)


def _now_ms() -> int:
    """Return the current UTC epoch timestamp in milliseconds."""
    return int(datetime.now(UTC).timestamp() * 1000)


def _ensure_utc(value: datetime) -> datetime:
    """Return ``value`` normalized to UTC, assuming naive timestamps are UTC."""
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _parse_dt(value: object) -> datetime | None:
    """Parse an ISO-8601 string or ``datetime`` into a UTC-aware ``datetime``."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return _ensure_utc(value)
    if isinstance(value, str):
        return _ensure_utc(datetime.fromisoformat(value))
    return None


def _fmt_dt(value: datetime | None) -> str | None:
    """Format an optional ``datetime`` as a UTC ISO-8601 string."""
    return _ensure_utc(value).isoformat() if value is not None else None


def _ms_to_dt(value: int | None) -> datetime | None:
    """Convert an optional epoch millisecond timestamp into a UTC ``datetime``."""
    return datetime.fromtimestamp(value / 1000.0, tz=UTC) if value is not None else None


def _dt_to_ms(value: datetime | None) -> int | None:
    """Convert an optional ``datetime`` into an epoch millisecond integer."""
    return int(_ensure_utc(value).timestamp() * 1000) if value is not None else None


def _build_task_record(
    task_name: str,
    *,
    args: tuple[Any, ...] = (),
    kwargs: "Mapping[str, Any] | None" = None,
    queue: str = "default",
    priority: int = 0,
    max_retries: int = 0,
    scheduled_at: datetime | None = None,
    expires_at: datetime | None = None,
    key: str | None = None,
    execution_backend: str = "local",
    execution_profile: str | None = None,
    metadata: "Mapping[str, Any] | None" = None,
    record_id: UUID | None = None,
    now: datetime | None = None,
    normalize_timestamps: bool = False,
) -> "QueuedTaskRecord":
    """Construct a ``QueuedTaskRecord`` for enqueueing."""
    current_time = now or _utc_now()
    sched = _ensure_utc(scheduled_at) if normalize_timestamps and scheduled_at is not None else scheduled_at
    expires = _ensure_utc(expires_at) if normalize_timestamps and expires_at is not None else expires_at
    status: TaskStatus = "scheduled" if sched is not None and sched > current_time else "pending"
    return cast(
        "QueuedTaskRecord",
        _lq_models().QueuedTaskRecord(
            task_name=task_name,
            id=record_id or uuid4(),
            args=args,
            kwargs=dict(kwargs or {}),
            queue=queue,
            execution_backend=execution_backend,
            execution_profile=execution_profile,
            status=status,
            priority=priority,
            max_retries=max_retries,
            scheduled_at=sched,
            expires_at=expires,
            created_at=current_time,
            queued_at=current_time,
            key=key,
            metadata=dict(metadata or {}),
        ),
    )


def _record_to_dict(record: "QueuedTaskRecord", *, full: bool = True) -> dict[str, Any]:
    """Serialize a ``QueuedTaskRecord`` into a JSON-compatible dictionary."""
    payload: dict[str, Any] = {
        "id": str(record.id),
        "task_name": record.task_name,
        "args": list(record.args),
        "kwargs": dict(record.kwargs),
        "queue": record.queue,
        "execution_backend": record.execution_backend,
        "execution_profile": record.execution_profile,
        "status": record.status,
        "priority": record.priority,
        "max_retries": record.max_retries,
        "retry_count": record.retry_count,
        "scheduled_at": _fmt_dt(record.scheduled_at),
        "expires_at": _fmt_dt(record.expires_at),
        "created_at": _fmt_dt(record.created_at),
        "queued_at": _fmt_dt(record.queued_at),
        "key": record.key,
        "metadata": dict(record.metadata),
    }
    if full:
        payload.update(
            {
                "execution_ref": record.execution_ref,
                "worker_id": record.worker_id,
                "started_at": _fmt_dt(record.started_at),
                "completed_at": _fmt_dt(record.completed_at),
                "heartbeat_at": _fmt_dt(record.heartbeat_at),
                "result": record.result,
                "error": record.error,
                "dispatch_checked_at": _fmt_dt(record.dispatch_checked_at),
            }
        )
    return payload


def _record_to_bytes(record: "QueuedTaskRecord") -> bytes:
    """Encode a ``QueuedTaskRecord`` as UTF-8 JSON bytes."""
    return encode_json_bytes(_record_to_dict(record, full=True))


def _bytes_to_record(raw: bytes) -> "QueuedTaskRecord":
    """Decode UTF-8 JSON bytes into a ``QueuedTaskRecord``."""
    data = decode_json(raw)
    if not isinstance(data, dict):
        msg = "Corrupt SHM queue task payload"
        raise ValueError(msg)
    status_raw = str(data.get("status", "pending"))
    status: TaskStatus = cast("TaskStatus", status_raw if status_raw in _VALID_STATUSES else "pending")
    return cast(
        "QueuedTaskRecord",
        _lq_models().QueuedTaskRecord(
            task_name=str(data["task_name"]),
            id=UUID(str(data["id"])),
            args=tuple(data.get("args", ())),
            kwargs=dict(data.get("kwargs", {})),
            queue=str(data.get("queue", "default")),
            execution_backend=str(data.get("execution_backend", "local")),
            execution_profile=data.get("execution_profile"),
            execution_ref=data.get("execution_ref"),
            worker_id=data.get("worker_id"),
            status=status,
            priority=int(data.get("priority", 0)),
            max_retries=int(data.get("max_retries", 0)),
            retry_count=int(data.get("retry_count", 0)),
            scheduled_at=_parse_dt(data.get("scheduled_at")),
            expires_at=_parse_dt(data.get("expires_at")),
            created_at=_parse_dt(data.get("created_at")) or _utc_now(),
            queued_at=_parse_dt(data.get("queued_at")) or _utc_now(),
            started_at=_parse_dt(data.get("started_at")),
            completed_at=_parse_dt(data.get("completed_at")),
            heartbeat_at=_parse_dt(data.get("heartbeat_at")),
            result=data.get("result"),
            error=data.get("error"),
            key=data.get("key"),
            metadata=dict(data.get("metadata", {})),
            dispatch_checked_at=_parse_dt(data.get("dispatch_checked_at")),
        ),
    )


def _paginate_task_records(
    records: "list[QueuedTaskRecord]",
    *,
    limit: int,
    offset: int,
) -> "TaskListPage":
    """Sort task records newest first and return a paginated ``TaskListPage``."""
    records.sort(key=lambda record: (record.created_at, str(record.id)), reverse=True)
    return cast(
        "TaskListPage",
        _lq_models().TaskListPage(
            items=records[offset : offset + limit],
            limit=limit,
            offset=offset,
            total=len(records),
        ),
    )


def _filter_due_pending_records(
    records: "Iterable[QueuedTaskRecord]",
    *,
    queue: str | None = None,
    execution_backend: str | None = None,
    limit: int = 1,
) -> "list[QueuedTaskRecord]":
    """Filter and sort due pending or scheduled records ready for execution."""
    if limit <= 0:
        return []
    is_ext_res = _lq_base().is_external_dispatch_reservation
    due = [
        record
        for record in records
        if record.status in {"pending", "scheduled"}
        and record.is_due
        and not record.is_expired
        and not is_ext_res(record.execution_ref)
        and (queue is None or record.queue == queue)
        and (execution_backend is None or record.execution_backend == execution_backend)
    ]
    due.sort(key=lambda record: (-record.priority, record.queued_at, record.created_at, record.id.int))
    return due[:limit]


def _filter_completed_by_task(
    records: "Iterable[QueuedTaskRecord]",
    task_name: str,
    *,
    since: datetime | None = None,
    limit: int = 10,
) -> "list[QueuedTaskRecord]":
    """Filter and sort completed task records for ``task_name`` newest first."""
    if limit <= 0:
        return []
    since_utc = _ensure_utc(since) if since is not None else None
    matched = [
        record
        for record in records
        if record.task_name == task_name
        and record.status == "completed"
        and (since_utc is None or (record.completed_at is not None and record.completed_at >= since_utc))
    ]
    matched.sort(key=lambda record: record.completed_at or record.created_at, reverse=True)
    return matched[:limit]


def _expire_record(record: "QueuedTaskRecord", completed_at: datetime) -> None:
    """Mark a queued task record expired in place."""
    record.status = "expired"
    record.completed_at = completed_at
    record.heartbeat_at = None


def _set_execution_fields(
    record: "QueuedTaskRecord",
    execution_backend: str,
    execution_profile: str | None,
    execution_ref: str | None,
) -> bool:
    """Update external execution routing fields on a queued task record."""
    record.execution_backend = execution_backend
    record.execution_profile = execution_profile
    record.execution_ref = execution_ref
    return True


def _mutate_fenced_execution_ref(
    record: "QueuedTaskRecord",
    expected_retry_count: int,
    expected_execution_ref: str,
    execution_ref: str | None,
) -> bool:
    """Update ``execution_ref`` on a pending or scheduled record when retry count and reference match."""
    if (
        record.status not in {"pending", "scheduled"}
        or record.retry_count != expected_retry_count
        or record.execution_ref != expected_execution_ref
    ):
        return False
    record.execution_ref = execution_ref
    return True


def _mutate_scheduled_execution_ref(
    record: "QueuedTaskRecord",
    execution_backend: str,
    execution_ref: str,
    *,
    expected_retry_count: int,
    expected_execution_ref: str | None,
    now: datetime | None = None,
) -> bool:
    """Reserve an unexpired pending or scheduled record for an external execution backend."""
    current = now or _utc_now()
    if (
        record.execution_backend != execution_backend
        or record.retry_count != expected_retry_count
        or record.execution_ref != expected_execution_ref
        or record.status not in {"pending", "scheduled"}
        or (record.expires_at is not None and record.expires_at <= current)
    ):
        return False
    record.execution_ref = execution_ref
    return True


def _mutate_release_external_dispatch(
    record: "QueuedTaskRecord",
    reservation_ref: str,
    execution_backend: str,
    *,
    execution_profile: str | None = None,
) -> bool:
    """Clear a matching provisional external-dispatch reservation on a task record."""
    return record.execution_ref == reservation_ref and _set_execution_fields(
        record, execution_backend, execution_profile, None
    )


def _mutate_finalize_external_dispatch(
    record: "QueuedTaskRecord",
    reservation_ref: str,
    execution_backend: str,
    execution_ref: str,
    *,
    execution_profile: str | None = None,
) -> bool:
    """Replace an owned provisional reservation with the concrete external execution reference."""
    return (
        record.execution_ref == reservation_ref
        and record.status in {"pending", "scheduled"}
        and _set_execution_fields(record, execution_backend, execution_profile, execution_ref)
    )


def _is_dispatch_repair_candidate(
    record: "QueuedTaskRecord",
    execution_backend: str,
    now: datetime,
) -> bool:
    """Return True when ``record`` is eligible for external dispatch repair."""
    return (
        record.execution_backend == execution_backend
        and record.status in {"pending", "scheduled"}
        and (record.expires_at is None or record.expires_at > now)
    )


def _dispatch_repair_sort_key(record: "QueuedTaskRecord") -> tuple[datetime, str]:
    """Return the fairness sort key for external dispatch repair selection."""
    return (record.dispatch_checked_at or record.created_at, str(record.id))
