"""Store-backed queue backend and DI task dependency provider for litestar-queues."""

import asyncio
import contextlib
import inspect as _inspect
import logging
import os
import threading
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Protocol, cast, runtime_checkable
from uuid import UUID, uuid4

import msgspec

from vertebra.db.driver.capabilities import (
    AsyncNotificationSource,
    AsyncQueuePayloadCapable,
    AsyncQueueReleaseCapable,
    AsyncQueueStore,
    QueueEntry,
    QueueReservation,
)
from vertebra.di import (
    DIContext,
    DIRegistrationError,
    DIRegistry,
    MissingProviderError,
    inspect_callable_bindings,
)
from vertebra.extensions.litestar.queues._records import (
    build_task_record,
    dispatch_repair_sort_key,
    dt_to_ms,
    ensure_utc,
    filter_completed_by_task,
    filter_due_pending_records,
    fmt_dt,
    is_dispatch_repair_candidate,
    lq_base,
    ms_to_dt,
    mutate_fenced_execution_ref,
    mutate_finalize_external_dispatch,
    mutate_release_external_dispatch,
    mutate_scheduled_execution_ref,
    paginate_task_records,
    parse_dt,
    record_to_dict,
    set_execution_fields,
    utc_now,
)
from vertebra.extensions.litestar.queues._records import now_ms as current_time_ms
from vertebra.framework.queues.backends.sql import decode_queue_result
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.module_loader import ensure_module, lazy_exports
from vertebra.utils.serializers import decode_json, encode_json_bytes

try:
    from litestar_queues.backends.base import (
        BaseQueueBackend,
        DispatchRepairCandidates,
        normalize_task_list_query,
        record_matches_filters,
    )
    from litestar_queues.backends.factory import queue_backend
    from litestar_queues.exceptions import QueueConfigurationError
    from litestar_queues.models import (
        HeartbeatTouch,
        HeartbeatTouchResult,
        QueueBackendCapabilities,
        QueuedTaskRecord,
        QueueStatistics,
        StaleTaskRecoveryResult,
        TaskListPage,
        TaskRequest,
        TaskReservation,
        TaskStatus,
    )
except ImportError as exc:
    raise MissingDependencyError("litestar-queues", install_package="litestar-queues") from exc

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Mapping, Sequence

    from litestar_queues.config import QueueConfig

    from vertebra.di import DependencyBinding, DependencyKey
    from vertebra.extensions.litestar.queues.shm_backend import (
        SharedExecutionBackend,
        SharedQueueBackend,
        SharedQueueBackendConfig,
    )

__all__ = (
    "DITaskDependencyProvider",
    "SharedExecutionBackend",
    "SharedQueueBackend",
    "SharedQueueBackendConfig",
    "StoreQueueBackend",
    "StoreQueueBackendConfig",
)

_logger = logging.getLogger(__name__)
_TASK_REQUEST_SEEDS: Final[tuple[str, ...]] = ("task", "record", "context", "task_id")
_STORE_STATUS_ORDER: Final[tuple[str, ...]] = (
    "ready",
    "scheduled",
    "claimed",
    "completed",
    "dead_letter",
    "cancelled",
    "expired",
)
_TASK_STATUS_TO_STORE_STATUSES: Final[dict[TaskStatus, tuple[str, ...]]] = {
    "pending": ("ready",),
    "scheduled": ("ready", "scheduled"),
    "running": ("claimed",),
    "completed": ("completed",),
    "failed": ("dead_letter",),
    "cancelled": ("cancelled",),
    "expired": ("expired",),
}
_STORE_STATUS_MAP: Final[dict[str, TaskStatus]] = {
    "claimed": "running",
    "running": "running",
    "completed": "completed",
    "acked": "completed",
    "dead_letter": "failed",
    "failed": "failed",
    "cancelled": "cancelled",
    "expired": "expired",
}
_SHARED_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "SharedExecutionBackend": ("vertebra.extensions.litestar.queues.shm_backend", "SharedExecutionBackend"),
    "SharedQueueBackend": ("vertebra.extensions.litestar.queues.shm_backend", "SharedQueueBackend"),
    "SharedQueueBackendConfig": ("vertebra.extensions.litestar.queues.shm_backend", "SharedQueueBackendConfig"),
}


class StoreQueueBackendConfig(msgspec.Struct, frozen=True):
    """Configuration for vertebra_store queue backend."""

    store: AsyncQueueStore
    """Underlying AsyncQueueStore used for durable task persistence."""

    notification_source: AsyncNotificationSource | None = None
    """Optional AsyncNotificationSource used for low-latency worker wakeups."""

    terminal_ttl: timedelta | None = None
    """Optional retention duration for terminal task records."""

    backend_name: ClassVar[str] = "vertebra_store"

    def create_backend(self, config: "QueueConfig | None" = None) -> "StoreQueueBackend":
        """Create a configured StoreQueueBackend instance."""
        return StoreQueueBackend(
            config=config,
            backend_config=self,
            store=self.store,
            notification_source=self.notification_source,
            terminal_ttl=self.terminal_ttl,
        )


class StoreQueueBackend(BaseQueueBackend):
    """Engine-neutral queue backend adapting any AsyncQueueStore and notification source."""

    __slots__ = (
        "_claim_id",
        "_claimed_state",
        "_lease_seconds",
        "_notification_source",
        "_store",
        "_terminal_ttl",
        "_wakeup_subscribed",
        "_warned_no_payload_cas",
    )

    def __init__(
        self,
        config: "QueueConfig | None" = None,
        *,
        store: AsyncQueueStore | None = None,
        notification_source: AsyncNotificationSource | None = None,
        terminal_ttl: timedelta | None = None,
        backend_config: StoreQueueBackendConfig | None = None,
    ) -> None:
        """Initialize the store queue backend."""
        ensure_module("litestar_queues", package="litestar-queues")
        super().__init__(config=config)
        if backend_config is not None:
            store = backend_config.store
            notification_source = backend_config.notification_source
            terminal_ttl = backend_config.terminal_ttl
        if store is None:
            raise ImproperConfigurationError("StoreQueueBackend requires an AsyncQueueStore instance")
        self._store = store
        self._notification_source = notification_source
        self._terminal_ttl = terminal_ttl
        self._wakeup_subscribed = False
        self._claim_id = f"worker:{os.getpid()}:{uuid4().hex[:8]}"
        self._lease_seconds = _derive_lease_seconds(config)
        self._claimed_state: dict[str, tuple[str, int, int]] = {}
        self._warned_no_payload_cas = False

    @property
    def claim_id(self) -> str:
        """Unique per-instance worker claim identifier used for lease fencing."""
        return self._claim_id

    @property
    def lease_seconds(self) -> float:
        """Visibility lease duration in seconds derived from worker settings."""
        return self._lease_seconds

    @property
    def store(self) -> AsyncQueueStore:
        """Underlying AsyncQueueStore."""
        return self._store

    @property
    def notification_source(self) -> AsyncNotificationSource | None:
        """Bound AsyncNotificationSource if configured."""
        return self._notification_source

    @property
    def terminal_ttl(self) -> timedelta | None:
        """Terminal retention duration."""
        return self._terminal_ttl

    @property
    def capabilities(self) -> QueueBackendCapabilities:
        """Supported backend features."""
        return QueueBackendCapabilities(
            supports_worker_wakeups=self._notification_source is not None,
            supports_completion_events=False,
            supports_maintenance=True,
        )

    async def enqueue(
        self,
        task_name: str,
        *,
        args: tuple[Any, ...] = (),
        kwargs: dict[str, Any] | None = None,
        queue: str = "default",
        priority: int = 0,
        max_retries: int = 0,
        scheduled_at: datetime | None = None,
        expires_at: datetime | None = None,
        key: str | None = None,
        execution_backend: str = "local",
        execution_profile: str | None = None,
        metadata: dict[str, Any] | None = None,
        id: UUID | None = None,
    ) -> QueuedTaskRecord:
        """Persist a single queued task into the backing store."""
        record, entry = _build_record_and_entry(
            task_name,
            args=args,
            kwargs=kwargs,
            queue=queue,
            priority=priority,
            max_retries=max_retries,
            scheduled_at=scheduled_at,
            expires_at=expires_at,
            key=key,
            execution_backend=execution_backend,
            execution_profile=execution_profile,
            metadata=metadata,
            record_id=id,
        )
        await self._store.enqueue(entry)
        if self._notification_source is not None:
            await self._notification_source.publish("vertebra_queue_wakeup", queue)
        return record

    async def enqueue_many(self, requests: "Sequence[TaskRequest]") -> list[QueuedTaskRecord]:
        """Bulk-enqueue task requests into the backing store."""
        if not requests:
            return []
        now = utc_now()
        records: list[QueuedTaskRecord] = []
        entries: list[QueueEntry] = []
        for req in requests:
            record, entry = _build_record_and_entry(
                req.task_name,
                args=req.args,
                kwargs=req.kwargs,
                queue=req.queue,
                priority=req.priority,
                max_retries=req.max_retries,
                scheduled_at=req.scheduled_at,
                expires_at=req.expires_at,
                key=req.key,
                execution_backend=req.execution_backend,
                execution_profile=req.execution_profile,
                metadata=req.metadata,
                now=now,
            )
            records.append(record)
            entries.append(entry)
        await self._store.enqueue_many(entries)
        if self._notification_source is not None:
            for queue_name in dict.fromkeys(r.queue for r in records):
                await self._notification_source.publish("vertebra_queue_wakeup", queue_name)
        self._record_enqueue_batch(len(requests))
        return records

    async def assign_worker(
        self,
        task_id: UUID,
        *,
        worker_id: str,
        expected_retry_count: int,
    ) -> QueuedTaskRecord | None:
        """Persist the active worker owner on a fenced running task attempt."""
        target_id = str(task_id)
        expected_attempt = expected_retry_count + 1
        if not await self._store.assign_worker(target_id, worker_id=worker_id, attempt=expected_attempt):
            return None
        self._remember_claim(
            target_id,
            worker_id,
            expected_attempt,
            current_time_ms() + int(self._lease_seconds * 1000),
        )
        entry = await self._store.get_entry(target_id)
        if entry is None:
            return None
        record = _entry_to_record(entry, store_status="claimed")
        if record.worker_id is None:
            record.worker_id = worker_id
        return record

    async def claim_many(
        self,
        *,
        limit: int,
        queues: tuple[str, ...] = (),
        execution_backend: str | None = None,
        queue_limits: "Mapping[str, int] | None" = None,
    ) -> list[QueuedTaskRecord]:
        """Claim ready tasks across specified queues or all queues when empty."""
        _ = execution_backend
        if limit <= 0:
            return []
        if queues:
            target_queues = queues
        else:
            ready = await self._store.list_entries(queue=None, status="ready", limit=max(limit * 10, 100))
            target_queues = tuple(dict.fromkeys(entry.queue for entry in ready))
        if queue_limits is not None:
            target_queues = tuple(q for q in target_queues if queue_limits.get(q, 1) > 0)
        if not target_queues:
            return []
        entries = await self._store.claim(
            queues=target_queues, limit=limit, worker_id=self._claim_id, lease_seconds=self._lease_seconds
        )
        for entry in entries:
            self._remember_claim(
                entry.job_id,
                entry.worker_id or self._claim_id,
                entry.attempt,
                entry.lease_until_ms or (current_time_ms() + int(self._lease_seconds * 1000)),
            )
        return [_entry_to_record(e, store_status="claimed") for e in entries]

    async def claim_task(
        self,
        task_id: UUID,
        *,
        expected_retry_count: int | None = None,
        expected_execution_ref: str | None = None,
    ) -> QueuedTaskRecord | None:
        """Claim a due task directly or release unrelated jobs from a batch claim."""
        target_id = str(task_id)
        expected_attempt = expected_retry_count + 1 if expected_retry_count is not None else None
        existing: QueueEntry | None = None
        if expected_execution_ref is not None:
            existing = await self._store.get_entry(target_id)
            if existing is None or (expected_attempt is not None and existing.attempt != expected_attempt):
                return None
            existing_status = await self._get_entry_status(target_id)
            if _entry_to_record(existing, store_status=existing_status).execution_ref != expected_execution_ref:
                return None
        if isinstance(self._store, _ClaimJobStore):
            claimed_entry = await self._store.claim_job(
                target_id,
                worker_id=self._claim_id,
                lease_seconds=self._lease_seconds,
                expected_attempt=expected_attempt,
            )
            if claimed_entry is None:
                return None
            self._remember_claim(
                claimed_entry.job_id,
                claimed_entry.worker_id or self._claim_id,
                claimed_entry.attempt,
                claimed_entry.lease_until_ms or (current_time_ms() + int(self._lease_seconds * 1000)),
            )
            return _entry_to_record(claimed_entry, store_status="claimed")

        if not isinstance(self._store, AsyncQueueReleaseCapable):
            msg = "Targeted claims require a queue store with claim_job() or release() to preserve unrelated jobs"
            raise ImproperConfigurationError(msg)

        if existing is None:
            existing = await self._store.get_entry(target_id)
        if existing is None or (expected_attempt is not None and existing.attempt != expected_attempt):
            return None
        if existing.scheduled_at_ms is not None and existing.scheduled_at_ms > current_time_ms():
            return None
        ready = await self._store.list_entries(existing.queue, status="ready", limit=100)
        target_idx = next((idx for idx, item in enumerate(ready) if item.job_id == target_id), None)
        if target_idx is None:
            return None
        claimed_batch = await self._store.claim(
            queues=(existing.queue,),
            limit=target_idx + 1,
            worker_id=self._claim_id,
            lease_seconds=self._lease_seconds,
        )
        matched: QueueEntry | None = None
        for entry in claimed_batch:
            if entry.job_id == target_id and (expected_attempt is None or entry.attempt == expected_attempt):
                matched = entry
            else:
                await self._store.release(entry.job_id, attempt=entry.attempt, worker_id=self._claim_id)
        if matched is None:
            return None
        self._remember_claim(
            matched.job_id,
            matched.worker_id or self._claim_id,
            matched.attempt,
            matched.lease_until_ms or (current_time_ms() + int(self._lease_seconds * 1000)),
        )
        return _entry_to_record(matched, store_status="claimed")

    async def claim_next(
        self,
        *,
        queues: tuple[str, ...] = (),
        execution_backend: str | None = None,
    ) -> QueuedTaskRecord | None:
        """Claim the next ready task in queue."""
        claimed = await self.claim_many(limit=1, queues=queues, execution_backend=execution_backend)
        return claimed[0] if claimed else None

    async def complete_task(
        self,
        task_id: UUID,
        *,
        result: Any = None,
        expected_retry_count: int | None = None,
        expected_execution_ref: str | None = None,
    ) -> QueuedTaskRecord | None:
        """Acknowledge a completed task with attempt and execution reference fencing."""
        target_id = str(task_id)
        if expected_execution_ref is not None:
            existing = await self._store.get_entry(target_id)
            if existing is None:
                return None
            existing_status = await self._get_entry_status(target_id)
            existing_record = _entry_to_record(existing, store_status=existing_status)
            if existing_record.status != "running" or existing_record.execution_ref != expected_execution_ref:
                return None
        attempt = await self._resolve_attempt(target_id, expected_retry_count)
        if attempt is None or not await self._store.ack(target_id, attempt=attempt):
            return None
        self._claimed_state.pop(target_id, None)
        entry = await self._store.get_entry(target_id)
        if entry is None:
            return None
        record = _entry_to_record(entry, store_status="completed")
        if record.result is None and result is not None:
            record.result = result
        return record

    async def fail_task(
        self,
        task_id: UUID,
        error: str,
        *,
        retry: bool = True,
        expected_retry_count: int | None = None,
        retry_at: datetime | None = None,
        queued_at: datetime | None = None,
        expected_execution_ref: str | None = None,
        expected_status: Literal["running", "unclaimed"] = "running",
        clear_execution_ref: bool = False,
    ) -> QueuedTaskRecord | None:
        """Record a failed task execution and schedule retry or immediate dead-lettering."""
        _ = queued_at
        target_id = str(task_id)
        existing: QueueEntry | None = None
        existing_record: QueuedTaskRecord | None = None
        if expected_status == "unclaimed" or expected_execution_ref is not None or clear_execution_ref:
            existing = await self._store.get_entry(target_id)
            if existing is None:
                return None
            existing_status = await self._get_entry_status(target_id)
            existing_record = _entry_to_record(existing, store_status=existing_status)
            if expected_status == "unclaimed":
                if existing_record.status not in {"pending", "scheduled"}:
                    return None
            elif expected_execution_ref is not None and existing_record.status != "running":
                return None
            if expected_execution_ref is not None and existing_record.execution_ref != expected_execution_ref:
                return None
        if expected_retry_count is not None:
            attempt: int | None = expected_retry_count + 1
            if existing is not None and existing.attempt != attempt:
                return None
        else:
            attempt = existing.attempt if existing is not None else await self._resolve_attempt(target_id, None)
        if attempt is None:
            return None
        if (
            clear_execution_ref
            and retry
            and existing is not None
            and existing_record is not None
            and existing_record.status == "running"
            and existing_record.execution_ref is not None
            and existing.attempt < existing.max_attempts
        ):
            if isinstance(self._store, AsyncQueuePayloadCapable):
                if not await self._clear_entry_execution_ref(existing, existing_record):
                    return None
            else:
                self._warn_missing_payload_cas()
        if not retry:
            delay_s: float | None = None
        elif retry_at is not None:
            delay_s = max(0.0, (ensure_utc(retry_at) - utc_now()).total_seconds())
        else:
            delay_s = 0.0
        nacked = await self._store.nack(
            target_id, attempt=attempt, error=str(error or "Task execution failed"), retry_delay_s=delay_s
        )
        if not nacked:
            return None
        self._claimed_state.pop(target_id, None)
        return await self.get_task(task_id)

    async def touch_heartbeats(
        self,
        touches: "Sequence[HeartbeatTouch]",
        *,
        worker_id: str | None = None,
    ) -> HeartbeatTouchResult:
        """Extend visibility leases and heartbeat timestamps with one batched renewal per worker."""
        if not touches:
            return HeartbeatTouchResult()
        now_ms = current_time_ms()
        touched_ids: set[UUID] = set()
        missed_ids: set[UUID] = set()
        by_worker: dict[str, list[HeartbeatTouch]] = {}
        id_by_str: dict[str, UUID] = {}
        for touch in sorted(touches, key=lambda item: str(item.task_id)):
            target_id = str(touch.task_id)
            id_by_str[target_id] = touch.task_id
            known = self._claimed_state.get(target_id)
            if known is not None:
                known_owner, known_attempt, _ = known
                if touch.expected_retry_count is not None and known_attempt != touch.expected_retry_count + 1:
                    missed_ids.add(touch.task_id)
                    continue
                owner = worker_id or known_owner
                if touch.expected_retry_count is not None and owner != self._claim_id:
                    entry = await self._store.get_entry(target_id)
                    if entry is None or entry.attempt != touch.expected_retry_count + 1:
                        self._claimed_state.pop(target_id, None)
                        missed_ids.add(touch.task_id)
                        continue
                    if worker_id is None and entry.worker_id:
                        owner = entry.worker_id
            elif touch.expected_retry_count is not None or worker_id is None:
                entry = await self._store.get_entry(target_id)
                if entry is None:
                    missed_ids.add(touch.task_id)
                    continue
                if touch.expected_retry_count is not None and entry.attempt != touch.expected_retry_count + 1:
                    missed_ids.add(touch.task_id)
                    continue
                owner = worker_id or entry.worker_id or self._claim_id
            else:
                owner = worker_id
            by_worker.setdefault(owner, []).append(touch)

        renew_fn: Any = getattr(self._store, "renew_claims", None)
        renewed_lease_ms = now_ms + int(self._lease_seconds * 1000)
        for owner in sorted(by_worker):
            job_ids = sorted(dict.fromkeys(str(item.task_id) for item in by_worker[owner]))
            if callable(renew_fn):
                renewal: Any = await cast("Any", renew_fn)(job_ids, worker_id=owner, lease_seconds=self._lease_seconds)
                confirmed: set[str] = set(getattr(renewal, "touched_job_ids", ()))
                locked: set[str] = set(getattr(renewal, "locked_job_ids", ()))
                missed: set[str] = set(getattr(renewal, "missed_job_ids", ()))
                for jid in job_ids:
                    uid = id_by_str[jid]
                    if jid in confirmed or jid in locked:
                        existing_claim = self._claimed_state.get(jid)
                        if existing_claim is not None:
                            self._claimed_state[jid] = (existing_claim[0], existing_claim[1], renewed_lease_ms)
                        touched_ids.add(uid)
                    elif jid in missed or jid not in confirmed:
                        self._claimed_state.pop(jid, None)
                        missed_ids.add(uid)
                confirmed_sorted = sorted(jid for jid in job_ids if jid in confirmed)
                if confirmed_sorted:
                    await self._store.touch_heartbeats(confirmed_sorted, heartbeat_at_ms=now_ms)
            else:
                hb_count = int(await self._store.heartbeat(job_ids, worker_id=owner, lease_seconds=self._lease_seconds))
                if hb_count <= 0:
                    for jid in job_ids:
                        self._claimed_state.pop(jid, None)
                        missed_ids.add(id_by_str[jid])
                elif hb_count >= len(job_ids):
                    await self._store.touch_heartbeats(job_ids, heartbeat_at_ms=now_ms)
                    for jid in job_ids:
                        touched_ids.add(id_by_str[jid])
                else:
                    for jid in job_ids:
                        single = int(
                            await self._store.heartbeat((jid,), worker_id=owner, lease_seconds=self._lease_seconds)
                        )
                        if single > 0:
                            await self._store.touch_heartbeats((jid,), heartbeat_at_ms=now_ms)
                            touched_ids.add(id_by_str[jid])
                        else:
                            self._claimed_state.pop(jid, None)
                            missed_ids.add(id_by_str[jid])
        return HeartbeatTouchResult(touched_task_ids=touched_ids, missed_task_ids=missed_ids)

    async def null_heartbeats(
        self,
        task_ids: "Sequence[UUID]",
        *,
        expected_retry_count: int | None = None,
    ) -> None:
        """Clear heartbeat timestamps for task IDs in sorted order."""
        if not task_ids:
            return
        ordered_ids = sorted(dict.fromkeys(str(tid) for tid in task_ids))
        if expected_retry_count is None:
            await self._store.null_heartbeats(ordered_ids)
            return
        expected_attempt = expected_retry_count + 1
        matching_ids: list[str] = []
        for target_id in ordered_ids:
            entry = await self._store.get_entry(target_id)
            if entry is not None and entry.attempt == expected_attempt:
                matching_ids.append(entry.job_id)
        if matching_ids:
            await self._store.null_heartbeats(sorted(matching_ids))

    async def requeue_stale_running(
        self,
        *,
        stale_after: timedelta = timedelta(seconds=300),
        limit: int | None = None,
    ) -> StaleTaskRecoveryResult:
        """Recover running tasks whose lease expired or whose heartbeat is older than stale_after."""
        if limit is not None and limit <= 0:
            return StaleTaskRecoveryResult()
        now_ms = current_time_ms()
        cutoff_ms = now_ms - int(stale_after.total_seconds() * 1000)
        fetch_limit = max(limit * 10, 1000) if limit is not None else 1000
        claimed_entries = await self._list_all_store_entries(None, store_status="claimed", initial_limit=fetch_limit)
        stale_entries = [
            entry
            for entry in claimed_entries
            if entry.lease_until_ms <= now_ms
            or (entry.heartbeat_at_ms is not None and entry.heartbeat_at_ms < cutoff_ms)
        ]
        stale_entries.sort(key=lambda entry: (entry.heartbeat_at_ms or 0, entry.lease_until_ms, entry.job_id))
        targets = stale_entries[:limit] if limit is not None else stale_entries
        result = StaleTaskRecoveryResult()
        has_payload_cas = isinstance(self._store, AsyncQueuePayloadCapable)
        for entry in targets:
            rec = _entry_to_record(entry, store_status="claimed")
            requeue_on_stale = rec.metadata.get("requeue_on_stale", True) is not False
            if not requeue_on_stale or entry.attempt >= entry.max_attempts:
                if await self._store.nack(
                    entry.job_id,
                    attempt=entry.attempt,
                    error="Task heartbeat became stale",
                    retry_delay_s=None,
                    worker_id=entry.worker_id,
                ):
                    self._claimed_state.pop(entry.job_id, None)
                    result.failed += 1
                    result.failed_task_ids.append(UUID(entry.job_id))
                    if not requeue_on_stale:
                        result.handler_needed += 1
                        result.handler_needed_task_ids.append(UUID(entry.job_id))
                else:
                    result.skipped += 1
                continue
            if rec.execution_ref is not None:
                if has_payload_cas:
                    if not await self._clear_entry_execution_ref(entry, rec):
                        result.skipped += 1
                        continue
                else:
                    self._warn_missing_payload_cas()
            if await self._store.nack(
                entry.job_id,
                attempt=entry.attempt,
                error="Task heartbeat became stale",
                retry_delay_s=0.0,
                worker_id=entry.worker_id,
            ):
                self._claimed_state.pop(entry.job_id, None)
                result.requeued += 1
                result.requeued_task_ids.append(UUID(entry.job_id))
                if self._notification_source is not None:
                    await self._notification_source.publish("vertebra_queue_wakeup", entry.queue)
            else:
                result.skipped += 1
        return result

    async def expire_overdue(self, *, limit: int | None = None) -> list[QueuedTaskRecord]:
        """Transition overdue pending or scheduled records to expired."""
        now_ms = current_time_ms()
        ready_entries = await self._store.list_entries(queue=None, status="ready", limit=max(limit or 1000, 1000))
        overdue = sorted(
            (e for e in ready_entries if e.expires_at_ms is not None and e.expires_at_ms <= now_ms),
            key=lambda e: (e.expires_at_ms or 0, e.job_id),
        )
        if await self._store.expire_overdue(now_ms=now_ms, limit=limit) <= 0:
            return []
        expired_records: list[QueuedTaskRecord] = []
        for candidate in overdue:
            if limit is not None and len(expired_records) >= limit:
                break
            updated = await self._store.get_entry(candidate.job_id)
            if updated is None:
                continue
            updated_status = await self._get_entry_status(candidate.job_id)
            if updated_status == "expired" or (updated_status is None and updated.completed_at_ms is not None):
                expired_records.append(_entry_to_record(updated, store_status="expired"))
        return expired_records

    async def cleanup_terminal(self, before: datetime, *, limit: int | None = None) -> int:
        """Clean up terminal queue records older than before."""
        return await self._store.cleanup_terminal(before_ms=dt_to_ms(before) or 0, limit=limit)

    async def get_task(self, task_id: UUID) -> QueuedTaskRecord | None:
        """Retrieve a task record by UUID."""
        target_id = str(task_id)
        entry = await self._store.get_entry(target_id)
        if entry is None:
            return None
        store_status = await self._get_entry_status(target_id)
        if store_status is None:
            completed = await self._store.list_entries(entry.queue, status="completed", limit=100)
            if any(item.job_id == target_id for item in completed):
                store_status = "completed"
        return _entry_to_record(entry, store_status=store_status)

    async def get_tasks(self, task_ids: "Sequence[UUID]") -> list[QueuedTaskRecord]:
        """Retrieve multiple task records by UUID."""
        records: list[QueuedTaskRecord] = []
        for tid in task_ids:
            rec = await self.get_task(tid)
            if rec is not None:
                records.append(rec)
        return records

    async def get_task_by_key(self, key: str) -> QueuedTaskRecord | None:
        """Retrieve a task record by idempotency key across all queues."""
        entry = await self._store.get_entry_by_key(key, queue=None)
        if entry is None:
            entries = await self._store.list_entries(queue=None, status="ready", limit=1000)
            entry = next(
                (i for i in entries if i.headers.get("key") == key or i.headers.get("idempotency_key") == key),
                None,
            )
        if entry is None:
            return None
        return _entry_to_record(entry, store_status=await self._get_entry_status(entry.job_id))

    async def list_tasks(
        self,
        *,
        status: "TaskStatus | Sequence[TaskStatus] | None" = None,
        queue: str | None = None,
        task_name: str | None = None,
        key: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> TaskListPage:
        """Return a paginated slice of task records ordered newest first."""
        statuses, resolved_limit, resolved_offset = normalize_task_list_query(status=status, limit=limit, offset=offset)
        if statuses == ():
            return TaskListPage(items=[], limit=resolved_limit, offset=resolved_offset, total=0)
        status_set = set(statuses) if statuses is not None else None
        store_statuses = (
            tuple(
                dict.fromkeys(
                    store_status for item in statuses for store_status in _TASK_STATUS_TO_STORE_STATUSES[item]
                )
            )
            if statuses is not None
            else _STORE_STATUS_ORDER
        )
        initial_limit = max(resolved_offset + resolved_limit, 1000)
        matched: list[QueuedTaskRecord] = []
        seen_ids: set[UUID] = set()
        for store_status in store_statuses:
            entries = await self._list_all_store_entries(queue, store_status=store_status, initial_limit=initial_limit)
            for entry in entries:
                record = _entry_to_record(entry, store_status=store_status)
                if record.id not in seen_ids and record_matches_filters(
                    record, statuses=status_set, queue=queue, task_name=task_name, key=key
                ):
                    seen_ids.add(record.id)
                    matched.append(record)
        return paginate_task_records(matched, limit=resolved_limit, offset=resolved_offset)

    async def cancel_task(
        self,
        task_id: UUID,
        *,
        include_running: bool = False,
        expected_retry_count: int | None = None,
        expected_execution_ref: str | None = None,
    ) -> bool:
        """Cancel a pending, scheduled, or optionally running task."""
        target_id = str(task_id)
        if not include_running or expected_retry_count is not None or expected_execution_ref is not None:
            entry = await self._store.get_entry(target_id)
            if entry is None or (expected_retry_count is not None and entry.attempt != expected_retry_count + 1):
                return False
            store_status = await self._get_entry_status(target_id)
            if (
                expected_execution_ref is not None
                and _entry_to_record(entry, store_status=store_status).execution_ref != expected_execution_ref
            ):
                return False
            if not include_running and (
                (store_status is not None and _is_running_status(store_status))
                or (store_status is None and entry.lease_until_ms > current_time_ms())
            ):
                return False
        cancelled = await self._store.cancel(target_id)
        if cancelled:
            self._claimed_state.pop(target_id, None)
        return cancelled

    async def interrupt_task(
        self,
        task_id: UUID,
        *,
        expected_retry_count: int,
        worker_id: str,
        queued_at: datetime,
    ) -> QueuedTaskRecord | None:
        """Interrupt a fenced running task attempt and return the updated record."""
        target_id = str(task_id)
        entry = await self._store.get_entry(target_id)
        if entry is None or entry.attempt != expected_retry_count + 1 or entry.worker_id != worker_id:
            return None
        store_status = await self._get_entry_status(target_id)
        if (store_status is not None and not _is_running_status(store_status)) or (
            store_status is None and entry.lease_until_ms <= current_time_ms()
        ):
            return None
        if not await self._store.interrupt_task(target_id):
            return None
        self._claimed_state.pop(target_id, None)
        updated = await self._store.get_entry(target_id)
        if updated is None:
            return None
        record = _entry_to_record(updated, store_status=await self._get_entry_status(target_id))
        record.queued_at = ensure_utc(queued_at)
        return record

    async def cancel_tasks(
        self,
        *,
        task_name: str | None = None,
        queue: str | None = None,
        kwargs: "Mapping[str, Any] | None" = None,
        metadata: "Mapping[str, Any] | None" = None,
        include_running: bool = False,
    ) -> int:
        """Cancel multiple pending, scheduled, or optionally running tasks."""
        statuses = ("ready", "scheduled", "claimed") if include_running else ("ready", "scheduled")
        entries: list[QueueEntry] = []
        seen_ids: set[str] = set()
        for store_status in statuses:
            for entry in await self._list_all_store_entries(queue, store_status=store_status, initial_limit=1000):
                if entry.job_id not in seen_ids:
                    seen_ids.add(entry.job_id)
                    entries.append(entry)
        cancelled = 0
        for entry in entries:
            record = _entry_to_record(entry)
            if record_matches_filters(
                record, task_name=task_name, queue=queue, kwargs=kwargs, metadata=metadata
            ) and await self._store.cancel(entry.job_id):
                self._claimed_state.pop(entry.job_id, None)
                cancelled += 1
        return cancelled

    async def list_pending(
        self,
        *,
        limit: int = 1,
        queue: str | None = None,
        execution_backend: str | None = None,
    ) -> list[QueuedTaskRecord]:
        """List due ready pending tasks across queues or a single queue."""
        if limit <= 0:
            return []
        entries = await self._store.list_entries(queue, status="ready", limit=max(limit * 10, 100))
        return filter_due_pending_records(
            (_entry_to_record(entry, store_status="ready") for entry in entries),
            queue=queue,
            execution_backend=execution_backend,
            limit=limit,
        )

    async def list_completed_by_task(
        self,
        task_name: str,
        *,
        since: datetime | None = None,
        limit: int = 10,
    ) -> list[QueuedTaskRecord]:
        """List completed tasks matching task_name across all queues."""
        if limit <= 0:
            return []
        entries = await self._store.list_entries(queue=None, status="completed", limit=max(limit * 10, 1000))
        return filter_completed_by_task(
            (_entry_to_record(entry, store_status="completed") for entry in entries),
            task_name,
            since=since,
            limit=limit,
        )

    async def list_dispatch_repair_candidates(
        self,
        execution_backend: str,
        *,
        limit: int,
    ) -> DispatchRepairCandidates:
        """Select and mark a bounded, fair page of pending external deliveries."""
        if limit < 0:
            raise QueueConfigurationError("Dispatch repair limit must be non-negative.")
        if limit == 0:
            return DispatchRepairCandidates()
        now = utc_now()
        fetch_limit = max(limit * 10, 1000)
        candidates: list[tuple[QueueEntry, QueuedTaskRecord]] = []
        seen_ids: set[str] = set()
        for store_status in ("ready", "scheduled"):
            for entry in await self._list_all_store_entries(None, store_status=store_status, initial_limit=fetch_limit):
                if entry.job_id in seen_ids:
                    continue
                seen_ids.add(entry.job_id)
                record = _entry_to_record(entry, store_status=store_status)
                if is_dispatch_repair_candidate(record, execution_backend, now):
                    candidates.append((entry, record))
        candidates.sort(key=lambda item: dispatch_repair_sort_key(item[1]))
        payload_store = self._store if isinstance(self._store, AsyncQueuePayloadCapable) else None
        if payload_store is None:
            self._warn_missing_payload_cas()
        selected: list[QueuedTaskRecord] = []
        for entry, record in candidates[:limit]:
            if record.dispatch_checked_at is None or record.dispatch_checked_at < now:
                record.dispatch_checked_at = now
                if payload_store is not None:
                    new_payload = encode_json_bytes(
                        _apply_record_execution_fields(_entry_payload_dict(entry, record), record)
                    )
                    await payload_store.replace_payload(
                        entry.job_id,
                        attempt=entry.attempt,
                        expected=entry.payload,
                        payload=new_payload,
                        status_scope="unclaimed",
                    )
            selected.append(record)
        return cast(
            "DispatchRepairCandidates",
            lq_base().DispatchRepairCandidates(tuple(selected), len(selected), len(selected) == limit),
        )

    async def reserve_scheduled_execution_ref(
        self,
        task_id: UUID,
        execution_backend: str,
        execution_ref: str,
        *,
        expected_retry_count: int,
        expected_execution_ref: str | None,
    ) -> QueuedTaskRecord | None:
        """Atomically reserve an unexpired pending or scheduled attempt for external dispatch."""
        return await self._cas_payload_record(
            task_id,
            lambda record: mutate_scheduled_execution_ref(
                record,
                execution_backend,
                execution_ref,
                expected_retry_count=expected_retry_count,
                expected_execution_ref=expected_execution_ref,
            ),
            status_scope="unclaimed",
        )

    async def reserve_external_dispatch(
        self,
        task_id: UUID,
        execution_backend: str,
        reservation_ref: str,
        *,
        execution_profile: str | None = None,
        expected_retry_count: int | None = None,
    ) -> QueuedTaskRecord | None:
        """Reserve a due pending or scheduled task for external execution dispatch."""
        if not isinstance(self._store, AsyncQueuePayloadCapable):
            self._warn_missing_payload_cas()
            return None
        target_id = str(task_id)
        entry = await self._store.get_entry(target_id)
        if entry is None:
            return None
        store_status = await self._get_entry_status(target_id)
        record = _entry_to_record(entry, store_status=store_status)
        now = utc_now()
        if (
            record.status not in {"pending", "scheduled"}
            or not record.is_due
            or record.execution_ref is not None
            or (expected_retry_count is not None and record.retry_count != expected_retry_count)
        ):
            return None
        if record.expires_at is not None and record.expires_at <= now:
            await self._store.expire_overdue(now_ms=current_time_ms(), limit=None)
            return None
        set_execution_fields(record, execution_backend, execution_profile, reservation_ref)
        new_payload = encode_json_bytes(_apply_record_execution_fields(_entry_payload_dict(entry, record), record))
        updated = await self._store.replace_payload(
            target_id,
            attempt=entry.attempt,
            expected=entry.payload,
            payload=new_payload,
            status_scope="unclaimed",
        )
        return record if updated else None

    async def clear_execution_ref(
        self,
        task_id: UUID,
        expected_retry_count: int,
        expected_execution_ref: str,
    ) -> QueuedTaskRecord | None:
        """Clear a fenced execution_ref on a pending or scheduled task and wake dispatchers."""
        return await self._cas_payload_record(
            task_id,
            lambda record: mutate_fenced_execution_ref(record, expected_retry_count, expected_execution_ref, None),
            status_scope="unclaimed",
            notify=True,
        )

    async def replace_execution_ref(
        self,
        task_id: UUID,
        expected_retry_count: int,
        expected_execution_ref: str,
        execution_ref: str,
    ) -> QueuedTaskRecord | None:
        """Atomically rotate a fenced execution_ref on a pending or scheduled task."""
        return await self._cas_payload_record(
            task_id,
            lambda record: mutate_fenced_execution_ref(
                record, expected_retry_count, expected_execution_ref, execution_ref
            ),
            status_scope="unclaimed",
        )

    async def release_external_dispatch(
        self,
        task_id: UUID,
        reservation_ref: str,
        execution_backend: str,
        *,
        execution_profile: str | None = None,
    ) -> QueuedTaskRecord | None:
        """Release a provisional external-dispatch reservation back to the queue."""
        return await self._cas_payload_record(
            task_id,
            lambda record: mutate_release_external_dispatch(
                record, reservation_ref, execution_backend, execution_profile=execution_profile
            ),
            status_scope="unclaimed",
            notify=True,
        )

    async def finalize_external_dispatch(
        self,
        task_id: UUID,
        reservation_ref: str,
        execution_backend: str,
        execution_ref: str,
        *,
        execution_profile: str | None = None,
    ) -> QueuedTaskRecord | None:
        """Commit the concrete provider execution_ref for a dispatch reservation."""
        return await self._cas_payload_record(
            task_id,
            lambda record: mutate_finalize_external_dispatch(
                record, reservation_ref, execution_backend, execution_ref, execution_profile=execution_profile
            ),
            status_scope="unclaimed",
        )

    async def set_execution_ref(
        self,
        task_id: UUID,
        execution_backend: str,
        execution_ref: str,
        *,
        execution_profile: str | None = None,
    ) -> QueuedTaskRecord | None:
        """Persist an external execution reference on a queued task."""
        return await self._cas_payload_record(
            task_id,
            lambda record: set_execution_fields(record, execution_backend, execution_profile, execution_ref),
            max_attempts=4,
        )

    async def set_execution_backend(
        self,
        task_id: UUID,
        execution_backend: str,
        *,
        execution_profile: str | None = None,
    ) -> QueuedTaskRecord | None:
        """Update a task's execution backend and clear its execution_ref."""
        return await self._cas_payload_record(
            task_id,
            lambda record: set_execution_fields(record, execution_backend, execution_profile, None),
            max_attempts=4,
            notify=True,
        )

    async def list_running_external(self, *, limit: int | None = None) -> list[QueuedTaskRecord]:
        """List claimed tasks and pending or scheduled tasks carrying an external execution_ref."""
        fetch_limit = max(limit * 10, 1000) if limit is not None else 1000
        records: list[QueuedTaskRecord] = []
        seen_ids: set[UUID] = set()
        claimed_entries = await self._list_all_store_entries(None, store_status="claimed", initial_limit=fetch_limit)
        for entry in claimed_entries:
            rec = _entry_to_record(entry, store_status="claimed")
            if rec.id not in seen_ids:
                seen_ids.add(rec.id)
                records.append(rec)
        for store_status in ("ready", "scheduled"):
            unclaimed_entries = await self._list_all_store_entries(
                None, store_status=store_status, initial_limit=fetch_limit
            )
            for entry in unclaimed_entries:
                rec = _entry_to_record(entry, store_status=store_status)
                if rec.execution_ref is not None and rec.id not in seen_ids:
                    seen_ids.add(rec.id)
                    records.append(rec)
        return records[:limit] if limit is not None else records

    async def get_statistics(self, *, queue: str | None = None) -> QueueStatistics:
        """Return operational statistics for the specified queue or across all queues."""
        if isinstance(self._store, _StatisticsStore):
            counts = await self._store.get_statistics(queue)
            return QueueStatistics(
                pending=int(counts.get("ready", 0)),
                scheduled=int(counts.get("scheduled", 0)),
                running=int(counts.get("claimed", 0)),
                completed=int(counts.get("completed", 0)),
                failed=int(counts.get("dead_letter", 0)),
                cancelled=int(counts.get("cancelled", 0)),
                expired=int(counts.get("expired", 0)),
            )
        ready_entries = await self._list_all_store_entries(queue, store_status="ready", initial_limit=1000)
        scheduled_entries = await self._list_all_store_entries(queue, store_status="scheduled", initial_limit=1000)
        now_ms = current_time_ms()
        seen_unclaimed: set[str] = set()
        pending_count = 0
        scheduled_count = 0
        for entry in (*ready_entries, *scheduled_entries):
            if entry.job_id in seen_unclaimed:
                continue
            seen_unclaimed.add(entry.job_id)
            if entry.scheduled_at_ms is not None and entry.scheduled_at_ms > now_ms:
                scheduled_count += 1
            else:
                pending_count += 1
        return QueueStatistics(
            pending=pending_count,
            scheduled=scheduled_count,
            running=len(await self._list_all_store_entries(queue, store_status="claimed", initial_limit=1000)),
            completed=len(await self._list_all_store_entries(queue, store_status="completed", initial_limit=1000)),
            failed=len(await self._list_all_store_entries(queue, store_status="dead_letter", initial_limit=1000)),
            cancelled=len(await self._list_all_store_entries(queue, store_status="cancelled", initial_limit=1000)),
            expired=len(await self._list_all_store_entries(queue, store_status="expired", initial_limit=1000)),
        )

    async def reserve_identity(self, key: str, *, task_id: UUID, task_name: str) -> TaskReservation | None:
        """Atomically reserve a forever idempotency key."""
        existing = await self._store.reserve_identity(key, job_id=str(task_id), task_name=task_name, ttl_seconds=None)
        return _reservation_to_task_reservation(existing) if existing is not None else None

    async def has_identity(self, key: str) -> TaskReservation | None:
        """Check if a forever idempotency key is active."""
        reservation = await self._store.get_reservation(key)
        return _reservation_to_task_reservation(reservation) if reservation is not None else None

    async def reset_identity(self, key: str, *, expected_task_id: UUID | None = None) -> bool:
        """Release a forever idempotency key reservation."""
        return await self._store.reset_identity(
            key, expected_job_id=str(expected_task_id) if expected_task_id is not None else None
        )

    async def acquire_maintenance(self, name: str, token: str, *, ttl: timedelta) -> bool:
        """Acquire a distributed maintenance lease."""
        return await self._store.acquire_lease(f"maint:{name}", owner_id=token, ttl_seconds=ttl.total_seconds())

    async def release_maintenance(self, name: str, token: str) -> bool:
        """Release a held distributed maintenance lease."""
        return await self._store.release_lease(f"maint:{name}", owner_id=token)

    async def wait_for_wakeups(self, timeout: float | None = None) -> bool:
        """Wait for new task notifications from the notification source with timeout fallback."""
        effective_timeout = 0.1 if timeout is None else max(0.0, timeout)
        if self._notification_source is None:
            await asyncio.sleep(effective_timeout)
            return False
        if not self._wakeup_subscribed:
            await self._notification_source.subscribe(("vertebra_queue_wakeup",))
            self._wakeup_subscribed = True
        iterator = self._notification_source.listen().__aiter__()
        try:
            await asyncio.wait_for(iterator.__anext__(), timeout=effective_timeout)
        except (TimeoutError, StopAsyncIteration):
            return False
        else:
            return True
        finally:
            aclose_fn = getattr(iterator, "aclose", None)
            if callable(aclose_fn):
                with contextlib.suppress(Exception):
                    res = aclose_fn()
                    if _inspect.isawaitable(res):
                        await res

    async def time_until_next_due(self, *, queues: tuple[str, ...] = ()) -> float | None:
        """Return seconds until the next scheduled task is due, if known."""
        if queues:
            return await self._store.next_due_delay(queues)
        ready = await self._store.list_entries(queue=None, status="ready", limit=100)
        if not ready:
            return None
        return await self._store.next_due_delay(tuple(dict.fromkeys(entry.queue for entry in ready)))

    async def on_drain(self) -> None:
        """Optional drain lifecycle hook invoked when a worker enters lame-duck shutdown."""
        return

    async def close(self) -> None:
        """Close backing store resources."""
        self._claimed_state.clear()
        if hasattr(self._store, "aclose"):
            await self._store.aclose()
        elif isinstance(self._store, _SyncClosableStore):
            res = self._store.close()
            if _inspect.isawaitable(res):
                await res

    def _remember_claim(self, job_id: str, owner: str, attempt: int, lease_until_ms: int) -> None:
        if len(self._claimed_state) >= 4096:
            now_ms = current_time_ms()
            expired_ids = [jid for jid, state in self._claimed_state.items() if state[2] <= now_ms]
            for jid in expired_ids:
                self._claimed_state.pop(jid, None)
        self._claimed_state[job_id] = (owner, attempt, lease_until_ms)

    def _warn_missing_payload_cas(self) -> None:
        if not self._warned_no_payload_cas:
            self._warned_no_payload_cas = True
            _logger.warning(
                "Queue store %s does not implement AsyncQueuePayloadCapable.replace_payload; "
                "execution_ref and dispatch metadata updates cannot be persisted.",
                type(self._store).__name__,
            )

    async def _clear_entry_execution_ref(self, entry: QueueEntry, record: QueuedTaskRecord) -> bool:
        if not isinstance(self._store, AsyncQueuePayloadCapable):
            self._warn_missing_payload_cas()
            return False
        record.execution_ref = None
        new_payload = encode_json_bytes(_apply_record_execution_fields(_entry_payload_dict(entry, record), record))
        return await self._store.replace_payload(
            entry.job_id,
            attempt=entry.attempt,
            expected=entry.payload,
            payload=new_payload,
            status_scope="claimed",
        )

    async def _cas_payload_record(
        self,
        task_id: UUID,
        mutator: "Callable[[QueuedTaskRecord], bool]",
        *,
        status_scope: Literal["unfinished", "unclaimed", "claimed"] = "unfinished",
        max_attempts: int = 1,
        notify: bool = False,
    ) -> QueuedTaskRecord | None:
        if not isinstance(self._store, AsyncQueuePayloadCapable):
            self._warn_missing_payload_cas()
            return None
        target_id = str(task_id)
        for _ in range(max_attempts):
            entry = await self._store.get_entry(target_id)
            if entry is None:
                return None
            store_status = await self._get_entry_status(target_id)
            record = _entry_to_record(entry, store_status=store_status)
            if not mutator(record):
                return None
            new_payload = encode_json_bytes(_apply_record_execution_fields(_entry_payload_dict(entry, record), record))
            if await self._store.replace_payload(
                target_id,
                attempt=entry.attempt,
                expected=entry.payload,
                payload=new_payload,
                status_scope=status_scope,
            ):
                if (
                    notify
                    and self._notification_source is not None
                    and record.status in {"pending", "scheduled"}
                    and record.is_due
                ):
                    await self._notification_source.publish("vertebra_queue_wakeup", record.queue)
                return record
        return None

    async def _list_all_store_entries(
        self,
        queue: str | None,
        *,
        store_status: str,
        initial_limit: int,
    ) -> list[QueueEntry]:
        """Fetch all entries for a status bucket by doubling the fetch limit until exhausted."""
        fetch_limit = max(initial_limit, 1000)
        previous_count = -1
        while True:
            entries = await self._store.list_entries(queue, status=store_status, limit=fetch_limit)
            entry_count = len(entries)
            if entry_count < fetch_limit or entry_count <= previous_count:
                return entries
            previous_count = entry_count
            fetch_limit *= 2

    async def _resolve_attempt(self, job_id: str, expected_retry_count: int | None) -> int | None:
        if expected_retry_count is not None:
            return expected_retry_count + 1
        current = await self._store.get_entry(job_id)
        return current.attempt if current is not None else None

    async def _get_entry_status(self, job_id: str) -> str | None:
        if isinstance(self._store, _EntryStatusStore):
            return await self._store.get_entry_status(job_id)
        return None


class DITaskDependencyProvider:
    """TaskDependencyProvider entering DIContext scopes per task execution."""

    __slots__ = (
        "_app_di_context",
        "_di_lock",
        "_di_registry",
        "_owned_app_di_contexts",
        "_task_registry",
        "_task_registry_state",
    )

    def __init__(self, di_registry: DIRegistry, *, app_di_context: DIContext | None = None) -> None:
        """Initialize with a DIRegistry and optional parent app-scoped DIContext."""
        self._di_registry: DIRegistry = di_registry
        self._app_di_context: DIContext | None = app_di_context
        self._di_lock: threading.Lock = threading.Lock()
        self._task_registry: DIRegistry | None = None
        self._task_registry_state: tuple[int, bool] | None = None
        self._owned_app_di_contexts: dict[DIRegistry, DIContext] = {}

    @property
    def di_registry(self) -> DIRegistry:
        """Configured DIRegistry."""
        return self._di_registry

    @property
    def app_di_context(self) -> DIContext | None:
        """Externally supplied app-scoped DIContext, if any."""
        return self._app_di_context

    def dependency_parameter_names(self, task: Any) -> frozenset[str]:
        """Return parameter names resolved by this DI provider for a queue task."""
        return frozenset(
            binding.name for binding in _inspect_task_dependency_bindings(task, di_plugins=self._di_registry.di_plugins)
        )

    async def open(self) -> None:
        """Prepare the frozen task registry and lazily initialize an owned app DIContext if needed."""
        task_registry = self._get_task_registry()
        if self._app_di_context is None and "app" in task_registry.scopes:
            self._get_or_create_owned_app_context(task_registry)

    async def close(self) -> None:
        """Close any provider-owned app-scoped DIContext instances in LIFO order."""
        with self._di_lock:
            owned_contexts = list(self._owned_app_di_contexts.values())
            self._owned_app_di_contexts.clear()
        first_exc: BaseException | None = None
        for ctx in reversed(owned_contexts):
            try:
                await ctx.aclose()
            except BaseException as exc:
                _logger.debug("DITaskDependencyProvider context close raised exception", exc_info=True)
                if first_exc is None:
                    first_exc = exc
        if first_exc is not None:
            raise first_exc

    async def __aenter__(self) -> "DITaskDependencyProvider":
        """Enter the provider lifecycle asynchronously."""
        await self.open()
        return self

    async def __aexit__(self, exc_type: Any, exc: BaseException | None, tb: Any) -> None:
        """Exit the provider lifecycle and close owned app-scoped DI contexts."""
        await self.close()

    @contextlib.asynccontextmanager
    async def __call__(self, task: Any, record: Any, context: Any) -> "AsyncGenerator[Mapping[str, Any]]":
        """Enter per-task request and handler DIContext scopes and resolve dependencies."""
        task_registry = self._get_task_registry()
        parent_app_ctx = self._app_di_context
        if parent_app_ctx is None and "app" in task_registry.scopes:
            parent_app_ctx = self._get_or_create_owned_app_context(task_registry)

        seed_values: dict[str, Any] = {"task": task, "record": record, "context": context}
        if hasattr(record, "id"):
            seed_values["task_id"] = str(record.id)
        request_seeds: dict[DependencyKey, Any] = {
            seed_key: seed_value
            for seed_key, seed_value in seed_values.items()
            if (provider := task_registry.providers.get(seed_key)) is not None
            and provider.is_seed
            and provider.scope == "request"
        }

        async with contextlib.AsyncExitStack() as stack:
            if "request" in task_registry.scopes:
                active_ctx = await stack.enter_async_context(
                    DIContext(
                        task_registry,
                        "request",
                        parent=parent_app_ctx,
                        seeds=request_seeds,
                        allow_lazy_seeds=True,
                    )
                )
                if "handler" in task_registry.scopes:
                    active_ctx = await stack.enter_async_context(
                        DIContext(task_registry, "handler", parent=active_ctx, allow_lazy_seeds=True)
                    )
            else:
                innermost_scope = task_registry.scopes[-1]
                if parent_app_ctx is not None and parent_app_ctx.scope == innermost_scope:
                    active_ctx = parent_app_ctx
                else:
                    active_ctx = await stack.enter_async_context(
                        DIContext(task_registry, innermost_scope, parent=parent_app_ctx, allow_lazy_seeds=True)
                    )
            yield await _resolve_task_dependencies(task, task_registry, active_ctx)

    def _get_task_registry(self) -> DIRegistry:
        """Return a cached frozen registry containing request-scope task seeds."""
        registry = self._di_registry
        if registry.is_frozen and all(seed_key in registry.providers for seed_key in _TASK_REQUEST_SEEDS):
            return registry
        state = (len(registry.providers), registry.is_frozen)
        with self._di_lock:
            if self._task_registry is not None and self._task_registry_state == state:
                return self._task_registry
            derived = registry.merge()
            if "request" in derived.scopes:
                for seed_key in _TASK_REQUEST_SEEDS:
                    if seed_key not in derived.providers:
                        derived.register_seed(seed_key, scope="request")
            derived.freeze()
            self._task_registry = derived
            self._task_registry_state = state
            return derived

    def _get_or_create_owned_app_context(self, task_registry: DIRegistry) -> DIContext:
        """Lazily create and cache a provider-owned app-scoped DIContext."""
        with self._di_lock:
            existing = self._owned_app_di_contexts.get(task_registry)
            if existing is not None:
                return existing
            created = DIContext(task_registry, "app", allow_lazy_seeds=True)
            created.__enter__()
            self._owned_app_di_contexts[task_registry] = created
            return created


@runtime_checkable
class _ClaimJobStore(Protocol):
    async def claim_job(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_seconds: float = 30.0,
        expected_attempt: int | None = None,
    ) -> QueueEntry | None: ...


@runtime_checkable
class _EntryStatusStore(Protocol):
    async def get_entry_status(self, job_id: str) -> str | None: ...


@runtime_checkable
class _StatisticsStore(Protocol):
    async def get_statistics(self, queue: str | None = None) -> dict[str, int]: ...


@runtime_checkable
class _SyncClosableStore(Protocol):
    def close(self) -> Any: ...


def _derive_lease_seconds(config: "QueueConfig | None") -> float:
    """Compute visibility lease duration in seconds from worker stale and heartbeat settings."""
    worker = config.worker if config is not None else None
    if worker is None:
        return 99.0
    if worker.stale_after is not None:
        raw = float(worker.stale_after)
    else:
        interval = float(worker.heartbeat_interval) * (1.0 + float(worker.heartbeat_jitter_fraction))
        raw = interval * (int(worker.heartbeat_miss_threshold) + 1)
    return max(30.0, raw)


def _apply_record_execution_fields(
    payload: "Mapping[str, Any]",
    record: QueuedTaskRecord,
) -> dict[str, Any]:
    """Return a copy of ``payload`` updated with execution routing and dispatch check fields from ``record``."""
    updated = dict(payload)
    updated["execution_backend"] = record.execution_backend
    updated["execution_profile"] = record.execution_profile
    if record.execution_ref is not None:
        updated["execution_ref"] = record.execution_ref
    else:
        updated.pop("execution_ref", None)
    if record.dispatch_checked_at is not None:
        updated["dispatch_checked_at"] = fmt_dt(record.dispatch_checked_at)
    else:
        updated.pop("dispatch_checked_at", None)
    return updated


def _entry_payload_dict(entry: QueueEntry, record: QueuedTaskRecord) -> dict[str, Any]:
    """Decode ``entry.payload`` as a dictionary, falling back to the serialized record fields."""
    decoded = decode_json(entry.payload) if entry.payload else None
    if isinstance(decoded, dict):
        return decoded
    return record_to_dict(record, full=False)


def _is_running_status(store_status: str) -> bool:
    return store_status.strip().lower() in {"claimed", "running"}


def _resolve_record_status(entry: QueueEntry, store_status: str | None = None) -> TaskStatus:
    """Derive litestar-queues TaskStatus from QueueEntry lease/schedule fields and optional store status."""
    now_ms = current_time_ms()
    if store_status is not None:
        mapped = _STORE_STATUS_MAP.get(store_status.strip().lower())
        if mapped is not None:
            return mapped
        return "scheduled" if entry.scheduled_at_ms is not None and entry.scheduled_at_ms > now_ms else "pending"
    if entry.completed_at_ms is not None:
        return "failed" if entry.error is not None else "completed"
    if entry.lease_until_ms > now_ms:
        return "running"
    return "scheduled" if entry.scheduled_at_ms is not None and entry.scheduled_at_ms > now_ms else "pending"


def _entry_to_record(entry: QueueEntry, *, store_status: str | None = None) -> QueuedTaskRecord:
    """Decode a QueueEntry into a QueuedTaskRecord using authoritative QueueEntry attempt and schedule state."""
    sched = ms_to_dt(entry.scheduled_at_ms)
    expires_at = ms_to_dt(entry.expires_at_ms)
    completed_at = ms_to_dt(entry.completed_at_ms)
    heartbeat_at = ms_to_dt(entry.heartbeat_at_ms)
    retry_count = max(0, entry.attempt - 1)
    max_retries = max(0, entry.max_attempts - 1)
    status = _resolve_record_status(entry, store_status)
    decoded_result = decode_queue_result(entry.result)
    data = decode_json(entry.payload) if entry.payload else None
    if isinstance(data, dict):
        created_at = parse_dt(data.get("created_at")) or utc_now()
        return QueuedTaskRecord(
            task_name=data.get("task_name", entry.task_name),
            id=UUID(data["id"]) if "id" in data else UUID(entry.job_id),
            args=tuple(data.get("args", ())),
            kwargs=dict(data.get("kwargs", {})),
            queue=data.get("queue", entry.queue),
            execution_backend=data.get("execution_backend", "local"),
            execution_profile=data.get("execution_profile"),
            execution_ref=data.get("execution_ref"),
            worker_id=entry.worker_id or data.get("worker_id"),
            status=status,
            priority=entry.priority if entry.priority != 0 else int(data.get("priority", 0)),
            max_retries=max_retries,
            retry_count=retry_count,
            scheduled_at=sched if sched is not None else parse_dt(data.get("scheduled_at")),
            expires_at=parse_dt(data.get("expires_at")) or expires_at,
            created_at=created_at,
            queued_at=parse_dt(data.get("queued_at")) or created_at,
            completed_at=completed_at if completed_at is not None else parse_dt(data.get("completed_at")),
            heartbeat_at=heartbeat_at,
            result=decoded_result if entry.result is not None else data.get("result"),
            error=entry.error if entry.error is not None else data.get("error"),
            key=data.get("key") or entry.headers.get("key"),
            metadata={**data.get("metadata", {}), **entry.metadata},
            dispatch_checked_at=parse_dt(data.get("dispatch_checked_at")),
        )
    return QueuedTaskRecord(
        task_name=entry.task_name,
        id=UUID(entry.job_id),
        queue=entry.queue,
        worker_id=entry.worker_id,
        status=status,
        priority=entry.priority,
        max_retries=max_retries,
        retry_count=retry_count,
        scheduled_at=sched,
        expires_at=expires_at,
        completed_at=completed_at,
        heartbeat_at=heartbeat_at,
        result=decoded_result,
        error=entry.error,
        key=entry.headers.get("key"),
        metadata=dict(entry.metadata),
    )


def _build_record_and_entry(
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
) -> tuple[QueuedTaskRecord, QueueEntry]:
    """Construct a QueuedTaskRecord and matching QueueEntry from enqueue arguments."""
    record = build_task_record(
        task_name,
        args=args,
        kwargs=kwargs,
        queue=queue,
        priority=priority,
        max_retries=max_retries,
        scheduled_at=scheduled_at,
        expires_at=expires_at,
        key=key,
        execution_backend=execution_backend,
        execution_profile=execution_profile,
        metadata=metadata,
        record_id=record_id,
        now=now,
        normalize_timestamps=True,
    )
    entry = QueueEntry(
        job_id=str(record.id),
        queue=queue,
        task_name=task_name,
        payload=encode_json_bytes(record_to_dict(record, full=False)),
        attempt=1,
        max_attempts=max_retries + 1,
        scheduled_at_ms=dt_to_ms(record.scheduled_at),
        headers={"key": key} if key is not None else {},
        priority=priority,
        expires_at_ms=dt_to_ms(record.expires_at),
        metadata=dict(record.metadata),
    )
    return record, entry


def _reservation_to_task_reservation(reservation: QueueReservation) -> TaskReservation:
    """Convert an AsyncQueueStore QueueReservation into a litestar-queues TaskReservation."""
    return TaskReservation(
        key=reservation.key,
        task_id=UUID(reservation.job_id),
        task_name=reservation.task_name,
        created_at=ms_to_dt(reservation.created_at_ms) or utc_now(),
    )


def _extract_task_callable(task: Any) -> Any:
    """Return the wrapped callable from a litestar-queues Task or mock task."""
    for attr in ("fn", "function", "callable"):
        candidate = getattr(task, attr, None)
        if candidate is not None:
            return candidate
    return None


def _inspect_task_dependency_bindings(
    task: Any,
    *,
    di_plugins: "Sequence[Any]",
) -> "tuple[DependencyBinding, ...]":
    """Inspect explicit Dependency-marked parameters for a task, rejecting positional-only ones."""
    fn = _extract_task_callable(task)
    if fn is None:
        return ()
    marked = tuple(
        binding
        for binding in inspect_callable_bindings(fn, di_plugins=di_plugins)
        if not binding.is_variadic and binding.marker is not None
    )
    if not marked:
        return ()
    try:
        signature = _inspect.signature(fn)
    except (TypeError, ValueError):
        signature = None
    if signature is not None:
        task_name = getattr(task, "name", getattr(fn, "__name__", repr(fn)))
        for binding in marked:
            param = signature.parameters.get(binding.name)
            if param is not None and param.kind is _inspect.Parameter.POSITIONAL_ONLY:
                msg = (
                    f"Task {task_name!r} parameter {binding.name!r} "
                    "cannot use a Dependency marker on a positional-only parameter"
                )
                raise DIRegistrationError(msg)
    return marked


async def _resolve_task_dependencies(
    task: Any,
    task_registry: DIRegistry,
    active_ctx: DIContext,
) -> dict[str, Any]:
    """Resolve explicit Dependency-marked parameters for a litestar-queues task callable."""
    bindings = _inspect_task_dependency_bindings(task, di_plugins=task_registry.di_plugins)
    if not bindings:
        return {}
    fn = _extract_task_callable(task)
    deps: dict[str, Any] = {}
    for binding in bindings:
        dep_key = binding.dependency_key
        if dep_key is None:
            if binding.has_default:
                continue
            task_name = getattr(task, "name", getattr(fn, "__name__", repr(fn)))
            msg = (
                f"Task {task_name!r} parameter {binding.name!r} "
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
        deps[binding.name] = await active_ctx.solve(dep_key)
    return deps


queue_backend("vertebra_store")(StoreQueueBackend)

__getattr__, __dir__ = lazy_exports(__name__, __all__, _SHARED_EXPORT_MAP)
