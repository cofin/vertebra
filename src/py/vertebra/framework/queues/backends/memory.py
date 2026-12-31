"""In-memory reference queue backend supporting visibility timeout, scheduling, leases, introspection, and DLQ."""

import collections
import threading
import time
import uuid
from collections.abc import Sequence
from typing import TYPE_CHECKING

import msgspec

from vertebra.db.driver.capabilities import QueueHeartbeatResult
from vertebra.framework.queues.backends.core import NackMixin
from vertebra.framework.queues.base import (
    TERMINAL_STATUSES,
    CronLease,
    DeadLetterEntry,
    QueueConfig,
    TaskEnvelope,
    TaskRecord,
    TaskResultRecord,
)

if TYPE_CHECKING:
    from vertebra.framework.queues.base import TaskLane

__all__ = ("MemoryQueueBackend",)


class MemoryQueueBackend(NackMixin):
    """In-memory reference QueueBackend implementation supporting visibility timeout, introspection, and DLQ."""

    __slots__ = (
        "_cancel_requested",
        "_config",
        "_dlq",
        "_idempotency_envelopes",
        "_idempotency_keys",
        "_identities",
        "_in_flight",
        "_in_flight_by_task_id",
        "_lanes",
        "_leases",
        "_lock",
        "_records",
        "_results",
        "_scheduled",
    )

    def __init__(self, config: QueueConfig | None = None) -> None:
        self._config = config or QueueConfig()
        self._lock = threading.Lock()
        self._lanes: dict[TaskLane, collections.deque[TaskEnvelope]] = {
            "cpu": collections.deque(),
            "io": collections.deque(),
            "agent": collections.deque(),
        }
        self._in_flight: dict[str, tuple[TaskEnvelope, float]] = {}
        self._in_flight_by_task_id: dict[str, str] = {}
        self._scheduled: list[TaskEnvelope] = []
        self._idempotency_keys: set[str] = set()
        self._idempotency_envelopes: dict[str, TaskEnvelope] = {}
        self._identities: dict[str, tuple[str, float | None]] = {}
        self._dlq: dict[str, DeadLetterEntry] = {}
        self._leases: dict[str, CronLease] = {}
        self._records: dict[str, TaskRecord] = {}
        self._results: dict[str, TaskResultRecord] = {}
        self._cancel_requested: set[str] = set()

    def enqueue_sync(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Synchronously enqueue an envelope into scheduled storage or active lane deque."""
        with self._lock:
            if envelope.idempotency_key and envelope.idempotency_key in self._idempotency_keys:
                return self._idempotency_envelopes.get(envelope.idempotency_key, envelope)
            stored_envelope = (
                msgspec.structs.replace(envelope, metadata=dict(envelope.metadata)) if envelope.metadata else envelope
            )
            if stored_envelope.idempotency_key:
                self._idempotency_keys.add(stored_envelope.idempotency_key)
                self._idempotency_envelopes[stored_envelope.idempotency_key] = stored_envelope

            now = time.time()
            is_scheduled = stored_envelope.scheduled_at is not None and stored_envelope.scheduled_at > now
            if is_scheduled:
                self._scheduled.append(stored_envelope)
                self._scheduled.sort(key=lambda env: env.scheduled_at or 0.0)
            else:
                lane = stored_envelope.lane if stored_envelope.lane in self._lanes else self._config.default_lane
                self._insert_lane_envelope(lane, stored_envelope)

            self._records[stored_envelope.task_id] = TaskRecord(
                task_id=stored_envelope.task_id,
                task_name=stored_envelope.task_name,
                status="scheduled" if is_scheduled else "ready",
                lane=stored_envelope.lane,
                queue=stored_envelope.queue,
                priority=stored_envelope.priority,
                attempt=stored_envelope.attempt,
                max_retries=stored_envelope.max_retries,
                enqueued_at=stored_envelope.enqueued_at or now,
                scheduled_at=stored_envelope.scheduled_at,
                expires_at=stored_envelope.expires_at,
                idempotency_key=stored_envelope.idempotency_key,
                envelope=stored_envelope,
                metadata=dict(stored_envelope.metadata),
            )
            return stored_envelope

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Enqueue an envelope into scheduled storage or active lane deque."""
        return self.enqueue_sync(envelope)

    async def dequeue(
        self,
        lanes: "Sequence[TaskLane]",
        *,
        batch_size: int = 1,
        timeout_seconds: float = 0.0,
    ) -> list[TaskEnvelope]:
        """Claim ready tasks across lanes, reclaiming visibility-timed-out unacked tasks first."""
        del timeout_seconds
        with self._lock:
            now = time.time()
            self._promote_scheduled_locked(now, 100)
            self._expire_overdue_sync(now)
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
                self._drop_in_flight_index_locked(env.task_id, handle)
                self._cancel_requested.discard(env.task_id)
                if env.expires_at is not None and env.expires_at <= now:
                    self._update_record(env.task_id, status="expired", completed_at=now, worker_id=None)
                    self._evict_idempotency_for(env)
                    continue
                if env.attempt >= env.max_retries:
                    dlq_id = uuid.uuid4().hex
                    entry = DeadLetterEntry(
                        dlq_id=dlq_id,
                        envelope=env,
                        error_type="VisibilityTimeoutExpired",
                        error_message=f"Visibility timeout expired after {env.attempt} attempts",
                        failed_at=now,
                    )
                    self._dlq[dlq_id] = entry
                    self._update_record(
                        env.task_id,
                        status="dead_letter",
                        error=f"{entry.error_type}: {entry.error_message}",
                        completed_at=now,
                        worker_id=None,
                    )
                    continue
                new_handle = uuid.uuid4().hex
                reclaimed_env = msgspec.structs.replace(
                    env,
                    attempt=env.attempt + 1,
                    receipt_handle=new_handle,
                )
                self._in_flight[new_handle] = (
                    reclaimed_env,
                    now + self._config.visibility_timeout_seconds,
                )
                self._in_flight_by_task_id[reclaimed_env.task_id] = new_handle
                self._update_record(
                    reclaimed_env.task_id,
                    status="running",
                    attempt=reclaimed_env.attempt,
                    worker_id=self._config.consumer_name,
                    envelope=reclaimed_env,
                    metadata=dict(reclaimed_env.metadata),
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
                    if raw_env.expires_at is not None and raw_env.expires_at <= now:
                        self._update_record(raw_env.task_id, status="expired", completed_at=now)
                        self._evict_idempotency_for(raw_env)
                        continue
                    handle = uuid.uuid4().hex
                    active_env = msgspec.structs.replace(raw_env, receipt_handle=handle)
                    self._in_flight[handle] = (
                        active_env,
                        now + self._config.visibility_timeout_seconds,
                    )
                    self._in_flight_by_task_id[active_env.task_id] = handle
                    self._update_record(
                        active_env.task_id,
                        status="running",
                        attempt=active_env.attempt,
                        worker_id=self._config.consumer_name,
                        envelope=active_env,
                        metadata=dict(active_env.metadata),
                    )
                    claimed.append(active_env)

            return claimed

    async def ack(self, envelope: TaskEnvelope) -> bool | None:
        """Acknowledge completed task by removing receipt handle from in-flight registry."""
        if not envelope.receipt_handle:
            return False
        with self._lock:
            removed_entry = self._in_flight.pop(envelope.receipt_handle, None)
            if removed_entry is not None:
                self._drop_in_flight_index_locked(removed_entry[0].task_id, envelope.receipt_handle)
                self._cancel_requested.discard(envelope.task_id)
                self._evict_idempotency_for(removed_entry[0])
                self._update_record(
                    envelope.task_id,
                    status="completed",
                    completed_at=time.time(),
                    worker_id=None,
                )
                return True
            return False

    async def heartbeat(
        self,
        envelope_or_ids: TaskEnvelope | Sequence[str],
        *,
        lease_seconds: float | None = None,
    ) -> QueueHeartbeatResult:
        """Extend visibility leases for active in-flight handles and report cancel requests."""
        ttl = self._config.visibility_timeout_seconds if lease_seconds is None else lease_seconds
        with self._lock:
            new_locked_until = time.time() + ttl
            if isinstance(envelope_or_ids, TaskEnvelope):
                handle = envelope_or_ids.receipt_handle
                entry = self._in_flight.get(handle) if handle else None
                if handle is not None and entry is not None and entry[0].task_id == envelope_or_ids.task_id:
                    self._in_flight[handle] = (entry[0], new_locked_until)
                    cancelled = (
                        frozenset({envelope_or_ids.task_id})
                        if envelope_or_ids.task_id in self._cancel_requested
                        else frozenset()
                    )
                    return QueueHeartbeatResult(
                        touched_job_ids=frozenset({envelope_or_ids.task_id}),
                        cancel_requested_job_ids=cancelled,
                    )
                return QueueHeartbeatResult(missed_job_ids=frozenset({envelope_or_ids.task_id}))

            touched: set[str] = set()
            missed: set[str] = set()
            cancel_requested: set[str] = set()
            for task_id in envelope_or_ids:
                if not task_id:
                    continue
                handle = self._in_flight_by_task_id.get(task_id)
                entry = self._in_flight.get(handle) if handle is not None else None
                if handle is not None and entry is not None:
                    self._in_flight[handle] = (entry[0], new_locked_until)
                    touched.add(task_id)
                    if task_id in self._cancel_requested:
                        cancel_requested.add(task_id)
                else:
                    missed.add(task_id)
            return QueueHeartbeatResult(
                touched_job_ids=frozenset(touched),
                missed_job_ids=frozenset(missed),
                cancel_requested_job_ids=frozenset(cancel_requested),
            )

    async def request_cancel(self, task_id: str) -> bool:
        """Flag an active in-flight task as cancel-requested without clearing its lease."""
        with self._lock:
            if task_id in self._in_flight_by_task_id:
                self._cancel_requested.add(task_id)
                return True
            return False

    async def release(
        self,
        envelope: TaskEnvelope,
        *,
        delay_seconds: float | None = None,
    ) -> bool:
        """Release an in-flight task back to ready or scheduled status without incrementing attempt."""
        with self._lock:
            removed = self._in_flight.pop(envelope.receipt_handle, None) if envelope.receipt_handle else None
            if removed is None or not envelope.receipt_handle:
                return False
            self._drop_in_flight_index_locked(removed[0].task_id, envelope.receipt_handle)
            self._cancel_requested.discard(envelope.task_id)
            now = time.time()
            has_delay = delay_seconds is not None and delay_seconds > 0
            released_env = msgspec.structs.replace(
                envelope,
                scheduled_at=(now + delay_seconds) if has_delay and delay_seconds is not None else None,
                receipt_handle=None,
            )
            if has_delay:
                self._scheduled.append(released_env)
                self._scheduled.sort(key=lambda env: env.scheduled_at or 0.0)
            else:
                lane = released_env.lane if released_env.lane in self._lanes else self._config.default_lane
                self._insert_lane_envelope(lane, released_env)
            self._update_record(
                envelope.task_id,
                status="scheduled" if has_delay else "ready",
                scheduled_at=released_env.scheduled_at,
                worker_id=None,
                envelope=released_env,
                metadata=dict(released_env.metadata),
            )
            return True

    async def nack_with_status(
        self,
        envelope: TaskEnvelope,
        *,
        error: Exception | str,
        delay_seconds: float | None = None,
        send_to_dlq: bool = False,
    ) -> tuple[bool, DeadLetterEntry | None]:
        """Negatively acknowledge task and report whether the fenced claim settlement succeeded."""
        with self._lock:
            removed = self._in_flight.pop(envelope.receipt_handle, None) if envelope.receipt_handle else None
            if removed is None or not envelope.receipt_handle:
                return False, None
            self._drop_in_flight_index_locked(removed[0].task_id, envelope.receipt_handle)
            self._cancel_requested.discard(envelope.task_id)

            err_type = type(error).__name__ if isinstance(error, Exception) else "TaskExecutionError"
            err_msg = str(error)
            formatted_err = f"{err_type}: {err_msg}"

            if send_to_dlq or envelope.attempt >= envelope.max_retries:
                dlq_id = uuid.uuid4().hex
                now = time.time()
                entry = DeadLetterEntry(
                    dlq_id=dlq_id,
                    envelope=envelope,
                    error_type=err_type,
                    error_message=err_msg,
                    failed_at=now,
                )
                self._dlq[dlq_id] = entry
                self._update_record(
                    envelope.task_id,
                    status="dead_letter",
                    error=formatted_err,
                    completed_at=now,
                    worker_id=None,
                )
                return True, entry

            retry_attempt = envelope.attempt + 1
            now = time.time()
            has_delay = delay_seconds is not None and delay_seconds > 0
            sched_at = now + delay_seconds if has_delay and delay_seconds is not None else None
            rescheduled_env = msgspec.structs.replace(
                envelope,
                attempt=retry_attempt,
                scheduled_at=sched_at,
                receipt_handle=None,
            )
            if has_delay:
                self._scheduled.append(rescheduled_env)
                self._scheduled.sort(key=lambda env: env.scheduled_at or 0.0)
            else:
                self._insert_lane_envelope(envelope.lane, rescheduled_env)
            self._update_record(
                envelope.task_id,
                status="scheduled" if has_delay else "ready",
                attempt=retry_attempt,
                scheduled_at=sched_at,
                error=formatted_err,
                worker_id=None,
                envelope=rescheduled_env,
                metadata=dict(rescheduled_env.metadata),
            )
            return True, None

    async def promote_scheduled(self, *, now: float | None = None, batch_size: int = 100) -> int:
        """Promote due scheduled envelopes to active lanes."""
        with self._lock:
            current_time = now if now is not None else time.time()
            return self._promote_scheduled_locked(current_time, batch_size)

    async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
        """List dead-letter entries up to limit."""
        with self._lock:
            return list(self._dlq.values())[:limit]

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        """Replay dead-letter entry by re-enqueuing with reset attempt count."""
        with self._lock:
            return self._replay_dlq_locked(dlq_id)

    async def store_result(self, record: TaskResultRecord) -> None:
        """Store a task execution result in memory."""
        with self._lock:
            self._results[record.task_id] = record
            self._update_record(
                record.task_id,
                status=record.status,
                result=record.result,
                error=record.error,
                completed_at=record.completed_at or time.time(),
            )

    async def astore_result(self, record: TaskResultRecord) -> None:
        """Store a task execution result asynchronously in memory."""
        await self.store_result(record)

    async def get_result(self, task_id: str) -> TaskResultRecord | None:
        """Retrieve a task execution result from memory."""
        with self._lock:
            return self._results.get(task_id)

    async def aget_result(self, task_id: str) -> TaskResultRecord | None:
        """Retrieve a task execution result asynchronously from memory."""
        return await self.get_result(task_id)

    async def get_task(self, task_id: str) -> TaskRecord | None:
        """Retrieve the current ``TaskRecord`` snapshot for ``task_id``."""
        with self._lock:
            return self._records.get(task_id)

    async def list_tasks(
        self,
        status: str | None = None,
        queue: str | None = None,
        lane: str | None = None,
        task_name: str | None = None,
        key: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[TaskRecord], int]:
        """List task records matching optional filters with pagination and total count."""
        with self._lock:
            matched: list[TaskRecord] = []
            for rec in self._records.values():
                if status is not None and rec.status != status:
                    continue
                if queue is not None and rec.queue != queue:
                    continue
                if lane is not None and rec.lane != lane:
                    continue
                if task_name is not None and rec.task_name != task_name:
                    continue
                if key is not None and rec.idempotency_key != key:
                    continue
                matched.append(rec)
        matched.sort(key=lambda item: item.enqueued_at, reverse=True)
        total = len(matched)
        return matched[offset : offset + max(0, limit)], total

    async def get_statistics(self, queue: str | None = None) -> dict[str, int]:
        """Return aggregated status counts, DLQ count, and total task count."""
        with self._lock:
            counts: dict[str, int] = {}
            total = 0
            for rec in self._records.values():
                if queue is not None and rec.queue != queue:
                    continue
                counts[rec.status] = counts.get(rec.status, 0) + 1
                total += 1
            dlq_count = sum(1 for entry in self._dlq.values() if queue is None or entry.envelope.queue == queue)
            counts["dlq"] = dlq_count
            counts["total"] = total
            return counts

    async def cancel_task(self, task_id: str, include_running: bool = False) -> bool:
        """Cancel a ready, scheduled, or optionally running task in memory."""
        with self._lock:
            now = time.time()
            for lane_queue in self._lanes.values():
                for idx, env in enumerate(lane_queue):
                    if env.task_id == task_id:
                        del lane_queue[idx]
                        self._update_record(task_id, status="cancelled", completed_at=now, worker_id=None)
                        return True

            for idx, env in enumerate(self._scheduled):
                if env.task_id == task_id:
                    self._scheduled.pop(idx)
                    self._update_record(task_id, status="cancelled", completed_at=now, worker_id=None)
                    return True

            if include_running:
                running_handle = self._in_flight_by_task_id.get(task_id)
                if running_handle is not None:
                    self._in_flight.pop(running_handle, None)
                    self._drop_in_flight_index_locked(task_id, running_handle)
                    self._cancel_requested.add(task_id)
                    self._update_record(task_id, status="cancelled", completed_at=now, worker_id=None)
                    return True

            return False

    async def cancel_claimed(self, envelope: TaskEnvelope, *, error: str | None = None) -> bool:
        """Cancel an in-flight task fenced on its active receipt handle."""
        handle = envelope.receipt_handle
        if not handle:
            return False
        with self._lock:
            entry = self._in_flight.get(handle)
            if entry is None or entry[0].task_id != envelope.task_id:
                return False
            self._in_flight.pop(handle, None)
            self._drop_in_flight_index_locked(envelope.task_id, handle)
            self._cancel_requested.discard(envelope.task_id)
            self._update_record(
                envelope.task_id,
                status="cancelled",
                error=error,
                completed_at=time.time(),
                worker_id=None,
            )
            return True

    async def retry_task(self, task_id: str) -> TaskEnvelope | None:
        """Re-enqueue a dead-lettered, failed, cancelled, or expired task."""
        with self._lock:
            replayed = self._replay_dlq_locked(task_id)
            if replayed is not None:
                return replayed
            rec = self._records.get(task_id)
            if rec is None or rec.envelope is None:
                return None
            if rec.status not in {"dead_letter", "failed", "cancelled", "expired"}:
                return None
            self._cancel_requested.discard(task_id)
            replayed_env = msgspec.structs.replace(
                rec.envelope,
                attempt=1,
                enqueued_at=time.time(),
                scheduled_at=None,
                receipt_handle=None,
            )
            lane = replayed_env.lane if replayed_env.lane in self._lanes else self._config.default_lane
            self._insert_lane_envelope(lane, replayed_env)
            self._update_record(
                task_id,
                status="ready",
                attempt=1,
                scheduled_at=None,
                completed_at=None,
                error=None,
                worker_id=None,
                envelope=replayed_env,
                metadata=dict(replayed_env.metadata),
            )
            return replayed_env

    async def purge_terminal(
        self,
        older_than_seconds: float | None = None,
        limit: int | None = None,
    ) -> int:
        """Delete terminal task records older than ``older_than_seconds`` while preserving forever identities."""
        with self._lock:
            now = time.time()
            cutoff = (now - older_than_seconds) if older_than_seconds is not None else (now + 1.0)
            candidates = [
                rec
                for rec in self._records.values()
                if rec.status in TERMINAL_STATUSES and (rec.completed_at or rec.enqueued_at) <= cutoff
            ]
            candidates.sort(key=lambda item: item.completed_at or item.enqueued_at)
            if limit is not None:
                candidates = candidates[: max(0, limit)]

            purged_ids: set[str] = set()
            for rec in candidates:
                self._records.pop(rec.task_id, None)
                self._results.pop(rec.task_id, None)
                self._cancel_requested.discard(rec.task_id)
                if rec.envelope is not None:
                    self._evict_idempotency_for(rec.envelope)
                elif rec.idempotency_key:
                    self._idempotency_keys.discard(rec.idempotency_key)
                    self._idempotency_envelopes.pop(rec.idempotency_key, None)
                purged_ids.add(rec.task_id)

            for dlq_id, entry in list(self._dlq.items()):
                if entry.envelope.task_id in purged_ids:
                    self._dlq.pop(dlq_id, None)

            for ident_key, (_, exp) in list(self._identities.items()):
                if exp is not None and exp <= now:
                    self._identities.pop(ident_key, None)

            return len(purged_ids)

    async def reserve_identity(
        self,
        key: str,
        task_id: str,
        *,
        ttl_seconds: float | None = None,
    ) -> bool:
        """Reserve a uniqueness identity key in memory, returning True when newly acquired."""
        with self._lock:
            now = time.time()
            existing = self._identities.get(key)
            if existing is not None:
                existing_task_id, exp = existing
                if exp is None or exp > now:
                    return existing_task_id == task_id
            expires_at = (now + ttl_seconds) if ttl_seconds is not None else None
            self._identities[key] = (task_id, expires_at)
            return True

    async def has_identity(self, key: str) -> bool:
        """Return True when an active reservation exists for ``key``."""
        with self._lock:
            existing = self._identities.get(key)
            if existing is None:
                return False
            _, exp = existing
            if exp is not None and exp <= time.time():
                self._identities.pop(key, None)
                return False
            return True

    async def reset_identity(self, key: str, *, expected_task_id: str | None = None) -> bool:
        """Release a uniqueness identity reservation and associated idempotency entry."""
        with self._lock:
            removed = False
            existing = self._identities.get(key)
            if existing is not None:
                owner_id, _ = existing
                if expected_task_id is None or owner_id == expected_task_id:
                    self._identities.pop(key, None)
                    removed = True
            if key in self._idempotency_keys:
                env = self._idempotency_envelopes.get(key)
                if expected_task_id is None or env is None or env.task_id == expected_task_id:
                    self._idempotency_keys.discard(key)
                    self._idempotency_envelopes.pop(key, None)
                    removed = True
            return removed

    async def acquire_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> CronLease | None:
        """Acquire lease if free, expired, or owned by caller."""
        with self._lock:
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
        with self._lock:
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
        return

    async def close(self) -> None:
        """In-memory cleanup."""
        with self._lock:
            for lane_queue in self._lanes.values():
                lane_queue.clear()
            self._in_flight.clear()
            self._in_flight_by_task_id.clear()
            self._scheduled.clear()
            self._idempotency_keys.clear()
            self._idempotency_envelopes.clear()
            self._identities.clear()
            self._dlq.clear()
            self._leases.clear()
            self._records.clear()
            self._results.clear()
            self._cancel_requested.clear()

    def _promote_scheduled_locked(self, current_time: float, batch_size: int) -> int:
        promoted = 0
        remaining: list[TaskEnvelope] = []
        for env in self._scheduled:
            if promoted < batch_size and env.scheduled_at is not None and env.scheduled_at <= current_time:
                if env.expires_at is not None and env.expires_at <= current_time:
                    self._update_record(env.task_id, status="expired", completed_at=current_time)
                    self._evict_idempotency_for(env)
                    continue
                lane = env.lane if env.lane in self._lanes else self._config.default_lane
                self._insert_lane_envelope(lane, env)
                self._update_record(env.task_id, status="ready", scheduled_at=None)
                promoted += 1
            else:
                remaining.append(env)
        self._scheduled = remaining
        return promoted

    def _replay_dlq_locked(self, dlq_id: str) -> TaskEnvelope | None:
        entry = self._dlq.pop(dlq_id, None)
        if entry is None:
            for key_id, candidate in list(self._dlq.items()):
                if candidate.envelope.task_id == dlq_id:
                    entry = self._dlq.pop(key_id)
                    break
        if entry is None:
            return None
        replayed_env = msgspec.structs.replace(
            entry.envelope,
            attempt=1,
            enqueued_at=time.time(),
            scheduled_at=None,
            receipt_handle=None,
        )
        lane = replayed_env.lane if replayed_env.lane in self._lanes else self._config.default_lane
        self._insert_lane_envelope(lane, replayed_env)
        self._update_record(
            replayed_env.task_id,
            status="ready",
            attempt=1,
            scheduled_at=None,
            completed_at=None,
            error=None,
            worker_id=None,
            envelope=replayed_env,
            metadata=dict(replayed_env.metadata),
        )
        return replayed_env

    def _insert_lane_envelope(self, lane: "TaskLane", envelope: TaskEnvelope) -> None:
        lane_queue = self._lanes[lane]
        if not lane_queue or envelope.priority <= lane_queue[-1].priority:
            lane_queue.append(envelope)
            return
        inserted = False
        rebuilt: collections.deque[TaskEnvelope] = collections.deque()
        for existing in lane_queue:
            if not inserted and envelope.priority > existing.priority:
                rebuilt.append(envelope)
                inserted = True
            rebuilt.append(existing)
        if not inserted:
            rebuilt.append(envelope)
        self._lanes[lane] = rebuilt

    def _expire_overdue_sync(self, now: float) -> None:
        remaining_sched: list[TaskEnvelope] = []
        for env in self._scheduled:
            if env.expires_at is not None and env.expires_at <= now:
                self._update_record(env.task_id, status="expired", completed_at=now)
                self._evict_idempotency_for(env)
            else:
                remaining_sched.append(env)
        self._scheduled = remaining_sched
        for lane, lane_queue in self._lanes.items():
            if not lane_queue:
                continue
            remaining_lane: collections.deque[TaskEnvelope] = collections.deque()
            expired_any = False
            for env in lane_queue:
                if env.expires_at is not None and env.expires_at <= now:
                    self._update_record(env.task_id, status="expired", completed_at=now)
                    self._evict_idempotency_for(env)
                    expired_any = True
                else:
                    remaining_lane.append(env)
            if expired_any:
                self._lanes[lane] = remaining_lane

    def _evict_idempotency_for(self, envelope: TaskEnvelope) -> None:
        key = envelope.idempotency_key
        if not key:
            return
        existing = self._idempotency_envelopes.get(key)
        if existing is None or existing.task_id == envelope.task_id:
            self._idempotency_keys.discard(key)
            self._idempotency_envelopes.pop(key, None)

    def _drop_in_flight_index_locked(self, task_id: str, handle: str) -> None:
        if self._in_flight_by_task_id.get(task_id) != handle:
            return
        for remaining_handle, (remaining_env, _) in self._in_flight.items():
            if remaining_env.task_id == task_id:
                self._in_flight_by_task_id[task_id] = remaining_handle
                return
        self._in_flight_by_task_id.pop(task_id, None)

    def _update_record(self, task_id: str, **updates: object) -> None:
        existing = self._records.get(task_id)
        if existing is None:
            return
        self._records[task_id] = msgspec.structs.replace(existing, **updates)
