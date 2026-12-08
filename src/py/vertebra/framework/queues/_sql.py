"""Shared store-backed helpers for SQL task queue backends."""

from __future__ import annotations

import asyncio
import inspect
import time
from typing import TYPE_CHECKING, Any, Protocol, cast, runtime_checkable

import msgspec

from vertebra.db.driver.capabilities import AsyncQueueReleaseCapable, QueueEntry
from vertebra.framework.queues.base import (
    CronLease,
    DeadLetterEntry,
    QueueBackendSettings,
    QueueConfig,
    TaskEnvelope,
    TaskLane,
    TaskRecord,
    TaskResultRecord,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Awaitable, Sequence

    from vertebra.db.driver.capabilities import AsyncQueueStore

__all__ = (
    "_SqlQueueBackendBase",
    "decode_entry_envelope",
    "decode_envelope_bytes",
    "envelope_to_queue_entry",
    "error_type_and_message",
    "pop_dead_letter_entry",
    "unpack_queue_settings",
)


def envelope_to_queue_entry(envelope: TaskEnvelope) -> QueueEntry:
    """Convert a ``TaskEnvelope`` into a driver-level ``QueueEntry``."""
    headers: dict[str, str] = {}
    if envelope.idempotency_key:
        headers["idempotency_key"] = envelope.idempotency_key
    if envelope.traceparent:
        headers["traceparent"] = envelope.traceparent
    if envelope.queue:
        headers["lane"] = envelope.lane
        headers["queue"] = envelope.queue
    sched_ms = int(envelope.scheduled_at * 1000) if envelope.scheduled_at is not None else None
    exp_ms = int(envelope.expires_at * 1000) if envelope.expires_at is not None else None
    return QueueEntry(
        job_id=envelope.task_id,
        queue=envelope.queue or envelope.lane,
        task_name=envelope.task_name,
        payload=encode_json_bytes(envelope),
        attempt=envelope.attempt,
        max_attempts=envelope.max_retries,
        scheduled_at_ms=sched_ms,
        headers=headers,
        priority=envelope.priority,
        expires_at_ms=exp_ms,
    )


def decode_envelope_bytes(payload: Any) -> TaskEnvelope:
    """Decode a JSON `str` or `bytes` column payload into a `TaskEnvelope`."""
    payload_data = payload.encode("utf-8") if isinstance(payload, str) else payload
    return msgspec.convert(decode_json(payload_data), type=TaskEnvelope)


def decode_entry_envelope(
    entry: QueueEntry, *, receipt_handle: str | None = None, attempt_override: int | None = None
) -> TaskEnvelope:
    """Decode a `QueueEntry` payload into a `TaskEnvelope`, raising on corrupt payloads."""
    attempt = entry.attempt if attempt_override is None else attempt_override
    try:
        env = msgspec.convert(decode_json(entry.payload), type=TaskEnvelope)
    except (msgspec.DecodeError, msgspec.ValidationError) as exc:
        msg = f"Failed to decode queue payload for job {entry.job_id!r} (task {entry.task_name!r}): {exc}"
        raise msgspec.DecodeError(msg) from exc
    if receipt_handle is not None:
        return msgspec.structs.replace(env, attempt=attempt, receipt_handle=receipt_handle)
    if attempt_override is not None:
        return msgspec.structs.replace(env, attempt=attempt)
    return env


def error_type_and_message(error: Exception | str) -> tuple[str, str]:
    """Split an exception or string into ``(error_type, error_message)``."""
    return type(error).__name__ if isinstance(error, Exception) else "TaskExecutionError", str(error)


def unpack_queue_settings(
    config: QueueConfig | QueueBackendSettings | None,
    store: Any,
    sync_store: Any,
    driver: Any,
    sync_driver: Any,
) -> tuple[Any, Any, Any, Any]:
    """Overlay store/driver fields from `QueueBackendSettings` when not explicitly passed."""
    if isinstance(config, QueueBackendSettings):
        if store is None and config.store is not None:
            store = config.store
        if sync_store is None and config.sync_store is not None:
            sync_store = config.sync_store
        if driver is None and config.driver is not None:
            driver = config.driver
        if sync_driver is None and config.sync_driver is not None:
            sync_driver = config.sync_driver
    return store, sync_store, driver, sync_driver


async def pop_dead_letter_entry(store: AsyncQueueStore, dlq_id: str) -> QueueEntry | None:
    """Invoke ``pop_dead_letter`` when supported by ``store``, otherwise fall back to ``get_entry``."""
    if isinstance(store, _DeadLetterPopCapable):
        result = store.pop_dead_letter(dlq_id)
        if inspect.isawaitable(result):
            return await result
        return result
    return await store.get_entry(dlq_id)


@runtime_checkable
class _DeadLetterPopCapable(Protocol):
    """Protocol for queue stores providing atomic dead-letter pop operations."""

    def pop_dead_letter(self, job_id: str) -> QueueEntry | Awaitable[QueueEntry | None] | None:
        """Atomically remove and return a dead-lettered queue entry."""
        ...


class _SqlQueueBackendBase:
    """Shared store-backed operations across SQL task queue backends."""

    __slots__ = ()

    _claim_id: str
    _config: QueueConfig | QueueBackendSettings
    _store: Any
    _sync_store: Any
    _async_store_label: str = "AsyncQueueStore"
    _sync_store_label: str = "SyncQueueStore"

    @property
    def claim_id(self) -> str:
        """Unique per-instance worker claim identifier used for lease fencing."""
        return self._claim_id

    def enqueue_sync(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Enqueue a task envelope synchronously via the bound `SyncQueueStore`."""
        if self._sync_store is None:
            msg = f"Synchronous enqueue requires a configured {self._sync_store_label}"
            raise ImproperConfigurationError(msg)
        self._sync_store.enqueue(envelope_to_queue_entry(envelope))
        return envelope

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Insert a task envelope into the backing native queue store."""
        await self._require_store().enqueue(envelope_to_queue_entry(envelope))
        return envelope

    async def dequeue(
        self, lanes: Sequence[TaskLane], *, batch_size: int = 1, timeout_seconds: float = 0.0
    ) -> list[TaskEnvelope]:
        """Claim ready task envelopes from the backing native queue store."""
        store = self._require_store()
        lane_names = [str(lane) for lane in lanes]
        entries = await store.claim(
            lane_names,
            limit=batch_size,
            worker_id=self._claim_id,
            lease_seconds=self._config.visibility_timeout_seconds,
        )
        if not entries and timeout_seconds > 0:
            await asyncio.sleep(min(timeout_seconds, self._config.poll_interval_seconds))
            entries = await store.claim(
                lane_names,
                limit=batch_size,
                worker_id=self._claim_id,
                lease_seconds=self._config.visibility_timeout_seconds,
            )
        return [decode_entry_envelope(entry, receipt_handle=f"{entry.job_id}:{entry.attempt}") for entry in entries]

    async def ack(self, envelope: TaskEnvelope) -> bool:
        """Acknowledge a claimed task envelope with attempt and worker fencing."""
        return bool(
            await self._require_store().ack(
                envelope.task_id,
                attempt=envelope.attempt,
                worker_id=self._claim_id,
            )
        )

    async def release(self, envelope: TaskEnvelope, *, delay_seconds: float | None = None) -> bool:
        """Return a claimed task to ready status without incrementing attempt."""
        store = self._require_store()
        if isinstance(store, AsyncQueueReleaseCapable):
            return bool(
                await store.release(
                    envelope.task_id,
                    attempt=envelope.attempt,
                    worker_id=self._claim_id,
                    delay_seconds=delay_seconds,
                )
            )
        return False

    async def nack(
        self,
        envelope: TaskEnvelope,
        *,
        error: Exception | str,
        delay_seconds: float | None = None,
        send_to_dlq: bool = False,
    ) -> DeadLetterEntry | None:
        """Route a failed task to dead-letter storage or reschedule with backoff."""
        store = self._require_store()
        err_type, err_msg = error_type_and_message(error)
        if send_to_dlq or envelope.attempt >= envelope.max_retries:
            nacked = await store.nack(
                envelope.task_id,
                attempt=envelope.attempt,
                error=f"{err_type}: {err_msg}",
                retry_delay_s=None,
                worker_id=self._claim_id,
            )
            if not nacked:
                return None
            return DeadLetterEntry(
                dlq_id=envelope.task_id,
                envelope=envelope,
                error_type=err_type,
                error_message=err_msg,
                failed_at=time.time(),
            )
        await store.nack(
            envelope.task_id,
            attempt=envelope.attempt,
            error=f"{err_type}: {err_msg}",
            retry_delay_s=delay_seconds or 1.0,
            worker_id=self._claim_id,
        )
        return None

    async def promote_scheduled(self, *, now: float | None = None, batch_size: int = 100) -> int:
        """Promote due scheduled jobs in the backing native queue store."""
        del now
        return int(await self._require_store().promote_scheduled(limit=batch_size))

    async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
        """Fetch dead-letter entries from the backing native queue store."""
        store = self._require_store()
        default_lane = str(getattr(self._config, "default_lane", "io"))
        lanes_to_scan = tuple(dict.fromkeys(("cpu", "io", "agent", default_lane)))
        dead_entries: list[QueueEntry] = []
        for lane_name in lanes_to_scan:
            remaining = limit - len(dead_entries)
            if remaining <= 0:
                break
            dead_entries.extend(await store.list_entries(lane_name, status="dead_letter", limit=remaining))
        now = time.time()
        entries: list[DeadLetterEntry] = []
        for de in dead_entries:
            if de.error and ": " in de.error:
                err_type, err_msg = de.error.split(": ", 1)
            elif de.error:
                err_type, err_msg = "DeadLetterError", de.error
            else:
                err_type, err_msg = "DeadLetterError", "Job exceeded max retries"
            entries.append(
                DeadLetterEntry(
                    dlq_id=de.job_id,
                    envelope=decode_entry_envelope(de),
                    error_type=err_type,
                    error_message=err_msg,
                    failed_at=(de.completed_at_ms / 1000.0) if de.completed_at_ms is not None else now,
                )
            )
        return entries

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        """Replay a dead-letter task by re-enqueuing it with reset attempt count."""
        store = self._require_store()
        entry = await pop_dead_letter_entry(store, dlq_id)
        if entry is None:
            return None
        env = decode_entry_envelope(entry, attempt_override=1)
        idem_key = env.idempotency_key or entry.headers.get("idempotency_key")
        if idem_key:
            await store.release_unique_key(idem_key)
        replayed = msgspec.structs.replace(env, attempt=1, scheduled_at=None, receipt_handle=None)
        return cast("TaskEnvelope | None", await cast("Any", self).enqueue(replayed))

    async def acquire_lease(
        self, lease_key: str, owner_id: str, ttl_seconds: float, *, slot: str | None = None
    ) -> CronLease | None:
        """Acquire or renew a cron leader lease in the backing native queue store."""
        if await self._require_store().acquire_lease(lease_key, owner_id=owner_id, ttl_seconds=ttl_seconds):
            return CronLease(
                lease_key=lease_key,
                owner_id=owner_id,
                expires_at=time.time() + ttl_seconds,
                last_slot=slot,
            )
        return None

    async def renew_lease(
        self, lease_key: str, owner_id: str, ttl_seconds: float, *, slot: str | None = None
    ) -> CronLease | None:
        """Renew lease matching active owner."""
        return cast(
            "CronLease | None", await cast("Any", self).acquire_lease(lease_key, owner_id, ttl_seconds, slot=slot)
        )

    async def get_task(self, task_id: str) -> TaskRecord | dict[str, Any] | None:
        """Retrieve task metadata from the backing native queue store."""
        store = self._require_store()
        get_task_fn = getattr(store, "get_task", None)
        if callable(get_task_fn):
            res = get_task_fn(task_id)
            if inspect.isawaitable(res):
                return cast("TaskRecord | dict[str, Any] | None", await res)
            return cast("TaskRecord | dict[str, Any] | None", res)
        entry = await store.get_entry(task_id)
        if entry is None:
            return None
        return _entry_to_task_record(entry)

    async def list_tasks(
        self,
        status: str | None = None,
        queue: str | None = None,
        lane: str | None = None,
        task_name: str | None = None,
        key: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[Any], int]:
        """List task records with filtering, pagination, and exact total count."""
        store = self._require_store()
        list_tasks_fn = getattr(store, "list_tasks", None)
        if callable(list_tasks_fn):
            res = list_tasks_fn(
                status=status,
                queue=queue,
                lane=lane,
                task_name=task_name,
                key=key,
                limit=limit,
                offset=offset,
            )
            if inspect.isawaitable(res):
                return cast("tuple[list[Any], int]", await res)
            return cast("tuple[list[Any], int]", res)
        default_lane = str(getattr(self._config, "default_lane", "io"))
        lanes_to_scan = tuple(dict.fromkeys(("cpu", "io", "agent", default_lane)))
        if queue is not None:
            lanes_to_scan = (queue,)
        elif lane is not None:
            lanes_to_scan = (lane,)
        records: list[TaskRecord] = []
        seen_ids: set[str] = set()
        for lane_name in lanes_to_scan:
            entries = await store.list_entries(lane_name, status=status, limit=max(limit + offset, 100))
            for entry in entries:
                if entry.job_id in seen_ids:
                    continue
                seen_ids.add(entry.job_id)
                rec = _entry_to_task_record(entry, status_override=status)
                if task_name is not None and rec.task_name != task_name:
                    continue
                if key is not None and rec.idempotency_key != key:
                    continue
                records.append(rec)
        total = len(records)
        return records[offset : offset + max(0, limit)], total

    async def get_statistics(self, queue: str | None = None) -> dict[str, int]:
        """Return aggregated per-status counts and DLQ count from the backing store."""
        store = self._require_store()
        stats_fn = getattr(store, "get_statistics", None)
        if callable(stats_fn):
            res = stats_fn(queue=queue)
            if inspect.isawaitable(res):
                return cast("dict[str, int]", await res)
            return cast("dict[str, int]", res)
        records, total = await self.list_tasks(queue=queue, limit=100_000, offset=0)
        counts: dict[str, int] = {}
        for rec in records:
            st = rec.status if isinstance(rec, TaskRecord) else str(rec.get("status", "ready"))
            counts[st] = counts.get(st, 0) + 1
        dlq_entries = await self.list_dlq(limit=100_000)
        counts["dlq"] = sum(1 for entry in dlq_entries if queue is None or entry.envelope.queue == queue)
        counts["total"] = total
        return counts

    async def cancel_task(self, task_id: str, include_running: bool = False) -> bool:
        """Cancel a task in the backing native queue store when supported."""
        store = self._require_store()
        cancel_fn = getattr(store, "cancel_task", None)
        if callable(cancel_fn):
            res = cancel_fn(task_id, include_running=include_running)
            return bool(await res if inspect.isawaitable(res) else res)
        req_cancel_fn = getattr(store, "request_cancel", None)
        if callable(req_cancel_fn):
            res = req_cancel_fn(task_id)
            return bool(await res if inspect.isawaitable(res) else res)
        return False

    async def retry_task(self, task_id: str) -> TaskEnvelope | None:
        """Re-enqueue a failed or dead-lettered task in the backing native queue store."""
        store = self._require_store()
        retry_fn = getattr(store, "retry_task", None)
        if callable(retry_fn):
            res = retry_fn(task_id)
            payload = await res if inspect.isawaitable(res) else res
            if payload is None:
                return None
            if isinstance(payload, TaskEnvelope):
                return payload
            env = decode_envelope_bytes(payload)
            return msgspec.structs.replace(env, attempt=1, scheduled_at=None, receipt_handle=None)
        return await self.replay_dlq(task_id)

    async def purge_terminal(
        self,
        older_than_seconds: float | None = None,
        limit: int | None = None,
    ) -> int:
        """Purge terminal task records older than ``older_than_seconds`` up to ``limit``."""
        store = self._require_store()
        purge_fn: Any = getattr(store, "purge_terminal", None)
        if callable(purge_fn):
            res: Any = purge_fn(older_than_seconds=older_than_seconds, limit=limit)
            return int(await res if inspect.isawaitable(res) else res)
        cleanup_fn: Any = getattr(store, "cleanup_terminal", None)
        if callable(cleanup_fn):
            before_ms = int((time.time() - (older_than_seconds or 0.0)) * 1000)
            res = cleanup_fn(before_ms=before_ms, limit=limit)
            return int(await res if inspect.isawaitable(res) else res)
        return 0

    async def astore_result(self, record: TaskResultRecord) -> None:
        """Persist a task execution result in the backing native store when supported."""
        store = self._require_store()
        store_fn = getattr(store, "store_result", None)
        if callable(store_fn) and record.result is not None:
            payload = record.result if isinstance(record.result, bytes) else encode_json_bytes(record.result)
            res = store_fn(record.task_id, payload)
            if inspect.isawaitable(res):
                await res

    async def aget_result(self, task_id: str) -> TaskResultRecord | None:
        """Retrieve a durable ``TaskResultRecord`` from the backing store when supported."""
        task = await self.get_task(task_id)
        if task is None:
            return None
        if isinstance(task, TaskRecord):
            return TaskResultRecord(
                task_id=task.task_id,
                status=task.status,
                result=task.result,
                error=task.error,
                completed_at=task.completed_at or 0.0,
            )
        raw_result = task.get("result")
        decoded_result = raw_result
        if isinstance(raw_result, bytes):
            try:
                decoded_result = decode_json(raw_result)
            except msgspec.DecodeError:
                decoded_result = raw_result
        completed_ms = task.get("completed_at_ms")
        return TaskResultRecord(
            task_id=str(task["task_id"]),
            status=str(task["status"]),
            result=decoded_result,
            error=str(task["error"]) if task.get("error") is not None else None,
            completed_at=(int(completed_ms) / 1000.0) if completed_ms is not None else 0.0,
        )

    async def reserve_identity(
        self,
        key: str,
        task_id: str,
        *,
        ttl_seconds: float | None = None,
    ) -> bool:
        """Reserve a uniqueness identity key in the backing store when supported."""
        store = self._require_store()
        reserve_fn = getattr(store, "reserve_identity", None)
        if callable(reserve_fn):
            res = reserve_fn(key, job_id=task_id, ttl_seconds=ttl_seconds)
            existing = await res if inspect.isawaitable(res) else res
            return existing is None or existing is True
        return True

    async def has_identity(self, key: str) -> bool:
        """Return True when an active reservation exists in the backing store."""
        store = self._require_store()
        has_fn = getattr(store, "has_identity", None)
        if callable(has_fn):
            res = has_fn(key)
            val = await res if inspect.isawaitable(res) else res
            return bool(val)
        return False

    async def reset_identity(self, key: str, *, expected_task_id: str | None = None) -> bool:
        """Release a uniqueness identity reservation in the backing store."""
        store = self._require_store()
        reset_fn = getattr(store, "reset_identity", None)
        if callable(reset_fn):
            res = reset_fn(key, expected_job_id=expected_task_id)
            return bool(await res if inspect.isawaitable(res) else res)
        release_fn = getattr(store, "release_unique_key", None)
        if callable(release_fn):
            res = release_fn(key)
            return bool(await res if inspect.isawaitable(res) else res)
        return False

    async def on_drain(self) -> None:
        """Optional drain lifecycle hook invoked when a worker enters lame-duck shutdown."""
        return

    async def close(self) -> None:
        """Close backing queue stores."""
        if self._store is not None:
            await self._store.aclose()
        if self._sync_store is not None:
            self._sync_store.close()

    def _require_store(self) -> Any:
        if self._store is None:
            msg = f"Asynchronous queue operations require a configured {self._async_store_label}"
            raise ImproperConfigurationError(msg)
        return self._store


def _entry_to_task_record(entry: QueueEntry, *, status_override: str | None = None) -> TaskRecord:
    env = decode_entry_envelope(entry)
    result_val: Any = entry.result
    if isinstance(entry.result, bytes):
        try:
            result_val = decode_json(entry.result)
        except msgspec.DecodeError:
            result_val = entry.result
    return TaskRecord(
        task_id=entry.job_id,
        task_name=entry.task_name,
        status=status_override or ("completed" if entry.completed_at_ms is not None else "ready"),
        lane=env.lane,
        queue=env.queue,
        priority=entry.priority,
        attempt=entry.attempt,
        max_retries=entry.max_attempts,
        enqueued_at=env.enqueued_at,
        scheduled_at=(entry.scheduled_at_ms / 1000.0) if entry.scheduled_at_ms is not None else env.scheduled_at,
        expires_at=(entry.expires_at_ms / 1000.0) if entry.expires_at_ms is not None else env.expires_at,
        completed_at=(entry.completed_at_ms / 1000.0) if entry.completed_at_ms is not None else None,
        idempotency_key=env.idempotency_key or entry.headers.get("idempotency_key"),
        worker_id=entry.worker_id,
        result=result_val,
        error=entry.error,
        envelope=env,
    )
