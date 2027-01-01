"""Shared store-backed helpers for SQL and document task queue backends."""

import asyncio
import os
import threading
import time
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, Protocol, cast, runtime_checkable

import msgspec

from vertebra.db.driver.capabilities import AsyncQueueReleaseCapable, QueueEntry, QueueHeartbeatResult
from vertebra.framework.queues.backends.core import NackMixin
from vertebra.framework.queues.base import (
    CronLease,
    DeadLetterEntry,
    QueueBackendSettings,
    QueueConfig,
    TaskEnvelope,
    TaskLane,
    TaskRecord,
    TaskResultRecord,
    make_claim_id,
)
from vertebra.framework.store_utils import maybe_await
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import SyncLoopShardedResource
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Awaitable

    from vertebra.db.driver.capabilities import AsyncQueueStore

__all__ = (
    "decode_entry_envelope",
    "decode_envelope_bytes",
    "decode_queue_result",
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
        metadata=dict(envelope.metadata),
    )


def decode_envelope_bytes(payload: Any) -> TaskEnvelope:
    """Decode a JSON `str` or buffer column payload into a `TaskEnvelope`."""
    return decode_json(payload, type=TaskEnvelope)


def decode_entry_envelope(
    entry: QueueEntry, *, receipt_handle: str | None = None, attempt_override: int | None = None
) -> TaskEnvelope:
    """Decode a `QueueEntry` payload into a `TaskEnvelope`, raising on corrupt payloads."""
    attempt = entry.attempt if attempt_override is None else attempt_override
    try:
        env = decode_json(entry.payload, type=TaskEnvelope)
    except (msgspec.DecodeError, msgspec.ValidationError) as exc:
        msg = f"Failed to decode queue payload for job {entry.job_id!r} (task {entry.task_name!r}): {exc}"
        raise msgspec.DecodeError(msg) from exc
    replacements: dict[str, Any] = {}
    if receipt_handle is not None:
        replacements["attempt"] = attempt
        replacements["receipt_handle"] = receipt_handle
    elif attempt_override is not None:
        replacements["attempt"] = attempt
    if entry.metadata:
        merged_metadata = {**env.metadata, **entry.metadata} if env.metadata else dict(entry.metadata)
        if merged_metadata != env.metadata:
            replacements["metadata"] = merged_metadata
    if replacements:
        return msgspec.structs.replace(env, **replacements)
    return env


def decode_queue_result(result: object) -> Any:
    """Decode JSON results while preserving opaque bytes and already-decoded values."""
    if isinstance(result, bytes):
        try:
            return decode_json(result)
        except msgspec.DecodeError:
            return result
    return result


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


async def pop_dead_letter_entry(store: "AsyncQueueStore", dlq_id: str) -> QueueEntry | None:
    """Invoke ``pop_dead_letter`` when supported by ``store``, otherwise fall back to ``get_entry``."""
    if isinstance(store, _DeadLetterPopCapable):
        return cast("QueueEntry | None", await maybe_await(store.pop_dead_letter(dlq_id)))
    return await store.get_entry(dlq_id)


@runtime_checkable
class _DeadLetterPopCapable(Protocol):
    """Protocol for queue stores providing atomic dead-letter pop operations."""

    def pop_dead_letter(self, job_id: str) -> "QueueEntry | Awaitable[QueueEntry | None] | None":
        """Atomically remove and return a dead-lettered queue entry."""
        ...


@runtime_checkable
class _EnsureSchemaCapable(Protocol):
    def ensure_schema(self) -> Any: ...


@runtime_checkable
class _ListDlqCapable(Protocol):
    def list_dlq(self, *, limit: int = 100) -> Any: ...


@runtime_checkable
class _ReplayDlqCapable(Protocol):
    def replay_dlq(self, dlq_id: str) -> Any: ...


@runtime_checkable
class _RenewLeaseCapable(Protocol):
    def renew_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> Any: ...


@runtime_checkable
class _HasIdentityCapable(Protocol):
    def has_identity(self, key: str) -> Any: ...


class SqlQueueBackendBase[AsyncStoreT, SyncStoreT](NackMixin):
    """Shared store-backed operations across SQL and document task queue backends."""

    __slots__ = (
        "_auto_create_schema",
        "_caps_store",
        "_caps_sync_store",
        "_claim_id",
        "_config",
        "_owns_store",
        "_owns_sync_store",
        "_schema_async_locks",
        "_schema_ready",
        "_schema_sync_lock",
        "_store",
        "_store_has_ensure_schema",
        "_store_has_has_identity",
        "_store_has_list_dlq",
        "_store_has_pop_dead_letter",
        "_store_has_release",
        "_store_has_renew_lease",
        "_store_has_replay_dlq",
        "_sync_store",
        "_sync_store_factory",
        "_sync_store_has_ensure_schema",
        "_sync_store_lock",
    )

    _async_store_label: str = "AsyncQueueStore"
    _sync_store_label: str = "SyncQueueStore"
    _default_nack_delay_seconds: float = 1.0
    _pass_dead_letter_to_nack: bool = False
    _pass_now_ms_to_promote: bool = False
    _owns_sync_store_on_lazy: bool = True

    _auto_create_schema: bool
    _claim_id: str
    _config: QueueConfig | QueueBackendSettings
    _owns_store: bool
    _owns_sync_store: bool
    _schema_async_locks: SyncLoopShardedResource[asyncio.Lock]
    _schema_ready: bool
    _schema_sync_lock: threading.Lock
    _store: AsyncStoreT | None
    _sync_store: SyncStoreT | None
    _sync_store_factory: Callable[[], SyncStoreT] | None
    _sync_store_lock: threading.Lock

    @property
    def claim_id(self) -> str:
        """Unique per-instance worker claim identifier used for lease fencing."""
        return self._claim_id

    @property
    def store(self) -> AsyncStoreT | None:
        """Active asynchronous native queue store, or ``None`` if unset."""
        return self._store

    @property
    def sync_store(self) -> SyncStoreT | None:
        """Active synchronous native queue store, lazily initialized on first access."""
        return self._get_sync_store()

    @property
    def auto_create_schema(self) -> bool:
        """Whether schema tables and indexes are lazily created on first operation."""
        return self._auto_create_schema

    async def ensure_schema(self) -> None:
        """Ensure backing queue tables and indexes exist."""
        store = self._require_store()
        self._ensure_store_caps(store)
        async with self._schema_async_locks.get():
            if self._store_has_ensure_schema:
                await maybe_await(cast("_EnsureSchemaCapable", store).ensure_schema())
            self._schema_ready = True

    def enqueue_sync(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Enqueue a task envelope synchronously via the bound `SyncQueueStore`."""
        sync_store: Any = self._ensure_ready_sync()
        assigned_id = sync_store.enqueue(envelope_to_queue_entry(envelope))
        if isinstance(assigned_id, str) and assigned_id and assigned_id != envelope.task_id:
            return msgspec.structs.replace(envelope, task_id=assigned_id)
        return envelope

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Insert a task envelope into the backing native queue store."""
        store: Any = await self._ensure_ready()
        assigned_id = await store.enqueue(envelope_to_queue_entry(envelope))
        if isinstance(assigned_id, str) and assigned_id and assigned_id != envelope.task_id:
            return msgspec.structs.replace(envelope, task_id=assigned_id)
        return envelope

    async def dequeue(
        self, lanes: "Sequence[TaskLane]", *, batch_size: int = 1, timeout_seconds: float = 0.0
    ) -> list[TaskEnvelope]:
        """Claim ready task envelopes from the backing native queue store."""
        store: Any = await self._ensure_ready()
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
        store: Any = await self._ensure_ready()
        return bool(
            await store.ack(
                envelope.task_id,
                attempt=envelope.attempt,
                worker_id=self._claim_id,
            )
        )

    async def heartbeat(
        self,
        envelope_or_ids: TaskEnvelope | Sequence[str],
        *,
        worker_id: str | None = None,
        lease_seconds: float | None = None,
    ) -> QueueHeartbeatResult:
        """Extend visibility leases for active claimed tasks and report cancel requests."""
        store: Any = await self._ensure_ready()
        task_ids: Sequence[str] = (
            (envelope_or_ids.task_id,) if isinstance(envelope_or_ids, TaskEnvelope) else envelope_or_ids
        )
        effective_worker_id = worker_id or self._claim_id
        effective_lease = lease_seconds if lease_seconds is not None else self._config.visibility_timeout_seconds
        renew_fn = getattr(store, "renew_claims", None)
        unique_ids = tuple(sorted(tid for tid in dict.fromkeys(task_ids) if tid))
        if not unique_ids:
            return QueueHeartbeatResult()
        if callable(renew_fn):
            renewed = await maybe_await(
                renew_fn(unique_ids, worker_id=effective_worker_id, lease_seconds=effective_lease)
            )
            if isinstance(renewed, QueueHeartbeatResult):
                return renewed
            return QueueHeartbeatResult(
                touched_job_ids=frozenset(getattr(renewed, "touched_job_ids", ())),
                locked_job_ids=frozenset(getattr(renewed, "locked_job_ids", ())),
                missed_job_ids=frozenset(getattr(renewed, "missed_job_ids", ())),
                cancel_requested_job_ids=frozenset(getattr(renewed, "cancel_requested_job_ids", ())),
            )
        hb_fn: Any = getattr(store, "heartbeat", None)
        if not callable(hb_fn):
            return QueueHeartbeatResult(missed_job_ids=frozenset(unique_ids))
        touched_count = int(
            await maybe_await(hb_fn(unique_ids, worker_id=effective_worker_id, lease_seconds=effective_lease))
        )
        if touched_count <= 0:
            return QueueHeartbeatResult(missed_job_ids=frozenset(unique_ids))
        if touched_count >= len(unique_ids):
            return QueueHeartbeatResult(touched_job_ids=frozenset(unique_ids))
        touched: set[str] = set()
        missed: set[str] = set()
        for tid in unique_ids:
            single = int(await maybe_await(hb_fn((tid,), worker_id=effective_worker_id, lease_seconds=effective_lease)))
            if single > 0:
                touched.add(tid)
            else:
                missed.add(tid)
        return QueueHeartbeatResult(
            touched_job_ids=frozenset(touched),
            missed_job_ids=frozenset(missed),
        )

    async def release(self, envelope: TaskEnvelope, *, delay_seconds: float | None = None) -> bool:
        """Return a claimed task to ready status without incrementing attempt."""
        store: Any = await self._ensure_ready()
        if self._store_has_release:
            return bool(
                await store.release(
                    envelope.task_id,
                    attempt=envelope.attempt,
                    worker_id=self._claim_id,
                    delay_seconds=delay_seconds,
                )
            )
        return False

    async def nack_with_status(
        self,
        envelope: TaskEnvelope,
        *,
        error: Exception | str,
        delay_seconds: float | None = None,
        send_to_dlq: bool = False,
    ) -> tuple[bool, DeadLetterEntry | None]:
        """Route a failed task with owner fencing and report whether the settlement succeeded."""
        store: Any = await self._ensure_ready()
        err_type, err_msg = error_type_and_message(error)
        nack_kwargs: dict[str, Any] = {
            "attempt": envelope.attempt,
            "error": f"{err_type}: {err_msg}",
            "worker_id": self._claim_id,
        }
        if send_to_dlq or envelope.attempt >= envelope.max_retries:
            if self._pass_dead_letter_to_nack:
                nack_kwargs["dead_letter"] = True
            nacked = await store.nack(envelope.task_id, retry_delay_s=None, **nack_kwargs)
            if not nacked:
                return False, None
            return True, DeadLetterEntry(
                dlq_id=envelope.task_id,
                envelope=envelope,
                error_type=err_type,
                error_message=err_msg,
                failed_at=time.time(),
            )
        if self._pass_dead_letter_to_nack:
            nack_kwargs["dead_letter"] = False
        nacked = await store.nack(
            envelope.task_id,
            retry_delay_s=self._default_nack_delay_seconds if delay_seconds is None else delay_seconds,
            **nack_kwargs,
        )
        return bool(nacked), None

    async def promote_scheduled(self, *, now: float | None = None, batch_size: int = 100) -> int:
        """Promote due scheduled jobs in the backing native queue store."""
        store: Any = await self._ensure_ready()
        if self._pass_now_ms_to_promote:
            now_ms = int(now * 1000) if now is not None else None
            return int(await store.promote_scheduled(limit=batch_size, now_ms=now_ms))
        return int(await store.promote_scheduled(limit=batch_size))

    async def reap_stale(self, *, lease_seconds: float | None = None, now_ms: int | None = None) -> int:
        """Reap abandoned in-flight claims back to ready or dead-letter status."""
        store: Any = await self._ensure_ready()
        effective_lease = lease_seconds if lease_seconds is not None else self._config.visibility_timeout_seconds
        if now_ms is not None:
            return int(await store.reap_stale(lease_seconds=effective_lease, now_ms=now_ms))
        return int(await store.reap_stale(lease_seconds=effective_lease))

    async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
        """Fetch dead-letter entries from the backing native queue store."""
        store: Any = await self._ensure_ready()
        if self._store_has_list_dlq:
            rows: Sequence[Any] = await maybe_await(store.list_dlq(limit=limit))
            entries: list[DeadLetterEntry] = []
            for row in rows:
                err_type, err_msg = _split_error_text(str(row.get("error") or ""))
                entries.append(
                    DeadLetterEntry(
                        dlq_id=str(row["dlq_id"]),
                        envelope=decode_envelope_bytes(row["payload"]),
                        error_type=err_type,
                        error_message=err_msg,
                        failed_at=int(row["failed_at_ms"]) / 1000.0,
                    )
                )
            return entries
        default_lane = str(getattr(self._config, "default_lane", "io"))
        lanes_to_scan = tuple(dict.fromkeys(("cpu", "io", "agent", default_lane)))
        dead_entries: list[QueueEntry] = []
        for lane_name in lanes_to_scan:
            remaining = limit - len(dead_entries)
            if remaining <= 0:
                break
            dead_entries.extend(await store.list_entries(lane_name, status="dead_letter", limit=remaining))
        now = time.time()
        return [
            DeadLetterEntry(
                dlq_id=de.job_id,
                envelope=decode_entry_envelope(de),
                error_type=(parts := _split_error_text(de.error))[0],
                error_message=parts[1],
                failed_at=(de.completed_at_ms / 1000.0) if de.completed_at_ms is not None else now,
            )
            for de in dead_entries
        ]

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        """Replay a dead-letter task by re-enqueuing it with reset attempt count."""
        store: Any = await self._ensure_ready()
        if self._store_has_replay_dlq:
            payload = await maybe_await(store.replay_dlq(dlq_id))
            if payload is None:
                return None
            env = decode_envelope_bytes(payload)
            return msgspec.structs.replace(env, attempt=1, scheduled_at=None, receipt_handle=None)
        if self._store_has_pop_dead_letter:
            entry = cast("QueueEntry | None", await maybe_await(store.pop_dead_letter(dlq_id)))
        else:
            entry = await store.get_entry(dlq_id)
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
        store: Any = await self._ensure_ready()
        if await store.acquire_lease(lease_key, owner_id=owner_id, ttl_seconds=ttl_seconds):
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
        store: Any = await self._ensure_ready()
        if self._store_has_renew_lease:
            if bool(await maybe_await(store.renew_lease(lease_key, owner_id=owner_id, ttl_seconds=ttl_seconds))):
                return CronLease(
                    lease_key=lease_key,
                    owner_id=owner_id,
                    expires_at=time.time() + ttl_seconds,
                    last_slot=slot,
                )
            return None
        return cast(
            "CronLease | None", await cast("Any", self).acquire_lease(lease_key, owner_id, ttl_seconds, slot=slot)
        )

    async def release_lease(self, lease_key: str, owner_id: str) -> bool:
        """Release a held cron leader lease matching ``owner_id``."""
        store: Any = await self._ensure_ready()
        return bool(await store.release_lease(lease_key, owner_id=owner_id))

    async def get_task(self, task_id: str) -> TaskRecord | dict[str, Any] | None:
        """Retrieve task metadata from the backing native queue store."""
        store: Any = await self._ensure_ready()
        get_task_fn = getattr(store, "get_task", None)
        if callable(get_task_fn):
            return cast("TaskRecord | dict[str, Any] | None", await maybe_await(get_task_fn(task_id)))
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
        store: Any = await self._ensure_ready()
        list_tasks_fn = getattr(store, "list_tasks", None)
        if callable(list_tasks_fn):
            return cast(
                "tuple[list[Any], int]",
                await maybe_await(
                    list_tasks_fn(
                        status=status,
                        queue=queue,
                        lane=lane,
                        task_name=task_name,
                        key=key,
                        limit=limit,
                        offset=offset,
                    )
                ),
            )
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
        store: Any = await self._ensure_ready()
        stats_fn = getattr(store, "get_statistics", None)
        if callable(stats_fn):
            return cast("dict[str, int]", await maybe_await(stats_fn(queue=queue)))
        records, total = await self.list_tasks(queue=queue, limit=100_000, offset=0)
        counts: dict[str, int] = {}
        for rec in records:
            st = rec.status if isinstance(rec, TaskRecord) else str(rec.get("status", "ready"))
            counts[st] = counts.get(st, 0) + 1
        dlq_entries = await self.list_dlq(limit=100_000)
        counts["dlq"] = sum(1 for entry in dlq_entries if queue is None or entry.envelope.queue == queue)
        counts["total"] = total
        return counts

    async def request_cancel(self, task_id: str) -> bool:
        """Flag an active claimed task as cancel-requested in the backing store."""
        store: Any = await self._ensure_ready()
        req_cancel_fn = getattr(store, "request_cancel", None)
        if callable(req_cancel_fn):
            return bool(await maybe_await(req_cancel_fn(task_id)))
        return False

    async def cancel_task(self, task_id: str, include_running: bool = False) -> bool:
        """Cancel a queued task, or request cooperative cancellation for a running task."""
        store: Any = await self._ensure_ready()
        cancel_task_fn = getattr(store, "cancel_task", None)
        if callable(cancel_task_fn):
            return bool(await maybe_await(cancel_task_fn(task_id, include_running=include_running)))
        cancel_fn = getattr(store, "cancel", None)
        if callable(cancel_fn) and bool(await maybe_await(cancel_fn(task_id))):
            return True
        if include_running:
            return await self.request_cancel(task_id)
        return False

    async def cancel_claimed(self, envelope: TaskEnvelope, *, error: str | None = None) -> bool:
        """Cancel an active claim fenced by attempt and this backend's worker claim ID."""
        store: Any = await self._ensure_ready()
        cancel_claimed_fn = getattr(store, "cancel_claimed", None)
        if callable(cancel_claimed_fn):
            return bool(
                await maybe_await(
                    cancel_claimed_fn(
                        envelope.task_id,
                        attempt=envelope.attempt,
                        worker_id=self._claim_id,
                        error=error,
                    )
                )
            )
        return await self.ack(envelope)

    async def retry_task(self, task_id: str) -> TaskEnvelope | None:
        """Re-enqueue a failed or dead-lettered task in the backing native queue store."""
        store: Any = await self._ensure_ready()
        retry_fn = getattr(store, "retry_task", None)
        if callable(retry_fn):
            payload = await maybe_await(retry_fn(task_id))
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
        store: Any = await self._ensure_ready()
        purge_fn: Any = getattr(store, "purge_terminal", None)
        if callable(purge_fn):
            return int(await maybe_await(purge_fn(older_than_seconds=older_than_seconds, limit=limit)))
        cleanup_fn: Any = getattr(store, "cleanup_terminal", None)
        if callable(cleanup_fn):
            before_ms = int((time.time() - (older_than_seconds or 0.0)) * 1000)
            return int(await maybe_await(cleanup_fn(before_ms=before_ms, limit=limit)))
        return 0

    async def astore_result(self, record: TaskResultRecord) -> None:
        """Persist a task execution result in the backing native store when supported."""
        store: Any = await self._ensure_ready()
        store_fn = getattr(store, "store_result", None)
        if callable(store_fn) and record.result is not None:
            payload = record.result if isinstance(record.result, bytes) else encode_json_bytes(record.result)
            await maybe_await(store_fn(record.task_id, payload))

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
        completed_ms = task.get("completed_at_ms")
        return TaskResultRecord(
            task_id=str(task["task_id"]),
            status=str(task["status"]),
            result=decode_queue_result(task.get("result")),
            error=str(task["error"]) if task.get("error") is not None else None,
            completed_at=(int(completed_ms) / 1000.0) if completed_ms is not None else 0.0,
        )

    async def reserve_identity(
        self,
        key: str,
        task_id: str,
        *,
        task_name: str = "",
        ttl_seconds: float | None = None,
        expires_at_ms: int | None = None,
    ) -> bool:
        """Reserve the task identity unless another job owns it."""
        store: Any = await self._ensure_ready()
        kwargs: dict[str, Any] = {"job_id": task_id, "task_name": task_name, "ttl_seconds": ttl_seconds}
        if expires_at_ms is not None:
            kwargs["expires_at_ms"] = expires_at_ms
        existing = await store.reserve_identity(key, **kwargs)
        return existing is None

    async def has_identity(self, key: str) -> bool:
        """Return whether a reservation is active in the backing store."""
        store: Any = await self._ensure_ready()
        if self._store_has_has_identity:
            return bool(await maybe_await(store.has_identity(key)))
        return await store.get_reservation(key) is not None

    async def reset_identity(self, key: str, *, expected_task_id: str | None = None) -> bool:
        """Release a reservation only if the requested owner still holds it."""
        store: Any = await self._ensure_ready()
        return bool(await store.reset_identity(key, expected_job_id=expected_task_id))

    async def on_drain(self) -> None:
        """Optional drain lifecycle hook invoked when a worker enters lame-duck shutdown."""
        return

    async def close(self) -> None:
        """Close backing queue stores owned by this backend, leaving caller-owned resources open."""
        with self._sync_store_lock:
            self._sync_store_factory = None
            close_sync = self._owns_sync_store and self._sync_store is not None
            if close_sync:
                self._owns_sync_store = False
        close_async = self._owns_store and self._store is not None
        if close_async:
            self._owns_store = False
        try:
            if close_async and self._store is not None:
                await cast("Any", self._store).aclose()
        finally:
            if close_sync:
                self._close_owned_sync_store()

    def _init_base(
        self,
        config: QueueConfig | QueueBackendSettings | None,
        *,
        default_backend_url: str = "memory://",
        auto_create_schema: bool = False,
    ) -> None:
        self._config = config or QueueConfig(backend_url=default_backend_url)
        self._claim_id = make_claim_id(self._config.consumer_name)
        self._store = None
        self._sync_store = None
        self._owns_store = False
        self._owns_sync_store = False
        self._sync_store_factory = None
        self._sync_store_lock = threading.Lock()
        self._auto_create_schema = bool(auto_create_schema)
        self._schema_ready = not self._auto_create_schema
        self._schema_sync_lock = threading.Lock()
        self._schema_async_locks = SyncLoopShardedResource(asyncio.Lock)
        self._caps_store: Any = None
        self._caps_sync_store: Any = None
        self._store_has_ensure_schema = False
        self._store_has_list_dlq = False
        self._store_has_replay_dlq = False
        self._store_has_renew_lease = False
        self._store_has_has_identity = False
        self._store_has_release = False
        self._store_has_pop_dead_letter = False
        self._sync_store_has_ensure_schema = False

    def _ensure_store_caps(self, store: AsyncStoreT) -> None:
        if store is self._caps_store:
            return
        self._caps_store = store
        self._store_has_ensure_schema = isinstance(store, _EnsureSchemaCapable)
        self._store_has_list_dlq = isinstance(store, _ListDlqCapable)
        self._store_has_replay_dlq = isinstance(store, _ReplayDlqCapable)
        self._store_has_renew_lease = isinstance(store, _RenewLeaseCapable)
        self._store_has_has_identity = isinstance(store, _HasIdentityCapable)
        self._store_has_release = isinstance(store, AsyncQueueReleaseCapable)
        self._store_has_pop_dead_letter = isinstance(store, _DeadLetterPopCapable)

    def _ensure_sync_store_caps(self, sync_store: SyncStoreT) -> None:
        if sync_store is self._caps_sync_store:
            return
        self._caps_sync_store = sync_store
        self._sync_store_has_ensure_schema = isinstance(sync_store, _EnsureSchemaCapable)

    def _bind_remote_backend(
        self,
        *,
        store: AsyncStoreT | None,
        sync_store: SyncStoreT | None,
        driver: Any,
        sync_driver: Any,
        make_async_store: Callable[[Any], AsyncStoreT],
        make_sync_store: Callable[[Any], SyncStoreT],
        native_module: str,
        extra_package: str,
        extra: str,
        explicit_config: Any,
        raw_dsn: str,
        empty_schemes: tuple[str, ...],
        config_factory: Callable[[str], Any],
        error_message: str,
        async_driver_factory: Callable[[Any], Any],
        sync_driver_factory: Callable[[Any], Any],
        strip_dsn: bool = True,
        require_scheme_prefix: bool = True,
    ) -> Any:
        def _resolve_config() -> Any:
            dsn = raw_dsn.strip() if strip_dsn else raw_dsn
            lower_dsn = dsn.lower() if strip_dsn else dsn
            scheme_invalid = (
                require_scheme_prefix and explicit_config is None and not lower_dsn.startswith(empty_schemes)
            )
            if not dsn or lower_dsn in empty_schemes or scheme_invalid:
                raise ImproperConfigurationError(error_message)
            return explicit_config if explicit_config is not None else config_factory(dsn)

        return self._bind_remote_stores(
            store=store,
            sync_store=sync_store,
            driver=driver,
            sync_driver=sync_driver,
            make_async_store=make_async_store,
            make_sync_store=make_sync_store,
            native_module=native_module,
            extra_package=extra_package,
            extra=extra,
            resolve_config=_resolve_config,
            async_driver_factory=async_driver_factory,
            sync_driver_factory=sync_driver_factory,
        )

    def _bind_embedded_stores(
        self,
        store: Any,
        sync_store: Any,
        *,
        async_store_cls: type[Any],
        sync_store_cls: type[Any],
        sync_driver_cls: type[Any],
        table_attrs: tuple[str, ...],
        to_sync_driver: Callable[[Any, Any], Any],
        to_async_driver: Callable[[Any], Any],
        set_config: Callable[[Any], None] | None = None,
    ) -> None:
        if isinstance(store, sync_store_cls):
            self._sync_store = cast("SyncStoreT", store)
            table_kwargs = {attr: getattr(store, attr) for attr in table_attrs}
            store_driver = store._driver
            async_drv = to_async_driver(store_driver)
            if async_drv is not None:
                self._store = cast("AsyncStoreT", async_store_cls(async_drv, **table_kwargs))
            if set_config is not None:
                set_config(store_driver.config)
            return
        self._store = store
        if sync_store is not None:
            self._sync_store = sync_store
        elif isinstance(store, async_store_cls):
            table_kwargs = {attr: getattr(store, attr) for attr in table_attrs}
            store_driver = store._driver
            sync_drv = to_sync_driver(store_driver, sync_driver_cls)
            if sync_drv is not None:
                self._sync_store = cast("SyncStoreT", sync_store_cls(sync_drv, **table_kwargs))
            if set_config is not None:
                set_config(store_driver.config)

    def _bind_embedded_drivers(
        self,
        driver: Any,
        sync_driver: Any,
        *,
        async_store_cls: type[Any],
        sync_store_cls: type[Any],
        sync_driver_cls: type[Any],
        to_sync_driver: Callable[[Any, Any], Any],
        to_async_driver: Callable[[Any], Any],
        set_config: Callable[[Any], None],
    ) -> None:
        if isinstance(driver, sync_driver_cls):
            self._sync_store = cast("SyncStoreT", sync_store_cls(driver))
            async_drv = to_async_driver(driver)
            if async_drv is not None:
                self._store = cast("AsyncStoreT", async_store_cls(async_drv))
            set_config(driver.config)
            return
        if driver is not None:
            self._store = cast("AsyncStoreT", async_store_cls(driver))
            cfg = getattr(driver, "config", None)
            if cfg is not None:
                set_config(cfg)
            if sync_driver is not None:
                self._sync_store = cast("SyncStoreT", sync_store_cls(sync_driver))
            else:
                sync_drv = to_sync_driver(driver, sync_driver_cls)
                if sync_drv is not None:
                    self._sync_store = cast("SyncStoreT", sync_store_cls(sync_drv))
            return
        if sync_driver is not None:
            self._sync_store = cast("SyncStoreT", sync_store_cls(sync_driver))
            cfg = getattr(sync_driver, "config", None)
            if cfg is not None:
                set_config(cfg)
            async_drv = to_async_driver(sync_driver)
            if async_drv is not None:
                self._store = cast("AsyncStoreT", async_store_cls(async_drv))

    def _bind_remote_stores(
        self,
        *,
        store: AsyncStoreT | None,
        sync_store: SyncStoreT | None,
        driver: Any,
        sync_driver: Any,
        make_async_store: Callable[[Any], AsyncStoreT],
        make_sync_store: Callable[[Any], SyncStoreT],
        native_module: str,
        extra_package: str,
        extra: str,
        resolve_config: Callable[[], Any],
        async_driver_factory: Callable[[Any], Any],
        sync_driver_factory: Callable[[Any], Any],
    ) -> Any:
        if store is not None or sync_store is not None:
            self._store = store
            self._sync_store = sync_store
            return None
        if driver is not None or sync_driver is not None:
            self._store = make_async_store(driver) if driver is not None else None
            self._sync_store = make_sync_store(sync_driver) if sync_driver is not None else None
            return None
        ensure_module(native_module, package=extra_package, extra=extra)
        resolved_cfg = resolve_config()
        async_drv = async_driver_factory(resolved_cfg)
        self._store = make_async_store(async_drv)
        self._owns_store = True
        self._sync_store_factory = lambda: make_sync_store(sync_driver_factory(resolved_cfg))
        return resolved_cfg

    def _close_owned_sync_store(self) -> None:
        if self._sync_store is not None:
            cast("Any", self._sync_store).close()

    def _get_sync_store(self) -> SyncStoreT | None:
        if self._sync_store is not None:
            return self._sync_store
        factory = self._sync_store_factory
        if factory is None:
            return None
        with self._sync_store_lock:
            if self._sync_store is None:
                pending_factory = self._sync_store_factory
                if pending_factory is not None:
                    self._sync_store = pending_factory()
                    self._owns_sync_store = self._owns_sync_store_on_lazy
                    self._sync_store_factory = None
            return self._sync_store

    async def _ensure_ready(self) -> AsyncStoreT:
        store = self._require_store()
        self._ensure_store_caps(store)
        if not self._schema_ready:
            async with self._schema_async_locks.get():
                if not self._schema_ready:
                    if self._store_has_ensure_schema:
                        await maybe_await(cast("_EnsureSchemaCapable", store).ensure_schema())
                    self._schema_ready = True
        return store

    def _ensure_ready_sync(self) -> SyncStoreT:
        sync_store = self._require_sync_store()
        self._ensure_sync_store_caps(sync_store)
        if not self._schema_ready:
            with self._schema_sync_lock:
                if not self._schema_ready:
                    if self._sync_store_has_ensure_schema:
                        cast("_EnsureSchemaCapable", sync_store).ensure_schema()
                    self._schema_ready = True
        return sync_store

    def _require_store(self) -> AsyncStoreT:
        if self._store is None:
            msg = f"Asynchronous queue operations require a configured {self._async_store_label}"
            raise ImproperConfigurationError(msg)
        return self._store

    def _require_sync_store(self) -> SyncStoreT:
        sync_store = self._get_sync_store()
        if sync_store is None:
            msg = f"Synchronous enqueue requires a configured {self._sync_store_label}"
            raise ImproperConfigurationError(msg)
        return sync_store

    @staticmethod
    def _normalize_embedded_init_config[ConfigT](
        config: QueueConfig | QueueBackendSettings | ConfigT | str | os.PathLike[str] | None,
        dsn: str | os.PathLike[str] | None,
        embedded_config: ConfigT | None,
        config_cls: type[ConfigT],
        format_dsn: Callable[[Any], str],
    ) -> tuple[QueueConfig | QueueBackendSettings | None, ConfigT | None, str | None]:
        """Normalize positional config, DSN, and embedded DB config into canonical components."""
        resolved_dsn = os.fspath(dsn) if dsn is not None else None
        resolved_embedded = embedded_config
        if isinstance(config, config_cls):
            resolved_embedded = config
            return None, resolved_embedded, resolved_dsn or format_dsn(config)
        if isinstance(config, (str, os.PathLike)):
            return None, resolved_embedded, resolved_dsn or os.fspath(config)
        return cast("QueueConfig | QueueBackendSettings | None", config), resolved_embedded, resolved_dsn


def _split_error_text(error: str | None) -> tuple[str, str]:
    if error and ": " in error:
        err_type, err_msg = error.split(": ", 1)
        return err_type, err_msg
    if error:
        return "DeadLetterError", error
    return "DeadLetterError", "Job exceeded max retries"


def _entry_to_task_record(entry: QueueEntry, *, status_override: str | None = None) -> TaskRecord:
    env = decode_entry_envelope(entry)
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
        result=decode_queue_result(entry.result),
        error=entry.error,
        envelope=env,
        metadata=dict(env.metadata),
    )


if TYPE_CHECKING:
    _ = SqlQueueBackendBase
