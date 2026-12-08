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
    sched_ms = int(envelope.scheduled_at * 1000) if envelope.scheduled_at is not None else None
    return QueueEntry(
        job_id=envelope.task_id,
        queue=envelope.lane,
        task_name=envelope.task_name,
        payload=encode_json_bytes(envelope),
        attempt=envelope.attempt,
        max_attempts=envelope.max_retries,
        scheduled_at_ms=sched_ms,
        headers=headers,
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
