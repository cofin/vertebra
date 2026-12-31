"""Aggregated queue backend exports and first-party shared-memory queue implementation."""

import asyncio
import time
import urllib.parse
import uuid
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra._vertebra import SharedQueue
from vertebra.db.driver.capabilities import QueueHeartbeatResult
from vertebra.framework.queues.base import (
    TERMINAL_STATUSES,
    CronLease,
    DeadLetterEntry,
    QueueBackend,
    QueueBackendSettings,
    QueueConfig,
    TaskEnvelope,
    TaskLane,
    TaskRecord,
    TaskResultRecord,
    TaskRetryPolicy,
)
from vertebra.utils.module_loader import lazy_exports
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.framework.queues.backends.memory import MemoryQueueBackend
    from vertebra.framework.queues.backends.oracle import OracleQueueBackend
    from vertebra.framework.queues.backends.postgres import PostgreSQLQueueBackend
    from vertebra.framework.queues.backends.redis import RedisQueueBackend
    from vertebra.framework.queues.backends.spanner import SpannerQueueBackend
    from vertebra.framework.queues.backends.sqlite import SQLiteQueueBackend
    from vertebra.framework.queues.backends.valkey import ValkeyQueueBackend

__all__ = (
    "MemoryQueueBackend",
    "NackMixin",
    "OracleQueueBackend",
    "PostgreSQLQueueBackend",
    "QueueBackend",
    "RedisQueueBackend",
    "SQLiteQueueBackend",
    "SharedQueueBackend",
    "SpannerQueueBackend",
    "ValkeyQueueBackend",
    "cas_delete_fenced_record",
    "cas_record_update",
    "drain_ring_wakeups",
    "emit_ring_wakeup",
)

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "MemoryQueueBackend": ("vertebra.framework.queues.backends.memory", "MemoryQueueBackend"),
    "OracleQueueBackend": ("vertebra.framework.queues.backends.oracle", "OracleQueueBackend"),
    "PostgreSQLQueueBackend": ("vertebra.framework.queues.backends.postgres", "PostgreSQLQueueBackend"),
    "RedisQueueBackend": ("vertebra.framework.queues.backends.redis", "RedisQueueBackend"),
    "SQLiteQueueBackend": ("vertebra.framework.queues.backends.sqlite", "SQLiteQueueBackend"),
    "SpannerQueueBackend": ("vertebra.framework.queues.backends.spanner", "SpannerQueueBackend"),
    "ValkeyQueueBackend": ("vertebra.framework.queues.backends.valkey", "ValkeyQueueBackend"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)


def emit_ring_wakeup(ring: SharedQueue) -> None:
    """Signal a waiting worker even when the ring has no free slots."""
    try:
        ring.push(b"\x01")
    except OverflowError:
        ring.wake(False)


def drain_ring_wakeups(ring: SharedQueue) -> None:
    """Consume all pending wakeups."""
    while ring.pop() is not None:
        pass


def cas_record_update[T](
    ring: SharedQueue,
    rec_key: str,
    *,
    decode: Callable[[bytes], T],
    encode: Callable[[T], bytes],
    mutate: Callable[[T], bool],
    max_attempts: int = 4,
) -> T | None:
    """Apply a mutation to the latest record, retrying only concurrent writes."""
    for _ in range(max_attempts):
        raw = ring.get_record(rec_key)
        if raw is None:
            return None
        record = decode(raw)
        if not mutate(record):
            return None
        if ring.cas_record(rec_key, raw, encode(record)):
            return record
    return None


def cas_delete_fenced_record(
    ring: SharedQueue,
    rec_key: str,
    *,
    matches: Callable[[bytes], bool] | None = None,
) -> bool:
    """Delete only the record version that passed the ownership check."""
    raw = ring.get_record(rec_key)
    if raw is None or (matches is not None and not matches(raw)):
        return False
    return ring.cas_record(rec_key, raw, None)


class NackMixin:
    """Shared ``nack`` wrapper delegating to ``nack_with_status``."""

    __slots__ = ()

    if TYPE_CHECKING:

        async def nack_with_status(
            self,
            envelope: TaskEnvelope,
            *,
            error: Exception | str,
            delay_seconds: float | None = None,
            send_to_dlq: bool = False,
        ) -> tuple[bool, DeadLetterEntry | None]: ...

    async def nack(
        self,
        envelope: TaskEnvelope,
        *,
        error: Exception | str,
        delay_seconds: float | None = None,
        send_to_dlq: bool = False,
    ) -> DeadLetterEntry | None:
        """Negatively acknowledge a task envelope and return any dead-letter entry."""
        _, entry = await self.nack_with_status(
            envelope,
            error=error,
            delay_seconds=delay_seconds,
            send_to_dlq=send_to_dlq,
        )
        return entry


class SharedQueueBackend(NackMixin):
    """First-party shared-memory queue backend backed by Rust SharedQueue."""

    __slots__ = (
        "_capacity",
        "_config",
        "_ring",
        "_ring_name",
        "_slot_bytes",
        "_spill_dir",
        "_visibility_timeout_seconds",
    )

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | None = None,
        *,
        ring_name: str | None = None,
        capacity: int | None = None,
        slot_bytes: int | None = None,
        spill_dir: str | None = None,
    ) -> None:
        """Initialize the shared-memory queue backend with cross-process ring storage."""
        self._config = config or QueueBackendSettings(kind="shm")
        self._ring_name = self._resolve_ring_name(self._config, ring_name)
        resolved_capacity, resolved_slot_bytes, resolved_spill_dir = self._resolve_ring_settings(
            self._config,
            capacity=capacity,
            slot_bytes=slot_bytes,
            spill_dir=spill_dir,
        )
        self._capacity = resolved_capacity
        self._slot_bytes = resolved_slot_bytes
        self._spill_dir = resolved_spill_dir
        self._ring: SharedQueue | None = SharedQueue(
            self._ring_name,
            capacity=self._capacity,
            slot_bytes=self._slot_bytes,
            spill_dir=self._spill_dir,
        )
        self._visibility_timeout_seconds = self._config.visibility_timeout_seconds

    @property
    def ring_name(self) -> str:
        """Logical shared-memory ring name."""
        return self._ring_name

    @property
    def capacity(self) -> int:
        """Configured ring and record slot capacity."""
        return self._capacity

    @property
    def slot_bytes(self) -> int:
        """Configured inline payload byte limit per ring and record slot."""
        return self._slot_bytes

    @property
    def spill_dir(self) -> str | None:
        """Configured directory path for oversized payload spill files, if any."""
        return self._spill_dir

    @property
    def ring(self) -> SharedQueue:
        """Active SharedQueue handle, reopening automatically if closed."""
        if self._ring is None:
            self._ring = SharedQueue(
                self._ring_name,
                capacity=self._capacity,
                slot_bytes=self._slot_bytes,
                spill_dir=self._spill_dir,
            )
        return self._ring

    @property
    def visibility_timeout_seconds(self) -> float:
        """Claimed task visibility lease duration in seconds."""
        return self._visibility_timeout_seconds

    def enqueue_sync(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Synchronously enqueue an envelope into cross-process SHM storage, waking waiters when due."""
        ring = self.ring
        if envelope.idempotency_key:
            idem_key = f"idem:{envelope.idempotency_key}"
            reserved = ring.cas_record(
                idem_key,
                None,
                envelope.task_id.encode("utf-8"),
            )
            if not reserved:
                existing_id_raw = ring.get_record(idem_key)
                if existing_id_raw is not None:
                    existing_id = existing_id_raw.decode("utf-8")
                    existing_raw = ring.get_record(f"task:{existing_id}")
                    if existing_raw is not None:
                        decoded = decode_json(existing_raw)
                        if isinstance(decoded, dict):
                            return self._dict_to_envelope(decoded)
                    return msgspec.structs.replace(envelope, task_id=existing_id)
                return envelope

        now = time.time()
        is_scheduled = envelope.scheduled_at is not None and envelope.scheduled_at > now
        status = "scheduled" if is_scheduled else "ready"
        payload = self._envelope_to_dict(envelope, status=status, seq=time.time_ns(), expires_at=envelope.expires_at)
        ring.put_record(f"task:{envelope.task_id}", encode_json_bytes(payload))
        if not is_scheduled:
            self._emit_wakeup()
        return envelope

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Enqueue an envelope into cross-process SHM storage, waking waiters when due."""
        return self.enqueue_sync(envelope)

    async def dequeue(
        self,
        lanes: "Sequence[TaskLane]",
        *,
        batch_size: int = 1,
        timeout_seconds: float = 0.0,
    ) -> list[TaskEnvelope]:
        """Claim ready tasks across lanes with atomic cross-process CAS fencing."""
        ring = self.ring
        now = time.time()
        claimed: list[TaskEnvelope] = []
        target_lanes = set(lanes) if lanes else set(_VALID_LANES)

        expired: list[tuple[str, bytes, dict[str, Any]]] = []
        due_scheduled: list[tuple[str, bytes, dict[str, Any]]] = []
        ready_by_lane: dict[str, list[tuple[str, bytes, dict[str, Any]]]] = {lane: [] for lane in lanes}

        for rec_key, raw in ring.list_records("task:"):
            decoded = decode_json(raw)
            if not isinstance(decoded, dict):
                continue
            status = decoded.get("status")
            if status == "in_flight":
                if (decoded.get("locked_until") or 0.0) <= now and str(decoded.get("lane", "io")) in target_lanes:
                    expired.append((rec_key, raw, decoded))
            elif status == "scheduled":
                sched = decoded.get("scheduled_at")
                if sched is not None and float(sched) <= now:
                    due_scheduled.append((rec_key, raw, decoded))
            elif status == "ready":
                lane_bucket = ready_by_lane.get(str(decoded.get("lane", "io")))
                if lane_bucket is not None:
                    lane_bucket.append((rec_key, raw, decoded))

        promoted_keys: set[str] = set()
        if due_scheduled:
            due_scheduled.sort(key=lambda item: (float(item[2].get("scheduled_at") or 0.0), item[0]))
            for rec_key, raw, data in due_scheduled[:100]:
                data["status"] = "ready"
                promoted_raw = encode_json_bytes(data)
                if ring.cas_record(rec_key, raw, promoted_raw):
                    promoted_keys.add(rec_key)
                    lane_bucket = ready_by_lane.get(str(data.get("lane", "io")))
                    if lane_bucket is not None:
                        lane_bucket.append((rec_key, promoted_raw, data))

        claimed_keys: set[str] = set()
        if expired:
            expired.sort(
                key=lambda item: (float(item[2].get("locked_until") or 0.0), int(item[2].get("seq") or 0), item[0])
            )
            for rec_key, raw, data in expired:
                if len(claimed) >= batch_size:
                    break
                expires_at = data.get("expires_at")
                if expires_at is not None and float(expires_at) <= now:
                    ring.cas_record(rec_key, raw, None)
                    continue
                current_attempt = int(data.get("attempt", 1))
                max_retries = int(data.get("max_retries", 3))
                if current_attempt >= max_retries:
                    if ring.cas_record(rec_key, raw, None):
                        dlq_id = uuid.uuid4().hex
                        dlq_env = self._dict_to_envelope(data, receipt_handle=None)
                        dlq_payload = {
                            "dlq_id": dlq_id,
                            "envelope": self._envelope_to_dict(dlq_env, status="dlq", seq=0),
                            "error_type": "VisibilityTimeoutExpired",
                            "error_message": f"Visibility timeout expired after {current_attempt} attempts",
                            "failed_at": now,
                        }
                        ring.put_record(f"dlq:{dlq_id}", encode_json_bytes(dlq_payload))
                    continue
                new_handle = uuid.uuid4().hex
                new_attempt = current_attempt + 1
                reclaimed_env = self._dict_to_envelope(data, receipt_handle=new_handle, attempt=new_attempt)
                updated = self._envelope_to_dict(
                    reclaimed_env,
                    status="in_flight",
                    seq=int(data.get("seq") or 0),
                    locked_until=now + self._visibility_timeout_seconds,
                    expires_at=data.get("expires_at"),
                )
                if ring.cas_record(rec_key, raw, encode_json_bytes(updated)):
                    claimed.append(reclaimed_env)
                    claimed_keys.add(rec_key)

        for lane in lanes:
            if len(claimed) >= batch_size:
                break
            lane_ready = ready_by_lane[lane]
            if not lane_ready:
                continue
            lane_ready.sort(
                key=lambda item: (-int(item[2].get("priority") or 0), int(item[2].get("seq") or 0), item[0])
            )
            for rec_key, raw, data in lane_ready:
                if len(claimed) >= batch_size:
                    break
                handle = uuid.uuid4().hex
                active_env = self._dict_to_envelope(data, receipt_handle=handle)
                updated = self._envelope_to_dict(
                    active_env,
                    status="in_flight",
                    seq=int(data.get("seq") or 0),
                    locked_until=now + self._visibility_timeout_seconds,
                    expires_at=data.get("expires_at"),
                )
                if ring.cas_record(rec_key, raw, encode_json_bytes(updated)):
                    claimed.append(active_env)
                    claimed_keys.add(rec_key)

        if promoted_keys - claimed_keys:
            self._emit_wakeup()

        if not claimed and timeout_seconds > 0.0:
            deadline = time.monotonic() + timeout_seconds
            while True:
                remaining_ms = int((deadline - time.monotonic()) * 1000)
                if remaining_ms <= 0:
                    return []
                slice_ms = min(remaining_ms, 50)
                woke = await asyncio.to_thread(ring.wait, slice_ms)
                if woke:
                    self._drain_wakeups()
                    retried = await self.dequeue(lanes, batch_size=batch_size, timeout_seconds=0.0)
                    if retried:
                        return retried
                if time.monotonic() >= deadline:
                    return await self.dequeue(lanes, batch_size=batch_size, timeout_seconds=0.0)

        return claimed

    async def heartbeat(
        self,
        envelope_or_ids: TaskEnvelope | Sequence[str],
        *,
        lease_seconds: float | None = None,
    ) -> QueueHeartbeatResult:
        """Extend visibility leases in SHM and report active, missed, and cancel-requested tasks."""
        ttl = self._visibility_timeout_seconds if lease_seconds is None else lease_seconds
        if isinstance(envelope_or_ids, TaskEnvelope):
            task_id = envelope_or_ids.task_id
            if not envelope_or_ids.receipt_handle:
                return QueueHeartbeatResult(missed_job_ids=frozenset({task_id}))

            def extend_owned(data: object) -> bool:
                if (
                    not isinstance(data, dict)
                    or data.get("status") != "in_flight"
                    or data.get("receipt_handle") != envelope_or_ids.receipt_handle
                ):
                    return False
                data["locked_until"] = time.time() + ttl
                return True

            updated = cas_record_update(
                self.ring,
                f"task:{task_id}",
                decode=decode_json,
                encode=encode_json_bytes,
                mutate=extend_owned,
            )
            if updated is None:
                return QueueHeartbeatResult(missed_job_ids=frozenset({task_id}))
            cancelled = frozenset({task_id}) if bool(updated.get("cancel_requested")) else frozenset()
            return QueueHeartbeatResult(
                touched_job_ids=frozenset({task_id}),
                cancel_requested_job_ids=cancelled,
            )

        task_ids: tuple[str, ...] = (
            (envelope_or_ids,)
            if isinstance(envelope_or_ids, str)
            else tuple(dict.fromkeys(str(tid) for tid in envelope_or_ids if tid))
        )
        if not task_ids:
            return QueueHeartbeatResult()

        touched: set[str] = set()
        missed: set[str] = set()
        cancel_requested: set[str] = set()
        for tid in task_ids:

            def extend_active(data: object) -> bool:
                if not isinstance(data, dict) or data.get("status") != "in_flight":
                    return False
                data["locked_until"] = time.time() + ttl
                return True

            updated = cas_record_update(
                self.ring,
                f"task:{tid}",
                decode=decode_json,
                encode=encode_json_bytes,
                mutate=extend_active,
            )
            if updated is None:
                missed.add(tid)
            else:
                touched.add(tid)
                if bool(updated.get("cancel_requested")):
                    cancel_requested.add(tid)

        return QueueHeartbeatResult(
            touched_job_ids=frozenset(touched),
            missed_job_ids=frozenset(missed),
            cancel_requested_job_ids=frozenset(cancel_requested),
        )

    async def request_cancel(self, task_id: str) -> bool:
        """Flag an in-flight SHM task as cancel-requested via atomic CAS update."""
        if not task_id:
            return False

        def mark_cancel(data: object) -> bool:
            if not isinstance(data, dict) or data.get("status") != "in_flight":
                return False
            data["cancel_requested"] = True
            return True

        return (
            cas_record_update(
                self.ring,
                f"task:{task_id}",
                decode=decode_json,
                encode=encode_json_bytes,
                mutate=mark_cancel,
            )
            is not None
        )

    async def ack(self, envelope: TaskEnvelope) -> bool:
        """Acknowledge completed task by fenced CAS deletion of in-flight SHM record."""
        if not envelope.receipt_handle:
            return False

        def owns_task(raw: bytes) -> bool:
            data = decode_json(raw)
            return isinstance(data, dict) and data.get("receipt_handle") == envelope.receipt_handle

        return cas_delete_fenced_record(self.ring, f"task:{envelope.task_id}", matches=owns_task)

    async def release(
        self,
        envelope: TaskEnvelope,
        *,
        delay_seconds: float | None = None,
    ) -> bool:
        """Release a claimed SHM task back to ready or scheduled status without incrementing attempt."""
        if not envelope.receipt_handle:
            return False
        ring = self.ring
        rec_key = f"task:{envelope.task_id}"
        raw = ring.get_record(rec_key)
        if raw is None:
            return False
        data = decode_json(raw)
        if (
            not isinstance(data, dict)
            or data.get("status") != "in_flight"
            or data.get("receipt_handle") != envelope.receipt_handle
        ):
            return False
        now = time.time()
        has_delay = delay_seconds is not None and delay_seconds > 0.0
        sched_at = now + delay_seconds if has_delay and delay_seconds is not None else None
        released_env = TaskEnvelope(
            task_id=envelope.task_id,
            task_name=envelope.task_name,
            lane=envelope.lane,
            args=envelope.args,
            kwargs=envelope.kwargs,
            attempt=envelope.attempt,
            max_retries=envelope.max_retries,
            enqueued_at=envelope.enqueued_at,
            scheduled_at=sched_at,
            idempotency_key=envelope.idempotency_key,
            traceparent=envelope.traceparent,
            receipt_handle=None,
            priority=envelope.priority,
            queue=envelope.queue,
            expires_at=envelope.expires_at,
            metadata=dict(envelope.metadata),
            retry_policy=envelope.retry_policy,
        )
        new_status = "scheduled" if has_delay else "ready"
        new_payload = self._envelope_to_dict(
            released_env,
            status=new_status,
            seq=int(data.get("seq") or time.time_ns()),
            expires_at=data.get("expires_at"),
        )
        if not ring.cas_record(rec_key, raw, encode_json_bytes(new_payload)):
            return False
        if not has_delay:
            self._emit_wakeup()
        return True

    async def nack_with_status(
        self,
        envelope: TaskEnvelope,
        *,
        error: Exception | str,
        delay_seconds: float | None = None,
        send_to_dlq: bool = False,
    ) -> tuple[bool, DeadLetterEntry | None]:
        """Negatively acknowledge task with fenced CAS and report whether settlement succeeded."""
        ring = self.ring
        rec_key = f"task:{envelope.task_id}"
        raw = ring.get_record(rec_key)
        if raw is None:
            return False, None
        data = decode_json(raw)
        if isinstance(data, dict) and envelope.receipt_handle and data.get("receipt_handle") != envelope.receipt_handle:
            return False, None

        err_type = type(error).__name__ if isinstance(error, Exception) else "TaskExecutionError"
        err_msg = str(error)

        if send_to_dlq or envelope.attempt >= envelope.max_retries:
            if not ring.cas_record(rec_key, raw, None):
                return False, None
            dlq_id = uuid.uuid4().hex
            entry = DeadLetterEntry(
                dlq_id=dlq_id,
                envelope=envelope,
                error_type=err_type,
                error_message=err_msg,
                failed_at=time.time(),
            )
            dlq_payload = {
                "dlq_id": dlq_id,
                "envelope": self._envelope_to_dict(envelope, status="dlq", seq=0),
                "error_type": err_type,
                "error_message": err_msg,
                "failed_at": entry.failed_at,
            }
            ring.put_record(f"dlq:{dlq_id}", encode_json_bytes(dlq_payload))
            return True, entry

        retry_attempt = envelope.attempt + 1
        now = time.time()
        has_delay = delay_seconds is not None and delay_seconds > 0.0
        sched_at = now + delay_seconds if has_delay and delay_seconds is not None else None
        rescheduled_env = TaskEnvelope(
            task_id=envelope.task_id,
            task_name=envelope.task_name,
            lane=envelope.lane,
            args=envelope.args,
            kwargs=envelope.kwargs,
            attempt=retry_attempt,
            max_retries=envelope.max_retries,
            enqueued_at=envelope.enqueued_at,
            scheduled_at=sched_at,
            idempotency_key=envelope.idempotency_key,
            traceparent=envelope.traceparent,
            receipt_handle=None,
            priority=envelope.priority,
            queue=envelope.queue,
            expires_at=envelope.expires_at,
            metadata=dict(envelope.metadata),
            retry_policy=envelope.retry_policy,
        )
        new_status = "scheduled" if has_delay else "ready"
        new_payload = self._envelope_to_dict(
            rescheduled_env,
            status=new_status,
            seq=time.time_ns(),
            expires_at=rescheduled_env.expires_at,
        )
        new_bytes = encode_json_bytes(new_payload)
        if not ring.cas_record(rec_key, raw, new_bytes):
            return False, None
        if not has_delay:
            self._emit_wakeup()
        return True, None

    async def promote_scheduled(self, *, now: float | None = None, batch_size: int = 100) -> int:
        """Promote due scheduled envelopes to ready status in SHM."""
        current_time = now if now is not None else time.time()
        ring = self.ring
        promoted = 0
        candidates: list[tuple[str, bytes, dict[str, Any]]] = []
        for rec_key, raw in ring.list_records("task:"):
            data = decode_json(raw)
            if not isinstance(data, dict):
                continue
            if data.get("status") == "scheduled":
                sched = data.get("scheduled_at")
                if sched is not None and float(sched) <= current_time:
                    candidates.append((rec_key, raw, data))
        candidates.sort(key=lambda item: (float(item[2].get("scheduled_at") or 0.0), item[0]))
        for rec_key, raw, data in candidates[:batch_size]:
            data["status"] = "ready"
            if ring.cas_record(rec_key, raw, encode_json_bytes(data)):
                promoted += 1
        if promoted > 0:
            self._emit_wakeup()
        return promoted

    async def expire_overdue(self, *, now: float | None = None) -> int:
        """Delete overdue unstarted tasks whose expires_at timestamp has passed."""
        current_time = now if now is not None else time.time()
        ring = self.ring
        expired = 0
        for rec_key, raw in ring.list_records("task:"):
            data = decode_json(raw)
            if not isinstance(data, dict):
                continue
            if data.get("status") not in {"ready", "scheduled"}:
                continue
            exp = data.get("expires_at")
            if exp is not None and float(exp) <= current_time and ring.cas_record(rec_key, raw, None):
                expired += 1
        return expired

    async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
        """List dead-letter entries stored in SHM up to limit."""
        entries: list[DeadLetterEntry] = []
        for _, raw in self.ring.list_records("dlq:"):
            if len(entries) >= limit:
                break
            data = decode_json(raw)
            if not isinstance(data, dict):
                continue
            env_dict = data.get("envelope")
            if not isinstance(env_dict, dict):
                continue
            entries.append(
                DeadLetterEntry(
                    dlq_id=str(data["dlq_id"]),
                    envelope=self._dict_to_envelope(env_dict),
                    error_type=str(data.get("error_type", "TaskExecutionError")),
                    error_message=str(data.get("error_message", "")),
                    failed_at=float(data.get("failed_at", 0.0)),
                )
            )
        return entries

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        """Replay a dead-letter entry by re-enqueuing into SHM with reset attempt count."""
        ring = self.ring
        dlq_key = f"dlq:{dlq_id}"
        raw = ring.get_record(dlq_key)
        if raw is None:
            return None
        if not ring.cas_record(dlq_key, raw, None):
            return None
        data = decode_json(raw)
        if not isinstance(data, dict) or not isinstance(data.get("envelope"), dict):
            return None
        env_dict = data["envelope"]
        raw_retry_policy = env_dict.get("retry_policy")
        replayed_env = TaskEnvelope(
            task_id=str(env_dict["task_id"]),
            task_name=str(env_dict["task_name"]),
            lane=self._dict_to_envelope(env_dict).lane,
            args=tuple(env_dict.get("args", ())),
            kwargs=dict(env_dict.get("kwargs", {})),
            attempt=1,
            max_retries=int(env_dict.get("max_retries", 3)),
            enqueued_at=time.time(),
            scheduled_at=None,
            idempotency_key=env_dict.get("idempotency_key"),
            traceparent=env_dict.get("traceparent"),
            receipt_handle=None,
            priority=int(env_dict.get("priority", 0)),
            queue=env_dict.get("queue"),
            expires_at=env_dict.get("expires_at"),
            metadata=dict(env_dict.get("metadata") or {}),
            retry_policy=msgspec.convert(raw_retry_policy, TaskRetryPolicy) if raw_retry_policy is not None else None,
        )
        payload = self._envelope_to_dict(replayed_env, status="ready", seq=time.time_ns())
        ring.put_record(f"task:{replayed_env.task_id}", encode_json_bytes(payload))
        self._emit_wakeup()
        return replayed_env

    async def acquire_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> CronLease | None:
        """Atomically acquire a cross-process lease if free, expired, or owned by caller."""
        ring = self.ring
        rec_key = f"lease:{lease_key}"
        for _ in range(4):
            now = time.time()
            raw = ring.get_record(rec_key)
            last_slot = slot
            if raw is not None:
                existing = decode_json(raw)
                if not isinstance(existing, dict):
                    return None
                if float(existing.get("expires_at", 0.0)) > now and existing.get("owner_id") != owner_id:
                    return None
                last_slot = slot or existing.get("last_slot")
            lease = CronLease(lease_key=lease_key, owner_id=owner_id, expires_at=now + ttl_seconds, last_slot=last_slot)
            if ring.cas_record(rec_key, raw, encode_json_bytes(lease)):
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
        """Atomically renew a held lease when owner_id matches the current holder."""

        def renew(data: Any) -> bool:
            if not isinstance(data, dict) or data.get("owner_id") != owner_id:
                return False
            data["expires_at"] = time.time() + ttl_seconds
            data["last_slot"] = slot or data.get("last_slot")
            return True

        record = cas_record_update(
            self.ring, f"lease:{lease_key}", decode=decode_json, encode=encode_json_bytes, mutate=renew
        )
        if record is None:
            return None
        return CronLease(
            lease_key=lease_key, owner_id=owner_id, expires_at=record["expires_at"], last_slot=record["last_slot"]
        )

    async def reserve_identity(self, key: str, owner_id: str, *, ttl_seconds: float | None = None) -> bool:
        """Atomically reserve an identity key in SHM across OS processes."""
        ring = self.ring
        rec_key = f"ident:{key}"
        for _ in range(4):
            now = time.time()
            raw = ring.get_record(rec_key)
            if raw is not None:
                existing = decode_json(raw)
                if not isinstance(existing, dict):
                    return False
                exp = existing.get("expires_at")
                if exp is None or float(exp) > now:
                    return existing.get("owner_id") == owner_id
            payload = {
                "owner_id": owner_id,
                "expires_at": (now + ttl_seconds) if ttl_seconds is not None else None,
            }
            if ring.cas_record(rec_key, raw, encode_json_bytes(payload)):
                return True
        return False

    async def release_identity(self, key: str, *, owner_id: str | None = None) -> bool:
        """Release a held identity reservation in SHM, optionally fenced by owner_id."""

        def owns_identity(raw: bytes) -> bool:
            data = decode_json(raw)
            return isinstance(data, dict) and data.get("owner_id") == owner_id

        return cas_delete_fenced_record(
            self.ring, f"ident:{key}", matches=owns_identity if owner_id is not None else None
        )

    async def has_identity(self, key: str) -> bool:
        """Return True if an active non-expired identity reservation exists in SHM."""
        raw = self.ring.get_record(f"ident:{key}")
        if raw is None:
            return False
        existing = decode_json(raw)
        if not isinstance(existing, dict):
            return False
        exp = existing.get("expires_at")
        return exp is None or float(exp) > time.time()

    async def reset_identity(self, key: str, *, expected_task_id: str | None = None) -> bool:
        """Release a held identity reservation and matching idempotency key in SHM."""
        released = await self.release_identity(key, owner_id=expected_task_id)
        expected = expected_task_id.encode() if expected_task_id is not None else None
        cleared = cas_delete_fenced_record(
            self.ring, f"idem:{key}", matches=None if expected is None else lambda raw: raw == expected
        )
        return released or cleared

    async def get_task(self, task_id: str) -> TaskRecord | None:
        """Retrieve a ``TaskRecord`` snapshot for ``task_id`` from active, result, or DLQ SHM records."""
        ring = self.ring
        raw = ring.get_record(f"task:{task_id}")
        if raw is not None:
            data = decode_json(raw)
            if isinstance(data, dict):
                return self._dict_to_record(data)
        res = self.get_result(task_id)
        if res is not None and res.status != "dead_letter":
            return TaskRecord(
                task_id=res.task_id,
                task_name="",
                status=res.status,
                completed_at=res.completed_at or None,
                result=res.result,
                error=res.error,
            )
        for _, dlq_raw in ring.list_records("dlq:"):
            dlq_data = decode_json(dlq_raw)
            if isinstance(dlq_data, dict) and isinstance(dlq_data.get("envelope"), dict):
                env_dict = dlq_data["envelope"]
                if str(env_dict.get("task_id")) == task_id:
                    return self._dlq_to_record(dlq_data)
        if res is not None:
            return TaskRecord(
                task_id=res.task_id,
                task_name="",
                status=res.status,
                completed_at=res.completed_at or None,
                result=res.result,
                error=res.error,
            )
        return None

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
        """List SHM task records matching optional filters with pagination and total count."""
        by_id: dict[str, TaskRecord] = {}
        ring = self.ring
        for _, raw in ring.list_records("res:"):
            data = decode_json(raw)
            if isinstance(data, dict) and "task_id" in data:
                tid = str(data["task_id"])
                by_id[tid] = TaskRecord(
                    task_id=tid,
                    task_name=str(data.get("task_name", "")),
                    status=str(data.get("status", "completed")),
                    completed_at=float(data.get("completed_at", 0.0)) or None,
                    result=data.get("result"),
                    error=data.get("error"),
                )
        for _, raw in ring.list_records("dlq:"):
            data = decode_json(raw)
            if isinstance(data, dict) and isinstance(data.get("envelope"), dict):
                rec = self._dlq_to_record(data)
                by_id[rec.task_id] = rec
        for _, raw in ring.list_records("task:"):
            data = decode_json(raw)
            if isinstance(data, dict) and "task_id" in data:
                rec = self._dict_to_record(data)
                by_id[rec.task_id] = rec

        matched: list[TaskRecord] = []
        for rec in by_id.values():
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
        matched.sort(key=lambda item: item.enqueued_at or item.completed_at or 0.0, reverse=True)
        total = len(matched)
        return matched[offset : offset + max(0, limit)], total

    async def get_statistics(self, queue: str | None = None) -> dict[str, int]:
        """Return per-status, DLQ, and total counts stored in SHM."""
        records, total = await self.list_tasks(queue=queue, limit=100_000, offset=0)
        counts: dict[str, int] = {}
        for rec in records:
            counts[rec.status] = counts.get(rec.status, 0) + 1
        dlq_count = sum(
            1 for entry in await self.list_dlq(limit=100_000) if queue is None or entry.envelope.queue == queue
        )
        counts["dlq"] = dlq_count
        counts["total"] = total
        return counts

    async def cancel_task(self, task_id: str, include_running: bool = False) -> bool:
        """Cancel a ready, scheduled, or optionally in-flight SHM task."""
        ring = self.ring
        rec_key = f"task:{task_id}"
        raw = ring.get_record(rec_key)
        if raw is None:
            return False
        data = decode_json(raw)
        if not isinstance(data, dict):
            return False
        status_val = data.get("status")
        if status_val == "in_flight":
            if not include_running or not ring.cas_record(rec_key, raw, None):
                return False
        elif status_val in {"ready", "scheduled"}:
            if not ring.cas_record(rec_key, raw, None):
                return False
        else:
            return False
        self.store_result(
            TaskResultRecord(
                task_id=task_id,
                status="cancelled",
                error="Cancelled",
                completed_at=time.time(),
            )
        )
        return True

    async def cancel_claimed(self, envelope: TaskEnvelope, *, error: str | None = None) -> bool:
        """Cancel an in-flight SHM task fenced on its receipt handle via CAS."""
        if not envelope.receipt_handle:
            return False
        ring = self.ring
        rec_key = f"task:{envelope.task_id}"
        raw = ring.get_record(rec_key)
        if raw is None:
            return False
        data = decode_json(raw)
        if (
            not isinstance(data, dict)
            or data.get("status") != "in_flight"
            or data.get("receipt_handle") != envelope.receipt_handle
        ):
            return False
        if not ring.cas_record(rec_key, raw, None):
            return False
        self.store_result(
            TaskResultRecord(
                task_id=envelope.task_id,
                status="cancelled",
                error=error or "Cancelled",
                completed_at=time.time(),
            )
        )
        return True

    async def retry_task(self, task_id: str) -> TaskEnvelope | None:
        """Replay a dead-lettered SHM task matching ``task_id`` or ``dlq_id``."""
        direct = await self.replay_dlq(task_id)
        if direct is not None:
            return direct
        for entry in await self.list_dlq(limit=10_000):
            if entry.envelope.task_id == task_id:
                return await self.replay_dlq(entry.dlq_id)
        return None

    async def purge_terminal(
        self,
        older_than_seconds: float | None = None,
        limit: int | None = None,
    ) -> int:
        """Purge terminal result and DLQ records from SHM while preserving forever identities."""
        ring = self.ring
        now = time.time()
        cutoff = (now - older_than_seconds) if older_than_seconds is not None else (now + 1.0)
        purged = 0
        for rec_key, raw in ring.list_records("res:"):
            if limit is not None and purged >= limit:
                break
            data = decode_json(raw)
            if not isinstance(data, dict):
                continue
            status_val = str(data.get("status", ""))
            completed_at = float(data.get("completed_at") or 0.0)
            if status_val in TERMINAL_STATUSES and completed_at <= cutoff and ring.cas_record(rec_key, raw, None):
                purged += 1
        for rec_key, raw in ring.list_records("dlq:"):
            if limit is not None and purged >= limit:
                break
            data = decode_json(raw)
            if not isinstance(data, dict):
                continue
            failed_at = float(data.get("failed_at") or 0.0)
            if failed_at <= cutoff and ring.cas_record(rec_key, raw, None):
                purged += 1
        return purged

    def store_result(self, record: TaskResultRecord) -> None:
        """Store a task execution result synchronously in SHM."""
        payload = {
            "task_id": record.task_id,
            "status": record.status,
            "result": record.result,
            "error": record.error,
            "completed_at": record.completed_at,
        }
        self.ring.put_record(f"res:{record.task_id}", encode_json_bytes(payload))

    async def astore_result(self, record: TaskResultRecord) -> None:
        """Store a task execution result asynchronously in SHM."""
        self.store_result(record)

    def get_result(self, task_id: str) -> TaskResultRecord | None:
        """Retrieve a task execution result synchronously from SHM."""
        raw = self.ring.get_record(f"res:{task_id}")
        if raw is None:
            return None
        data = decode_json(raw)
        if not isinstance(data, dict):
            return None
        return TaskResultRecord(
            task_id=str(data["task_id"]),
            status=str(data["status"]),
            result=data.get("result"),
            error=data.get("error"),
            completed_at=float(data.get("completed_at", 0.0)),
        )

    async def aget_result(self, task_id: str) -> TaskResultRecord | None:
        """Retrieve a task execution result asynchronously from SHM."""
        return self.get_result(task_id)

    def unlink(self) -> None:
        """Unlink the underlying named POSIX SHM segment."""
        SharedQueue.unlink(self._ring_name)

    async def on_drain(self) -> None:
        """Wake blocked SHM dequeue waiters when a worker enters lame-duck shutdown."""
        if self._ring is not None:
            self._ring.wake(True)

    async def close(self) -> None:
        """Close the local SharedQueue mapping without unlinking the shared segment."""
        if self._ring is not None:
            self._ring.close()
            self._ring = None

    def _emit_wakeup(self) -> None:
        emit_ring_wakeup(self.ring)

    def _drain_wakeups(self) -> None:
        drain_ring_wakeups(self.ring)

    @staticmethod
    def _resolve_ring_name(config: QueueConfig | QueueBackendSettings, ring_name: str | None) -> str:
        if ring_name:
            return ring_name
        if isinstance(config, QueueBackendSettings):
            if config.dsn:
                parsed = urllib.parse.urlparse(config.dsn)
                segment = f"{parsed.netloc}{parsed.path}".strip("/").replace("/", "-")
                if segment:
                    return segment
            return "vertebra-framework-queue"
        parsed = urllib.parse.urlparse(config.backend_url)
        if parsed.scheme.lower() == "shm":
            segment = f"{parsed.netloc}{parsed.path}".strip("/").replace("/", "-")
            if segment:
                return segment
        return config.stream_prefix or "vertebra-framework-queue"

    @classmethod
    def _resolve_ring_settings(
        cls,
        config: QueueConfig | QueueBackendSettings,
        *,
        capacity: int | None,
        slot_bytes: int | None,
        spill_dir: str | None,
    ) -> tuple[int, int, str | None]:
        url = config.dsn if isinstance(config, QueueBackendSettings) else config.backend_url
        query_capacity, query_slot_bytes, query_spill_dir = cls._parse_shm_query_params(url)

        settings_capacity = config.capacity if isinstance(config, QueueBackendSettings) else None
        settings_slot_bytes = config.slot_bytes if isinstance(config, QueueBackendSettings) else None
        settings_spill_dir = config.spill_dir if isinstance(config, QueueBackendSettings) else None

        resolved_capacity = (
            capacity
            if capacity is not None
            else (
                settings_capacity
                if settings_capacity is not None
                else (query_capacity if query_capacity is not None else _SHM_DEFAULT_CAPACITY)
            )
        )
        resolved_slot_bytes = (
            slot_bytes
            if slot_bytes is not None
            else (
                settings_slot_bytes
                if settings_slot_bytes is not None
                else (query_slot_bytes if query_slot_bytes is not None else _SHM_DEFAULT_SLOT_BYTES)
            )
        )
        resolved_spill_dir = (
            spill_dir
            if spill_dir is not None
            else (settings_spill_dir if settings_spill_dir is not None else query_spill_dir)
        )

        cls._validate_positive_int(resolved_capacity, "capacity")
        cls._validate_positive_int(resolved_slot_bytes, "slot_bytes")
        if resolved_spill_dir is not None and (not resolved_spill_dir or "\x00" in resolved_spill_dir):
            msg = "spill_dir must be non-empty and contain no NUL bytes"
            raise ValueError(msg)
        return resolved_capacity, resolved_slot_bytes, resolved_spill_dir

    @classmethod
    def _parse_shm_query_params(cls, url: str | None) -> tuple[int | None, int | None, str | None]:
        if not url:
            return None, None, None
        parsed = urllib.parse.urlsplit(url)
        if parsed.scheme.lower() not in ("", "shm"):
            return None, None, None
        if parsed.fragment:
            msg = f"shm:// URLs do not accept a fragment: {url!r}"
            raise ValueError(msg)
        if not parsed.query:
            return None, None, None

        raw_params = urllib.parse.parse_qs(parsed.query, keep_blank_values=True, strict_parsing=True)
        query_capacity: int | None = None
        query_slot_bytes: int | None = None
        query_spill_dir: str | None = None

        for key, values in raw_params.items():
            if key not in _SHM_ALLOWED_QUERY_PARAMS:
                msg = f"Unsupported shm:// query parameter: {key!r}"
                raise ValueError(msg)
            if len(values) != 1:
                msg = f"Duplicate shm:// query parameter: {key!r}"
                raise ValueError(msg)
            raw_val = values[0]
            if key == "spill_dir":
                if not raw_val or "\x00" in raw_val:
                    msg = f"Invalid spill_dir value in shm:// query parameter: {raw_val!r}"
                    raise ValueError(msg)
                query_spill_dir = raw_val
            else:
                parsed_int = cls._parse_positive_int_query(key, raw_val)
                if key == "capacity":
                    query_capacity = parsed_int
                else:
                    query_slot_bytes = parsed_int

        return query_capacity, query_slot_bytes, query_spill_dir

    @staticmethod
    def _parse_positive_int_query(name: str, raw_value: str) -> int:
        stripped = raw_value.strip()
        if not stripped or "_" in stripped or not stripped.isascii():
            msg = f"Invalid integer value for shm:// query parameter {name!r}: {raw_value!r}"
            raise ValueError(msg)
        try:
            value = int(stripped, 10)
        except ValueError as exc:
            msg = f"Invalid integer value for shm:// query parameter {name!r}: {raw_value!r}"
            raise ValueError(msg) from exc
        if value <= 0:
            msg = f"shm:// query parameter {name!r} must be a positive integer, got {value}"
            raise ValueError(msg)
        return value

    @staticmethod
    def _validate_positive_int(value: int, name: str) -> None:
        if isinstance(value, bool) or value <= 0:
            msg = f"{name} must be a positive integer, got {value!r}"
            raise ValueError(msg)

    @staticmethod
    def _envelope_to_dict(
        envelope: TaskEnvelope,
        *,
        status: str,
        seq: int,
        locked_until: float | None = None,
        expires_at: float | None = None,
        cancel_requested: bool = False,
    ) -> dict[str, Any]:
        return {
            "task_id": envelope.task_id,
            "task_name": envelope.task_name,
            "lane": envelope.lane,
            "args": list(envelope.args),
            "kwargs": dict(envelope.kwargs),
            "attempt": envelope.attempt,
            "max_retries": envelope.max_retries,
            "enqueued_at": envelope.enqueued_at,
            "scheduled_at": envelope.scheduled_at,
            "idempotency_key": envelope.idempotency_key,
            "traceparent": envelope.traceparent,
            "receipt_handle": envelope.receipt_handle,
            "priority": envelope.priority,
            "queue": envelope.queue,
            "status": status,
            "seq": seq,
            "locked_until": locked_until,
            "expires_at": expires_at if expires_at is not None else envelope.expires_at,
            "metadata": dict(envelope.metadata),
            "retry_policy": msgspec.structs.asdict(envelope.retry_policy)
            if envelope.retry_policy is not None
            else None,
            "cancel_requested": cancel_requested,
        }

    @staticmethod
    def _dict_to_envelope(
        data: dict[str, Any], *, receipt_handle: str | None = None, attempt: int | None = None
    ) -> TaskEnvelope:
        lane_raw = str(data.get("lane", "io"))
        lane: TaskLane = cast("TaskLane", lane_raw if lane_raw in _VALID_LANES else "io")
        raw_retry_policy = data.get("retry_policy")
        return TaskEnvelope(
            task_id=str(data["task_id"]),
            task_name=str(data["task_name"]),
            lane=lane,
            args=tuple(data.get("args", ())),
            kwargs=dict(data.get("kwargs", {})),
            attempt=int(data.get("attempt", 1) if attempt is None else attempt),
            max_retries=int(data.get("max_retries", 3)),
            enqueued_at=float(data.get("enqueued_at", 0.0)),
            scheduled_at=data.get("scheduled_at"),
            idempotency_key=data.get("idempotency_key"),
            traceparent=data.get("traceparent"),
            receipt_handle=data.get("receipt_handle") if receipt_handle is None else receipt_handle,
            priority=int(data.get("priority", 0)),
            queue=data.get("queue"),
            expires_at=data.get("expires_at"),
            metadata=dict(data.get("metadata") or {}),
            retry_policy=msgspec.convert(raw_retry_policy, TaskRetryPolicy) if raw_retry_policy is not None else None,
        )

    @classmethod
    def _dict_to_record(cls, data: dict[str, Any]) -> TaskRecord:
        env = cls._dict_to_envelope(data)
        raw_status = str(data.get("status", "ready"))
        status_norm = "running" if raw_status == "in_flight" else raw_status
        return TaskRecord(
            task_id=env.task_id,
            task_name=env.task_name,
            status=status_norm,
            lane=env.lane,
            queue=env.queue,
            priority=env.priority,
            attempt=env.attempt,
            max_retries=env.max_retries,
            enqueued_at=env.enqueued_at,
            scheduled_at=env.scheduled_at,
            expires_at=env.expires_at,
            idempotency_key=env.idempotency_key,
            envelope=env,
            metadata=dict(data.get("metadata") or {}),
        )

    @classmethod
    def _dlq_to_record(cls, data: dict[str, Any]) -> TaskRecord:
        env = cls._dict_to_envelope(data["envelope"])
        err_type = str(data.get("error_type", "TaskExecutionError"))
        err_msg = str(data.get("error_message", ""))
        return TaskRecord(
            task_id=env.task_id,
            task_name=env.task_name,
            status="dead_letter",
            lane=env.lane,
            queue=env.queue,
            priority=env.priority,
            attempt=env.attempt,
            max_retries=env.max_retries,
            enqueued_at=env.enqueued_at,
            scheduled_at=env.scheduled_at,
            expires_at=env.expires_at,
            completed_at=float(data.get("failed_at", 0.0)) or None,
            idempotency_key=env.idempotency_key,
            error=f"{err_type}: {err_msg}" if err_msg else err_type,
            envelope=env,
            metadata=dict(env.metadata),
        )


_VALID_LANES: frozenset[str] = frozenset({"cpu", "io", "agent"})
_SHM_DEFAULT_CAPACITY: int = 4096
_SHM_DEFAULT_SLOT_BYTES: int = 8192
_SHM_ALLOWED_QUERY_PARAMS: frozenset[str] = frozenset({"capacity", "slot_bytes", "spill_dir"})
