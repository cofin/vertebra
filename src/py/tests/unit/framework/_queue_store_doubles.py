"""In-memory SQL queue store double and URL backend factory for queue unit suites."""

import time
import uuid
from collections.abc import Sequence
from typing import Any, cast

import msgspec

from tests.unit.framework._queue_resp_doubles import FakeRedisStreamClient
from vertebra.db.driver import AsyncQueueStore, QueueEntry, QueueReservation
from vertebra.framework.queues import (
    MemoryQueueBackend,
    OracleQueueBackend,
    PostgreSQLQueueBackend,
    QueueConfig,
    RedisQueueBackend,
    ValkeyQueueBackend,
)

__all__ = (
    "StatefulAsyncQueueStore",
    "create_backend_by_url",
)


def create_backend_by_url(url: str, config: QueueConfig) -> Any:
    """Instantiate queue backends, injecting the Redis client and SQL store test doubles."""
    cfg = QueueConfig(
        backend_url=url,
        visibility_timeout_seconds=config.visibility_timeout_seconds,
        poll_interval_seconds=config.poll_interval_seconds,
        stream_prefix=config.stream_prefix,
        consumer_group=config.consumer_group,
        consumer_name=config.consumer_name,
    )
    if url.startswith("memory"):
        return MemoryQueueBackend(cfg)
    if url.startswith("redis"):
        return RedisQueueBackend(cfg, client=FakeRedisStreamClient())
    if url.startswith("valkey"):
        return ValkeyQueueBackend(cfg, client=FakeRedisStreamClient())
    if url.startswith("postgres"):
        return PostgreSQLQueueBackend(cfg, store=cast("Any", StatefulAsyncQueueStore()))
    if url.startswith("oracle"):
        return OracleQueueBackend(cfg, store=cast("Any", StatefulAsyncQueueStore()))
    msg = f"Unknown backend url: {url}"
    raise ValueError(msg)


class StatefulAsyncQueueStore(AsyncQueueStore):
    """In-memory AsyncQueueStore implementing fenced attempts, reap_stale, claim_job, and pop_dead_letter."""

    def __init__(self) -> None:
        self._rows: dict[str, tuple[QueueEntry, str, str | None]] = {}
        self._unique_keys: set[str] = set()
        self._reservations: dict[str, tuple[QueueReservation, float | None]] = {}
        self._leases: dict[str, tuple[str, float]] = {}
        self.reap_calls = 0

    @staticmethod
    def _now_ms() -> int:
        return int(time.time() * 1000)

    async def ensure_schema(self) -> None:
        return None

    async def enqueue(self, entry: QueueEntry) -> str:
        jid = entry.job_id or uuid.uuid4().hex
        if jid in self._rows:
            msg = f"Duplicate job_id {jid!r}"
            raise ValueError(msg)
        ikey = entry.headers.get("idempotency_key")
        if ikey:
            if ikey in self._unique_keys:
                return jid
            self._unique_keys.add(ikey)
        self._rows[jid] = (msgspec.structs.replace(entry, job_id=jid), "ready", None)
        return jid

    async def enqueue_many(self, entries: Sequence[QueueEntry]) -> list[str]:
        return [await self.enqueue(e) for e in entries]

    def _try_claim_entry(
        self,
        jid: str,
        entry: QueueEntry,
        status: str,
        *,
        now_ms: int,
        worker_id: str,
        lease_seconds: float,
        expected_attempt: int | None = None,
    ) -> QueueEntry | None:
        due = status == "ready" and (entry.scheduled_at_ms is None or entry.scheduled_at_ms <= now_ms)
        exp = status == "claimed" and entry.lease_until_ms <= now_ms and entry.attempt < entry.max_attempts
        if not (due or exp):
            return None
        next_attempt = entry.attempt + 1 if status == "claimed" else entry.attempt
        if expected_attempt is not None and next_attempt != expected_attempt:
            return None
        updated = msgspec.structs.replace(
            entry, attempt=next_attempt, lease_until_ms=now_ms + int(lease_seconds * 1000), worker_id=worker_id
        )
        self._rows[jid] = (updated, "claimed", worker_id)
        return updated

    async def claim(
        self, queues: Sequence[str], *, limit: int = 1, worker_id: str, lease_seconds: float = 30.0
    ) -> list[QueueEntry]:
        now_ms = self._now_ms()
        claimed: list[QueueEntry] = []
        for jid, (entry, status, _) in list(self._rows.items()):
            if len(claimed) >= limit:
                break
            if entry.queue in queues:
                updated = self._try_claim_entry(
                    jid, entry, status, now_ms=now_ms, worker_id=worker_id, lease_seconds=lease_seconds
                )
                if updated is not None:
                    claimed.append(updated)
        return claimed

    async def claim_job(
        self, job_id: str, *, worker_id: str, lease_seconds: float = 30.0, expected_attempt: int | None = None
    ) -> QueueEntry | None:
        item = self._rows.get(job_id)
        return (
            self._try_claim_entry(
                job_id,
                item[0],
                item[1],
                now_ms=self._now_ms(),
                worker_id=worker_id,
                lease_seconds=lease_seconds,
                expected_attempt=expected_attempt,
            )
            if item
            else None
        )

    async def ack(self, job_id: str, *, attempt: int, worker_id: str | None = None) -> bool:
        item = self._rows.get(job_id)
        if item is None or item[1] != "claimed" or item[0].attempt != attempt:
            return False
        if worker_id is not None and item[2] != worker_id:
            return False
        comp_ms = item[0].completed_at_ms if item[0].completed_at_ms is not None else self._now_ms()
        self._rows[job_id] = (
            msgspec.structs.replace(item[0], lease_until_ms=0, completed_at_ms=comp_ms),
            "completed",
            None,
        )
        return True

    async def release(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        delay_seconds: float | None = None,
    ) -> bool:
        item = self._rows.get(job_id)
        if item is None or item[1] != "claimed" or item[0].attempt != attempt:
            return False
        if worker_id is not None and item[2] != worker_id:
            return False
        now_ms = self._now_ms()
        sched_ms = now_ms + int(delay_seconds * 1000) if delay_seconds is not None and delay_seconds > 0 else None
        self._rows[job_id] = (
            msgspec.structs.replace(
                item[0],
                lease_until_ms=0,
                scheduled_at_ms=sched_ms,
                worker_id=None,
            ),
            "ready",
            None,
        )
        return True

    async def nack(
        self,
        job_id: str,
        *,
        attempt: int,
        error: str,
        retry_delay_s: float | None = None,
        worker_id: str | None = None,
    ) -> bool:
        item = self._rows.get(job_id)
        if item is None or item[1] != "claimed" or item[0].attempt != attempt:
            return False
        if worker_id is not None and item[2] != worker_id:
            return False
        entry, now_ms = item[0], self._now_ms()
        if retry_delay_s is None or entry.attempt >= entry.max_attempts:
            comp_ms = entry.completed_at_ms if entry.completed_at_ms is not None else now_ms
            self._rows[job_id] = (
                msgspec.structs.replace(entry, lease_until_ms=0, completed_at_ms=comp_ms, error=error),
                "dead_letter",
                None,
            )
            return True
        sched_ms = now_ms + int(retry_delay_s * 1000) if retry_delay_s > 0 else None
        self._rows[job_id] = (
            msgspec.structs.replace(
                entry,
                attempt=entry.attempt + 1,
                lease_until_ms=0,
                scheduled_at_ms=sched_ms,
                worker_id=None,
                error=error,
            ),
            "ready",
            None,
        )
        return True

    async def heartbeat(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> int:
        new_lease, touched = self._now_ms() + int(lease_seconds * 1000), 0
        for jid in job_ids:
            item = self._rows.get(jid)
            if item is not None and item[1] == "claimed" and item[2] == worker_id:
                self._rows[jid] = (msgspec.structs.replace(item[0], lease_until_ms=new_lease), "claimed", worker_id)
                touched += 1
        return touched

    async def reap_stale(self, *, lease_seconds: float = 300.0) -> int:
        _ = lease_seconds
        self.reap_calls += 1
        now_ms, reaped = self._now_ms(), 0
        for jid, (entry, status, _) in list(self._rows.items()):
            if status == "claimed" and entry.lease_until_ms <= now_ms:
                if entry.attempt >= entry.max_attempts:
                    self._rows[jid] = (msgspec.structs.replace(entry, lease_until_ms=0), "dead_letter", None)
                else:
                    self._rows[jid] = (
                        msgspec.structs.replace(entry, attempt=entry.attempt + 1, lease_until_ms=0),
                        "ready",
                        None,
                    )
                reaped += 1
        return reaped

    async def promote_scheduled(self, *, limit: int = 100) -> int:
        now_ms, promoted = self._now_ms(), 0
        for jid, (entry, status, owner) in list(self._rows.items()):
            if promoted >= limit:
                break
            if status == "ready" and entry.scheduled_at_ms is not None and entry.scheduled_at_ms <= now_ms:
                self._rows[jid] = (msgspec.structs.replace(entry, scheduled_at_ms=None), status, owner)
                promoted += 1
        return promoted

    async def cancel(self, job_id: str) -> bool:
        item = self._rows.get(job_id)
        if item is None or item[1] not in ("ready", "claimed"):
            return False
        comp_ms = item[0].completed_at_ms if item[0].completed_at_ms is not None else self._now_ms()
        self._rows[job_id] = (
            msgspec.structs.replace(item[0], lease_until_ms=0, completed_at_ms=comp_ms),
            "cancelled",
            None,
        )
        return True

    async def get_entry(self, job_id: str) -> QueueEntry | None:
        item = self._rows.get(job_id)
        return item[0] if item else None

    async def get_entry_status(self, job_id: str) -> str | None:
        item = self._rows.get(job_id)
        return item[1] if item else None

    async def pop_dead_letter(self, job_id: str) -> QueueEntry | None:
        item = self._rows.get(job_id)
        if item is None or item[1] != "dead_letter":
            return None
        del self._rows[job_id]
        return item[0]

    async def list_entries(
        self, queue: str | None = None, *, status: str | None = None, limit: int = 100
    ) -> list[QueueEntry]:
        return [
            e
            for e, st, _ in self._rows.values()
            if (queue is None or e.queue == queue) and (status is None or st == status)
        ][:limit]

    async def cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        terminal, deleted = {"completed", "dead_letter", "cancelled", "expired", "interrupted"}, 0
        for jid, (entry, st, _) in list(self._rows.items()):
            if limit is not None and deleted >= limit:
                break
            if st in terminal and entry.completed_at_ms is not None and entry.completed_at_ms < before_ms:
                del self._rows[jid]
                deleted += 1
        return deleted

    async def get_entry_by_key(self, key: str, *, queue: str | None = None) -> QueueEntry | None:
        for entry, _, _ in self._rows.values():
            if (queue is None or entry.queue == queue) and (
                entry.headers.get("key") == key or entry.headers.get("idempotency_key") == key
            ):
                return entry
        return None

    def _prune_expired_reservation(self, key: str, now_s: float) -> QueueReservation | None:
        existing = self._reservations.get(key)
        if existing is None:
            return None
        if existing[1] is not None and existing[1] <= now_s:
            del self._reservations[key]
            return None
        return existing[0]

    async def reserve_identity(
        self, key: str, *, job_id: str, task_name: str, ttl_seconds: float | None = None
    ) -> QueueReservation | None:
        now_s = time.time()
        existing = self._prune_expired_reservation(key, now_s)
        if existing is not None:
            return existing
        res = QueueReservation(key=key, job_id=job_id, task_name=task_name, created_at_ms=int(now_s * 1000))
        self._reservations[key] = (res, now_s + ttl_seconds if ttl_seconds is not None else None)
        return None

    async def get_reservation(self, key: str) -> QueueReservation | None:
        return self._prune_expired_reservation(key, time.time())

    async def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        existing = self._prune_expired_reservation(key, time.time())
        if existing is None or (expected_job_id is not None and existing.job_id != expected_job_id):
            return False
        del self._reservations[key]
        return True

    async def assign_worker(self, job_id: str, *, worker_id: str, attempt: int) -> bool:
        item = self._rows.get(job_id)
        if item is None or item[1] != "claimed" or item[0].attempt != attempt:
            return False
        self._rows[job_id] = (msgspec.structs.replace(item[0], worker_id=worker_id), item[1], worker_id)
        return True

    async def touch_heartbeats(self, job_ids: Sequence[str], *, heartbeat_at_ms: int) -> int:
        touched = 0
        for jid in job_ids:
            item = self._rows.get(jid)
            if item is not None and item[1] == "claimed":
                self._rows[jid] = (msgspec.structs.replace(item[0], heartbeat_at_ms=heartbeat_at_ms), item[1], item[2])
                touched += 1
        return touched

    async def null_heartbeats(self, job_ids: Sequence[str]) -> int:
        cleared = 0
        for jid in job_ids:
            item = self._rows.get(jid)
            if item is not None and item[0].heartbeat_at_ms is not None:
                self._rows[jid] = (msgspec.structs.replace(item[0], heartbeat_at_ms=None), item[1], item[2])
                cleared += 1
        return cleared

    async def interrupt_task(self, job_id: str, *, error: str | None = None) -> bool:
        item = self._rows.get(job_id)
        if item is None or item[1] not in ("ready", "claimed"):
            return False
        self._rows[job_id] = (
            msgspec.structs.replace(item[0], lease_until_ms=0, completed_at_ms=self._now_ms(), error=error),
            "interrupted",
            None,
        )
        return True

    async def expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int:
        expired = 0
        for jid, (entry, st, _) in list(self._rows.items()):
            if limit is not None and expired >= limit:
                break
            if st == "ready" and entry.expires_at_ms is not None and entry.expires_at_ms <= now_ms:
                self._rows[jid] = (
                    msgspec.structs.replace(entry, lease_until_ms=0, completed_at_ms=now_ms),
                    "expired",
                    None,
                )
                expired += 1
        return expired

    async def next_due_delay(self, queues: Sequence[str]) -> float | None:
        now_ms = self._now_ms()
        scheds = [
            e.scheduled_at_ms
            for e, st, _ in self._rows.values()
            if st == "ready" and e.queue in queues and e.scheduled_at_ms is not None and e.scheduled_at_ms > now_ms
        ]
        return max(0.0, (min(scheds) - now_ms) / 1000.0) if scheds else None

    async def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        _ = ttl_seconds
        if key in self._unique_keys:
            return False
        self._unique_keys.add(key)
        return True

    async def release_unique_key(self, key: str) -> bool:
        if key in self._unique_keys:
            self._unique_keys.remove(key)
            return True
        return False

    async def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        now, existing = time.time(), self._leases.get(lease_key)
        if existing is None or existing[1] <= now or existing[0] == owner_id:
            self._leases[lease_key] = (owner_id, now + ttl_seconds)
            return True
        return False

    async def release_lease(self, lease_key: str, *, owner_id: str) -> bool:
        existing = self._leases.get(lease_key)
        if existing is not None and existing[0] == owner_id:
            del self._leases[lease_key]
            return True
        return False

    async def aclose(self) -> None:
        return None
