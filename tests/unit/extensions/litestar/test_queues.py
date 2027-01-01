"""Unit tests for Vertebra litestar-queues integration."""

import asyncio
import logging
import multiprocessing
import time
from collections.abc import AsyncGenerator, Callable, Generator, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, ClassVar, Literal, cast
from uuid import UUID, uuid4

import msgspec
import pytest
from litestar_queues import QueueConfig, QueueService, TaskListPage, Worker, WorkerConfig, task
from litestar_queues.backends.sqlspec import SQLSpecBackendConfig
from litestar_queues.events import EventHistoryExtraColumn
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import HeartbeatTouch, QueuedTaskRecord, TaskRequest, TaskReservation
from sqlspec import SQLSpec

from tests._support.broker import StatefulAsyncQueueStore
from vertebra._vertebra import SharedQueue
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig
from vertebra.db.adapters.sqlite.queue import AsyncSQLiteQueueStore
from vertebra.db.driver.capabilities import (
    AsyncQueuePayloadCapable,
    AsyncQueueStore,
    QueueEntry,
    QueueHeartbeatResult,
    QueueReservation,
)
from vertebra.di import (
    DIContext,
    DIRegistrationError,
    DIRegistry,
    MissingProviderError,
    NamedDependency,
    Provider,
    TypeDependency,
)
from vertebra.extensions.litestar.queues import (
    DITaskDependencyProvider,
    SharedExecutionBackend,
    SharedQueueBackend,
    SharedQueueBackendConfig,
    StoreQueueBackend,
    StoreQueueBackendConfig,
    create_shm_queue_config,
    create_sqlspec_queue_config,
    create_store_queue_config,
)
from vertebra.extensions.litestar.queues import _di as queues_di_mod
from vertebra.framework.queues.backends.core import SharedQueueBackend as FrameworkSharedQueueBackend
from vertebra.framework.queues.base import QueueConfig as FrameworkQueueConfig
from vertebra.framework.queues.base import TaskEnvelope
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_bytes


@task("vertebra_test_cross_process_sum")
def _cross_process_sum(a: int, b: int) -> int:
    return a + b


def _spawn_producer_enqueue(ring_name: str, result_queue: Any) -> None:
    async def _run() -> str:
        backend = SharedQueueBackend(ring_name=ring_name)
        record = await backend.enqueue("vertebra_test_cross_process_sum", args=(19, 23))
        await backend.close()
        return str(record.id)

    task_id = asyncio.run(_run())
    result_queue.put(task_id)


def _spawn_consumer_worker(ring_name: str, task_id_str: str, result_queue: Any) -> None:
    async def _run() -> tuple[int, str, Any]:
        backend = SharedQueueBackend(ring_name=ring_name)
        service = QueueService(QueueConfig(), queue_backend=backend)
        worker = Worker(service)
        processed = await worker.run_once()
        await worker.stop()
        record = await backend.get_task(UUID(task_id_str))
        await backend.close()
        assert record is not None
        return processed, record.status, record.result

    result_queue.put(asyncio.run(_run()))


def _spawn_concurrent_claimer(ring_name: str, worker_tag: str, result_queue: Any) -> None:
    async def _run() -> list[str]:
        backend = SharedQueueBackend(ring_name=ring_name)
        claimed_ids: list[str] = []
        while True:
            batch = await backend.claim_many(limit=2)
            if not batch:
                break
            for rec in batch:
                assigned = await backend.assign_worker(
                    rec.id,
                    worker_id=worker_tag,
                    expected_retry_count=rec.retry_count,
                )
                if assigned is not None:
                    claimed_ids.append(str(assigned.id))
        await backend.close()
        return claimed_ids

    result_queue.put(asyncio.run(_run()))


class InMemoryAsyncQueueStore(AsyncQueueStore, AsyncQueuePayloadCapable):
    """In-memory AsyncQueueStore implementation for testing StoreQueueBackend."""

    def __init__(self) -> None:
        self.entries: dict[str, QueueEntry] = {}
        self.statuses: dict[str, str] = {}
        self.claimed: dict[str, str] = {}
        self.completed: set[str] = set()
        self.reservations: dict[str, QueueReservation] = {}
        self.unique_keys: set[str] = set()
        self.leases: dict[str, tuple[str, float]] = {}
        self.enqueue_many_calls: int = 0
        self.get_entry_calls: int = 0
        self.get_entry_status_calls: int = 0
        self.closed: bool = False

    async def enqueue(self, entry: QueueEntry) -> str:
        self.entries[entry.job_id] = entry
        self.statuses[entry.job_id] = "ready"
        return entry.job_id

    async def enqueue_many(self, entries: Sequence[QueueEntry]) -> list[str]:
        self.enqueue_many_calls += 1
        for entry in entries:
            self.entries[entry.job_id] = entry
            self.statuses[entry.job_id] = "ready"
        return [entry.job_id for entry in entries]

    async def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        now_ms = int(time.time() * 1000)
        lease_ms = now_ms + int(lease_seconds * 1000)
        claimed_entries: list[QueueEntry] = []
        for jid, entry in list(self.entries.items()):
            if entry.queue not in queues:
                continue
            status = self.statuses.get(jid, "ready")
            if status != "ready":
                continue
            if entry.scheduled_at_ms is not None and entry.scheduled_at_ms > now_ms:
                continue
            if entry.expires_at_ms is not None and entry.expires_at_ms <= now_ms:
                continue
            updated = msgspec.structs.replace(entry, lease_until_ms=lease_ms, worker_id=worker_id)
            self.entries[jid] = updated
            self.statuses[jid] = "claimed"
            self.claimed[jid] = worker_id
            claimed_entries.append(updated)
            if len(claimed_entries) >= limit:
                break
        return claimed_entries

    async def claim_job(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_seconds: float = 30.0,
        expected_attempt: int | None = None,
    ) -> QueueEntry | None:
        entry = self.entries.get(job_id)
        if entry is None or self.statuses.get(job_id) != "ready":
            return None
        if expected_attempt is not None and entry.attempt != expected_attempt:
            return None
        now_ms = int(time.time() * 1000)
        if entry.scheduled_at_ms is not None and entry.scheduled_at_ms > now_ms:
            return None
        updated = msgspec.structs.replace(
            entry,
            lease_until_ms=now_ms + int(lease_seconds * 1000),
            worker_id=worker_id,
        )
        self.entries[job_id] = updated
        self.statuses[job_id] = "claimed"
        self.claimed[job_id] = worker_id
        return updated

    async def ack(self, job_id: str, *, attempt: int, worker_id: str | None = None) -> bool:
        entry = self.entries.get(job_id)
        if entry is None or self.statuses.get(job_id) != "claimed" or entry.attempt != attempt:
            return False
        if worker_id is not None and self.claimed.get(job_id) != worker_id:
            return False
        now_ms = int(time.time() * 1000)
        completed_ms = entry.completed_at_ms if entry.completed_at_ms is not None else now_ms
        self.entries[job_id] = msgspec.structs.replace(entry, lease_until_ms=0, completed_at_ms=completed_ms)
        self.statuses[job_id] = "completed"
        self.claimed.pop(job_id, None)
        self.completed.add(job_id)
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
        entry = self.entries.get(job_id)
        if entry is None or self.statuses.get(job_id) != "claimed" or entry.attempt != attempt:
            return False
        if worker_id is not None and self.claimed.get(job_id) != worker_id:
            return False
        self.claimed.pop(job_id, None)
        now_ms = int(time.time() * 1000)
        if retry_delay_s is None or entry.attempt >= entry.max_attempts:
            self.entries[job_id] = msgspec.structs.replace(
                entry,
                lease_until_ms=0,
                completed_at_ms=entry.completed_at_ms if entry.completed_at_ms is not None else now_ms,
                error=error,
            )
            self.statuses[job_id] = "dead_letter"
            return True
        sched_ms = now_ms + int(retry_delay_s * 1000) if retry_delay_s > 0 else None
        self.entries[job_id] = msgspec.structs.replace(
            entry,
            attempt=entry.attempt + 1,
            lease_until_ms=0,
            scheduled_at_ms=sched_ms,
            worker_id=None,
            error=error,
        )
        self.statuses[job_id] = "ready"
        return True

    async def cancel(self, job_id: str) -> bool:
        entry = self.entries.get(job_id)
        if entry is None or self.statuses.get(job_id) not in {"ready", "claimed"}:
            return False
        now_ms = int(time.time() * 1000)
        self.entries[job_id] = msgspec.structs.replace(
            entry,
            lease_until_ms=0,
            completed_at_ms=entry.completed_at_ms if entry.completed_at_ms is not None else now_ms,
        )
        self.statuses[job_id] = "cancelled"
        self.claimed.pop(job_id, None)
        return True

    async def heartbeat(
        self,
        job_ids: Sequence[str],
        *,
        worker_id: str,
        lease_seconds: float,
    ) -> int:
        now_ms = int(time.time() * 1000)
        new_lease = now_ms + int(lease_seconds * 1000)
        count = 0
        for jid in job_ids:
            if jid in self.claimed and self.claimed[jid] == worker_id and jid in self.entries:
                self.entries[jid] = msgspec.structs.replace(self.entries[jid], lease_until_ms=new_lease)
                count += 1
        return count

    async def reap_stale(self, *, lease_seconds: float = 300.0) -> int:
        _ = lease_seconds
        reaped = len(self.claimed)
        for jid in list(self.claimed):
            if jid in self.entries:
                entry = self.entries[jid]
                self.entries[jid] = msgspec.structs.replace(entry, attempt=entry.attempt + 1, lease_until_ms=0)
                self.statuses[jid] = "ready"
        self.claimed.clear()
        return reaped

    async def get_entry(self, job_id: str) -> QueueEntry | None:
        self.get_entry_calls += 1
        return self.entries.get(job_id)

    async def get_entry_status(self, job_id: str) -> str | None:
        self.get_entry_status_calls += 1
        return self.statuses.get(job_id)

    async def list_entries(
        self,
        queue: str | None = None,
        *,
        status: str | None = "ready",
        limit: int = 100,
    ) -> list[QueueEntry]:
        results: list[QueueEntry] = []
        for jid, entry in self.entries.items():
            if queue is not None and entry.queue != queue:
                continue
            row_status = self.statuses.get(jid, "ready")
            if status is None or row_status == status:
                results.append(entry)
            if len(results) >= limit:
                break
        return results

    async def cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        terminal_statuses = {"completed", "dead_letter", "cancelled", "expired", "interrupted"}
        deleted = 0
        for jid in list(self.entries):
            if limit is not None and deleted >= limit:
                break
            entry = self.entries[jid]
            row_status = self.statuses.get(jid)
            if (
                row_status in terminal_statuses
                and entry.completed_at_ms is not None
                and entry.completed_at_ms < before_ms
            ):
                del self.entries[jid]
                self.statuses.pop(jid, None)
                self.completed.discard(jid)
                deleted += 1
        return deleted

    async def get_entry_by_key(self, key: str, *, queue: str | None = None) -> QueueEntry | None:
        for entry in self.entries.values():
            if queue is not None and entry.queue != queue:
                continue
            if entry.headers.get("key") == key or entry.headers.get("idempotency_key") == key:
                return entry
        return None

    async def reserve_identity(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str,
        ttl_seconds: float | None = None,
    ) -> QueueReservation | None:
        _ = ttl_seconds
        existing = self.reservations.get(key)
        if existing is not None:
            return existing
        self.reservations[key] = QueueReservation(
            key=key,
            job_id=job_id,
            task_name=task_name,
            created_at_ms=int(time.time() * 1000),
        )
        return None

    async def get_reservation(self, key: str) -> QueueReservation | None:
        return self.reservations.get(key)

    async def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        existing = self.reservations.get(key)
        if existing is None:
            return False
        if expected_job_id is not None and existing.job_id != expected_job_id:
            return False
        del self.reservations[key]
        return True

    async def assign_worker(self, job_id: str, *, worker_id: str, attempt: int) -> bool:
        entry = self.entries.get(job_id)
        if entry is None or self.statuses.get(job_id) != "claimed" or entry.attempt != attempt:
            return False
        self.entries[job_id] = msgspec.structs.replace(entry, worker_id=worker_id)
        self.claimed[job_id] = worker_id
        return True

    async def touch_heartbeats(self, job_ids: Sequence[str], *, heartbeat_at_ms: int) -> int:
        touched = 0
        for jid in job_ids:
            entry = self.entries.get(jid)
            if entry is not None and self.statuses.get(jid) == "claimed":
                self.entries[jid] = msgspec.structs.replace(entry, heartbeat_at_ms=heartbeat_at_ms)
                touched += 1
        return touched

    async def null_heartbeats(self, job_ids: Sequence[str]) -> int:
        cleared = 0
        for jid in job_ids:
            entry = self.entries.get(jid)
            if entry is not None and entry.heartbeat_at_ms is not None:
                self.entries[jid] = msgspec.structs.replace(entry, heartbeat_at_ms=None)
                cleared += 1
        return cleared

    async def interrupt_task(self, job_id: str, *, error: str | None = None) -> bool:
        entry = self.entries.get(job_id)
        if entry is None or self.statuses.get(job_id) not in {"ready", "claimed"}:
            return False
        self.entries[job_id] = msgspec.structs.replace(
            entry,
            attempt=entry.attempt + 1,
            lease_until_ms=0,
            worker_id=None,
            heartbeat_at_ms=None,
            error=error,
        )
        self.statuses[job_id] = "interrupted"
        self.claimed.pop(job_id, None)
        return True

    async def expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int:
        expired = 0
        for jid, entry in list(self.entries.items()):
            if limit is not None and expired >= limit:
                break
            if self.statuses.get(jid) == "ready" and entry.expires_at_ms is not None and entry.expires_at_ms <= now_ms:
                self.entries[jid] = msgspec.structs.replace(
                    entry,
                    lease_until_ms=0,
                    completed_at_ms=now_ms,
                )
                self.statuses[jid] = "expired"
                expired += 1
        return expired

    async def next_due_delay(self, queues: Sequence[str]) -> float | None:
        now_ms = int(time.time() * 1000)
        scheds = [
            entry.scheduled_at_ms
            for jid, entry in self.entries.items()
            if self.statuses.get(jid) == "ready"
            and entry.queue in queues
            and entry.scheduled_at_ms is not None
            and entry.scheduled_at_ms > now_ms
        ]
        if not scheds:
            return None
        return max(0.0, (min(scheds) - now_ms) / 1000.0)

    async def promote_scheduled(self, *, limit: int = 100) -> int:
        return 0

    async def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        _ = ttl_seconds
        if key in self.unique_keys:
            return False
        self.unique_keys.add(key)
        return True

    async def release_unique_key(self, key: str) -> bool:
        if key in self.unique_keys:
            self.unique_keys.remove(key)
            return True
        return False

    async def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        now = time.time()
        existing = self.leases.get(lease_key)
        if existing is None or existing[1] <= now or existing[0] == owner_id:
            self.leases[lease_key] = (owner_id, now + ttl_seconds)
            return True
        return False

    async def release_lease(self, lease_key: str, *, owner_id: str) -> bool:
        existing = self.leases.get(lease_key)
        if existing is not None and existing[0] == owner_id:
            del self.leases[lease_key]
            return True
        return False

    async def replace_payload(
        self,
        job_id: str,
        *,
        attempt: int,
        expected: bytes,
        payload: bytes,
        status_scope: Literal["unfinished", "unclaimed", "claimed"] = "unfinished",
    ) -> bool:
        entry = self.entries.get(job_id)
        allowed = (
            {"ready", "scheduled"}
            if status_scope == "unclaimed"
            else ({"claimed"} if status_scope == "claimed" else {"ready", "scheduled", "claimed"})
        )
        if entry is None or self.statuses.get(job_id) not in allowed:
            return False
        if entry.attempt != attempt or entry.payload != expected:
            return False
        self.entries[job_id] = msgspec.structs.replace(entry, payload=bytes(payload))
        return True

    async def get_statistics(self, queue: str | None = None) -> dict[str, int]:
        now_ms = int(time.time() * 1000)
        counts: dict[str, int] = {
            "ready": 0,
            "scheduled": 0,
            "claimed": 0,
            "completed": 0,
            "dead_letter": 0,
            "cancelled": 0,
            "expired": 0,
        }
        total = 0
        for jid, entry in self.entries.items():
            if queue is not None and entry.queue != queue:
                continue
            status = self.statuses.get(jid, "ready")
            if status == "ready" and entry.scheduled_at_ms is not None and entry.scheduled_at_ms > now_ms:
                counts["scheduled"] += 1
            elif status in counts:
                counts[status] += 1
            total += 1
        counts["dlq"] = counts["dead_letter"]
        counts["total"] = total
        return counts

    async def ensure_schema(self) -> None:
        pass

    async def aclose(self) -> None:
        self.closed = True


def test_shm_queue_backend_adaptive_clamping_bounds() -> None:
    """Verify adaptive clamping bounds clamping behavior."""
    backend = SharedQueueBackend(min_wakeup_timeout=0.01, max_wakeup_timeout=1.0)
    assert backend.min_wakeup_timeout == 0.01
    assert backend.max_wakeup_timeout == 1.0


async def test_shm_queue_backend_wait_for_wakeups_timeout() -> None:
    """Verify wait_for_wakeups returns False on timeout."""
    backend = SharedQueueBackend(min_wakeup_timeout=0.001, max_wakeup_timeout=0.005)
    result = await backend.wait_for_wakeups(timeout=0.002)
    assert result is False


async def test_shm_queue_backend_wait_for_wakeups_notification() -> None:
    """Verify wait_for_wakeups returns True when notified."""
    backend = SharedQueueBackend(min_wakeup_timeout=0.001, max_wakeup_timeout=1.0)
    waiting = asyncio.Event()

    class _TrackedEvent(asyncio.Event):
        async def wait(self) -> Literal[True]:
            waiting.set()
            return await super().wait()

    backend._notification_event = _TrackedEvent()

    async def notify_after_wait() -> None:
        await asyncio.wait_for(waiting.wait(), timeout=2.0)
        backend._notification_event.set()

    task = asyncio.create_task(notify_after_wait())
    result = await backend.wait_for_wakeups(timeout=0.5)
    await task
    assert result is True


class _RecordingQueueService:
    """Concrete queue service double recording execute_record invocations."""

    def __init__(self) -> None:
        self.calls: list[tuple[QueuedTaskRecord, str | None]] = []

    async def execute_record(
        self,
        record: QueuedTaskRecord,
        *,
        worker_id: str | None = None,
    ) -> QueuedTaskRecord:
        self.calls.append((record, worker_id))
        return record


class _TaskStub(msgspec.Struct, frozen=True):
    """Concrete task descriptor double for DITaskDependencyProvider tests."""

    fn: Callable[..., Any]
    name: str = "demo"


class _StubSQLSpecConfig:
    """Concrete SQLSpec configuration double for create_sqlspec_queue_config tests."""

    is_async: ClassVar[bool] = False
    is_replica: bool = False
    _is_replica: bool = False

    def __init__(self) -> None:
        self.statement_config: Any = None
        self.extension_config: dict[str, Any] = {}
        self.driver_features: dict[str, Any] = {}


class _StubQueueStore:
    """Concrete queue store class placeholder for SQLSpec config tests."""


class _StubEventsStore:
    """Concrete events store class placeholder for SQLSpec config tests."""


async def test_shm_execution_backend_execute() -> None:
    """Verify SharedExecutionBackend executes records directly via the queue service."""
    backend = SharedExecutionBackend()
    service = _RecordingQueueService()
    record = QueuedTaskRecord(task_name="demo")

    executed = await backend.execute(cast("QueueService", service), record, worker_id="test-worker")
    assert executed is record
    assert service.calls == [(record, "test-worker")]


def test_create_shm_queue_config() -> None:
    """Verify create_shm_queue_config produces a valid QueueConfig."""
    cfg = create_shm_queue_config()
    assert isinstance(cfg.queue_backend, SharedQueueBackendConfig)
    assert cfg.execution_backend == "vertebra.extensions.litestar.queues.backend.SharedExecutionBackend"

    resolved_queue = cfg.get_queue_backend()
    assert isinstance(resolved_queue, SharedQueueBackend)
    resolved_exec = cfg.get_execution_backend()
    assert isinstance(resolved_exec, SharedExecutionBackend)


def test_create_sqlspec_queue_config() -> None:
    """Verify create_sqlspec_queue_config constructs SQLSpecBackendConfig and channels events."""
    sqlspec_cfg = _StubSQLSpecConfig()
    cfg = create_sqlspec_queue_config(
        sqlspec_config=sqlspec_cfg,
        queue_store_class=_StubQueueStore,
        events_store_class=_StubEventsStore,
    )
    assert cfg.events is not None
    assert cfg.worker is not None


def test_create_store_queue_config() -> None:
    """Verify create_store_queue_config produces a valid StoreQueueBackend configuration."""
    store = InMemoryAsyncQueueStore()
    cfg = create_store_queue_config(store=store, terminal_ttl=timedelta(minutes=5))
    assert isinstance(cfg.queue_backend, StoreQueueBackendConfig)
    assert cfg.queue_backend.backend_name == "vertebra_store"
    assert cfg.queue_backend.terminal_ttl == timedelta(minutes=5)

    backend = cfg.get_queue_backend()
    assert isinstance(backend, StoreQueueBackend)
    assert backend.store is store
    assert backend.terminal_ttl == timedelta(minutes=5)


async def test_store_queue_backend_lifecycle() -> None:
    """Verify enqueue, claim, complete, fail, and lifecycle methods on StoreQueueBackend."""
    store = InMemoryAsyncQueueStore()
    backend = StoreQueueBackend(store=store)

    assert backend.capabilities.supports_maintenance is True

    record = await backend.enqueue(
        task_name="send_email",
        args=("user@example.com",),
        kwargs={"subject": "Welcome"},
        queue="emails",
        max_retries=2,
    )
    assert record.task_name == "send_email"
    assert record.queue == "emails"
    assert record.max_retries == 2

    claimed = await backend.claim_many(limit=5, queues=("emails",))
    assert len(claimed) == 1
    assert claimed[0].id == record.id
    assert claimed[0].task_name == "send_email"

    heartbeats = await backend.touch_heartbeats([HeartbeatTouch(task_id=record.id, expected_retry_count=0)])
    assert record.id in heartbeats.touched_task_ids

    await backend.complete_task(record.id)
    assert str(record.id) in store.completed

    rec2 = await backend.enqueue(task_name="failing_task", queue="default")
    await backend.fail_task(rec2.id, error="failed deliberately", retry=True)

    recovery = await backend.requeue_stale_running()
    assert recovery.requeued == 0

    await backend.close()
    assert store.closed is True


async def test_store_queue_backend_carries_enqueue_metadata_on_queue_entry() -> None:
    """Verify enqueue metadata reaches QueueEntry.metadata and store-returned values win on read."""
    store = InMemoryAsyncQueueStore()
    backend = StoreQueueBackend(store=store)

    record = await backend.enqueue(
        task_name="run_export",
        queue="exports",
        metadata={"execution_id": "exec-1", "requested_by": "ops"},
    )
    job_id = str(record.id)
    assert store.entries[job_id].metadata == {"execution_id": "exec-1", "requested_by": "ops"}

    store.entries[job_id] = msgspec.structs.replace(store.entries[job_id], metadata={"execution_id": "exec-2"})
    fetched = await backend.get_task(record.id)
    assert fetched is not None
    assert fetched.metadata == {"execution_id": "exec-2", "requested_by": "ops"}


class _QueueTestConfigService:
    """Minimal config service fixture for DITaskDependencyProvider tests."""

    def __init__(self, app_name: str = "VertebraApp") -> None:
        self.app_name = app_name


@pytest.mark.parametrize("use_external_app_context", [False, True])
async def test_di_task_dependency_provider_resolution(use_external_app_context: bool) -> None:
    """Verify DITaskDependencyProvider resolves marked dependencies and request-scope seeds."""
    cfg = _QueueTestConfigService("VertebraApp")
    registry = DIRegistry(
        "queue-resolution",
        [
            Provider.value(cfg, key="config"),
            Provider.value(cfg),
        ],
    )

    def sample_task(
        payload: str,
        config: NamedDependency[_QueueTestConfigService],
        typed_cfg: TypeDependency[_QueueTestConfigService],
        task: NamedDependency[Any],
        record: NamedDependency[Any],
        context: NamedDependency[Any],
        task_id: NamedDependency[str],
    ) -> str:
        return f"{payload}:{config.app_name}:{typed_cfg.app_name}:{task_id}:{task}:{record}:{context}"

    task_stub = _TaskStub(fn=sample_task, name="sample_task")
    record = QueuedTaskRecord(task_name="sample_task")
    exec_context = {"trace": "test-token-placeholder"}

    if use_external_app_context:
        registry.freeze()
        async with DIContext(registry, "app") as app_ctx:
            provider = DITaskDependencyProvider(registry, app_di_context=app_ctx)
            async with provider(task_stub, record, context=exec_context) as resolved_deps:
                assert "payload" not in resolved_deps
                assert resolved_deps["config"] is cfg
                assert resolved_deps["typed_cfg"] is cfg
                assert resolved_deps["task"] is task_stub
                assert resolved_deps["record"] is record
                assert resolved_deps["context"] is exec_context
                assert resolved_deps["task_id"] == str(record.id)
            await provider.close()
            assert await app_ctx.solve("config") is cfg
    else:
        async with (
            DITaskDependencyProvider(registry) as provider,
            provider(task_stub, record, context=exec_context) as resolved_deps,
        ):
            assert "payload" not in resolved_deps
            assert resolved_deps["config"] is cfg
            assert resolved_deps["typed_cfg"] is cfg
            assert resolved_deps["task"] is task_stub
            assert resolved_deps["record"] is record
            assert resolved_deps["context"] is exec_context
            assert resolved_deps["task_id"] == str(record.id)


@pytest.mark.parametrize("raise_in_body", [False, True])
async def test_di_task_dependency_provider_generator_lifo_teardown(raise_in_body: bool) -> None:
    """Verify request- and handler-scoped generators unwind in LIFO order and owned app context closes on teardown."""
    events: list[str] = []

    async def app_resource() -> AsyncGenerator[str, None]:
        events.append("enter:app")
        try:
            yield "app-conn"
        finally:
            events.append("exit:app")

    def request_first() -> Generator[str, None, None]:
        events.append("enter:req1")
        try:
            yield "req-1"
        finally:
            events.append("exit:req1")

    async def request_second(first: NamedDependency[str]) -> AsyncGenerator[str, None]:
        events.append(f"enter:req2:{first}")
        try:
            yield f"{first}+req-2"
        finally:
            events.append("exit:req2")

    async def handler_resource(second: NamedDependency[str]) -> AsyncGenerator[str, None]:
        events.append(f"enter:handler:{second}")
        try:
            yield f"{second}+handler"
        finally:
            events.append("exit:handler")

    registry = DIRegistry(
        "queue-lifo",
        [
            Provider(app_resource, key="app_res", scope="app"),
            Provider(request_first, key="first", scope="request"),
            Provider(request_second, key="second", scope="request"),
            Provider(handler_resource, key="handler_res", scope="handler"),
        ],
    )

    def sample_task(
        app_res: NamedDependency[str],
        handler_res: NamedDependency[str],
    ) -> str:
        return f"{app_res}:{handler_res}"

    task_stub = _TaskStub(fn=sample_task, name="sample_task")
    record = QueuedTaskRecord(task_name="sample_task")

    provider = DITaskDependencyProvider(registry)
    if raise_in_body:
        with pytest.raises(RuntimeError, match="boom"):
            async with provider(task_stub, record, context=None) as resolved_deps:
                assert resolved_deps == {"app_res": "app-conn", "handler_res": "req-1+req-2+handler"}
                raise RuntimeError("boom")
    else:
        async with provider(task_stub, record, context=None) as resolved_deps:
            assert resolved_deps == {"app_res": "app-conn", "handler_res": "req-1+req-2+handler"}

    assert events == [
        "enter:app",
        "enter:req1",
        "enter:req2:req-1",
        "enter:handler:req-1+req-2",
        "exit:handler",
        "exit:req2",
        "exit:req1",
    ]

    async with provider(task_stub, record, context=None) as second_deps:
        assert second_deps == {"app_res": "app-conn", "handler_res": "req-1+req-2+handler"}

    assert events.count("enter:app") == 1
    assert "exit:app" not in events

    await provider.close()
    assert events[-1] == "exit:app"
    await provider.close()


async def test_di_task_dependency_provider_missing_and_default_dependency() -> None:
    """Verify MissingProviderError for required markers and graceful skip when a default exists."""
    registry = DIRegistry("queue-missing", ())
    provider = DITaskDependencyProvider(registry)

    def missing_task(required: NamedDependency[str]) -> str:
        return required

    def defaulted_task(optional: NamedDependency[str] = "fallback") -> str:
        return optional

    record = QueuedTaskRecord(task_name="demo")

    missing_stub = _TaskStub(fn=missing_task, name="missing_task")
    with pytest.raises(MissingProviderError):
        async with provider(missing_stub, record, context=None):
            pass

    default_stub = _TaskStub(fn=defaulted_task, name="defaulted_task")
    async with provider(default_stub, record, context=None) as resolved:
        assert resolved == {}

    await provider.close()


def test_missing_dependency_error_on_missing_queues(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify MissingDependencyError with extra='queues' when litestar_queues is absent."""
    monkeypatch.setattr("vertebra.utils.module_loader.import_optional", lambda name: None)
    with pytest.raises(MissingDependencyError) as exc_info:
        ensure_module("litestar_queues", package="litestar-queues")
    assert exc_info.value.install_package == "litestar-queues"

    with pytest.raises(MissingDependencyError) as shm_cfg_exc:
        create_shm_queue_config()
    assert shm_cfg_exc.value.package == "litestar-queues"
    assert shm_cfg_exc.value.install_package == "litestar-queues"

    with pytest.raises(MissingDependencyError) as shm_exec_exc:
        SharedExecutionBackend()
    assert shm_exec_exc.value.package == "litestar-queues"
    assert shm_exec_exc.value.install_package == "litestar-queues"


def test_shm_queue_ring_bounds_and_futex_wait_wake() -> None:
    """Verify SharedQueue payload/capacity errors, idle wait timeout, and prompt push wakeup."""
    ring_name = f"vertebra-ring-bounds-{uuid4().hex}-{'x' * 36}"
    ring = SharedQueue(ring_name, capacity=2, slot_bytes=16)
    try:
        assert ring.name == ring_name
        assert ring.wait(timeout_ms=20) is False

        with pytest.raises(ValueError):
            ring.push(b"x" * 17)

        assert ring.push(b"first") == 1
        assert ring.push(b"second") == 2
        with pytest.raises(OverflowError):
            ring.push(b"third")

        assert ring.pop() == b"first"
        assert ring.pop() == b"second"
        assert ring.pop() is None
        assert ring.wait(timeout_ms=20) is False

        ring.wake(wake_all_waiters=False)
        ring.push(b"awake")
        assert ring.wait(timeout_ms=200) is True
        assert ring.pop() == b"awake"
    finally:
        ring.close()
        SharedQueue.unlink(ring_name)


def test_shm_queue_backend_multiprocess_producer_exit_and_worker_execution() -> None:
    """Verify producer exit persistence and consumer Worker.run_once execution over a long ring name."""
    ring_name = f"vertebra-long-cross-process-ring-{uuid4().hex}-{'z' * 24}"
    ctx = multiprocessing.get_context("spawn")
    producer_q: Any = ctx.Queue()
    consumer_q: Any = ctx.Queue()
    try:
        producer = ctx.Process(target=_spawn_producer_enqueue, args=(ring_name, producer_q))
        producer.start()
        producer.join(timeout=15)
        assert producer.exitcode == 0
        task_id_str = producer_q.get(timeout=5)

        consumer = ctx.Process(target=_spawn_consumer_worker, args=(ring_name, task_id_str, consumer_q))
        consumer.start()
        consumer.join(timeout=15)
        assert consumer.exitcode == 0
        processed, status, result = consumer_q.get(timeout=5)
        assert processed == 1
        assert status == "completed"
        assert result == 42
    finally:
        SharedQueue.unlink(ring_name)


async def test_shm_queue_backend_multiprocess_concurrent_claims_no_double_claim() -> None:
    """Verify two spawned worker processes racing claim_many never double-claim a task."""
    ring_name = f"vertebra-race-claim-ring-{uuid4().hex}-{'r' * 24}"
    ctx = multiprocessing.get_context("spawn")
    backend = SharedQueueBackend(ring_name=ring_name)
    try:
        expected_ids: set[str] = set()
        for idx in range(12):
            rec = await backend.enqueue("vertebra_test_cross_process_sum", args=(idx, 1))
            expected_ids.add(str(rec.id))
        await backend.close()

        q1: Any = ctx.Queue()
        q2: Any = ctx.Queue()
        p1 = ctx.Process(target=_spawn_concurrent_claimer, args=(ring_name, "w-1", q1))
        p2 = ctx.Process(target=_spawn_concurrent_claimer, args=(ring_name, "w-2", q2))
        p1.start()
        p2.start()
        p1.join(timeout=15)
        p2.join(timeout=15)
        assert p1.exitcode == 0
        assert p2.exitcode == 0

        claimed_1 = q1.get(timeout=5)
        claimed_2 = q2.get(timeout=5)
        assert set(claimed_1).isdisjoint(set(claimed_2))
        assert set(claimed_1) | set(claimed_2) == expected_ids
    finally:
        await backend.close()
        SharedQueue.unlink(ring_name)


async def test_shm_queue_backend_full_base_contract_surface() -> None:
    """Exercise the complete BaseQueueBackend method surface on SharedQueueBackend."""
    ring_name = f"vertebra-full-surface-ring-{uuid4().hex}-{'s' * 20}"
    backend = SharedQueueBackend(ring_name=ring_name)
    try:
        assert await backend.open() is True
        assert backend.capabilities.supports_worker_wakeups is True
        assert backend.capabilities.supports_maintenance is True

        rec_batch = await backend.enqueue_many(
            [
                TaskRequest(task_name="job_a", args=(1,), queue="q1", priority=5, key="dedup-a"),
                TaskRequest(task_name="job_a", args=(2,), queue="q1", priority=5, key="dedup-a"),
                TaskRequest(
                    task_name="job_future",
                    queue="q1",
                    scheduled_at=datetime.now(UTC) + timedelta(seconds=30),
                ),
            ]
        )
        assert len(rec_batch) == 3
        assert rec_batch[0].id == rec_batch[1].id

        by_key = await backend.get_task_by_key("dedup-a")
        assert by_key is not None
        assert by_key.id == rec_batch[0].id
        assert await backend.time_until_next_due(queues=("q1",)) is not None

        pending = await backend.list_pending(limit=10, queue="q1")
        assert [r.id for r in pending] == [rec_batch[0].id]

        claimed, expired = await backend.claim_many_with_expired(limit=2, queues=("q1",))
        assert [r.id for r in claimed] == [rec_batch[0].id]
        assert expired == []

        assigned = await backend.assign_worker(rec_batch[0].id, worker_id="w-alpha", expected_retry_count=0)
        assert assigned is not None
        assert assigned.worker_id == "w-alpha"

        hb_res = await backend.touch_heartbeats([HeartbeatTouch(task_id=rec_batch[0].id, expected_retry_count=0)])
        assert rec_batch[0].id in hb_res.touched_task_ids
        await backend.null_heartbeats([rec_batch[0].id], expected_retry_count=0)

        stale_recovery = await backend.requeue_stale_running(stale_after=timedelta(seconds=0))
        assert stale_recovery.failed == 1

        interrupted_rec = await backend.enqueue("interruptible", queue="q2", max_retries=1)
        claimed_int, _ = await backend.claim_task_with_expired(interrupted_rec.id)
        assert claimed_int is not None
        await backend.assign_worker(interrupted_rec.id, worker_id="w-beta", expected_retry_count=0)
        requeued_int = await backend.interrupt_task(
            interrupted_rec.id,
            expected_retry_count=0,
            worker_id="w-beta",
            queued_at=datetime.now(UTC),
        )
        assert requeued_int is not None
        assert requeued_int.status == "pending"
        assert requeued_int.retry_count == 1

        ext_rec = await backend.enqueue("ext_job", queue="q3", execution_backend="cloud_run")
        repair = await backend.list_dispatch_repair_candidates("cloud_run", limit=5)
        assert len(repair.records) == 1
        reserved_sched = await backend.reserve_scheduled_execution_ref(
            ext_rec.id,
            "cloud_run",
            "exec-1",
            expected_retry_count=0,
            expected_execution_ref=None,
        )
        assert reserved_sched is not None
        replaced = await backend.replace_execution_ref(ext_rec.id, 0, "exec-1", "exec-2")
        assert replaced is not None
        assert len(await backend.list_running_external()) == 1
        cleared = await backend.clear_execution_ref(ext_rec.id, 0, "exec-2")
        assert cleared is not None and cleared.execution_ref is None

        overdue_rec = await backend.enqueue(
            "overdue_job",
            queue="q4",
            expires_at=datetime.now(UTC) - timedelta(seconds=1),
        )
        expired_list = await backend.expire_overdue()
        assert [r.id for r in expired_list] == [overdue_rec.id]

        done_rec = await backend.enqueue("done_job", queue="q5")
        await backend.claim_task(done_rec.id)
        await backend.complete_task(done_rec.id, result={"ok": True}, expected_retry_count=0)
        assert await backend.wait_for_completion(done_rec.id, timeout=0.1) is True
        completed_list = await backend.list_completed_by_task("done_job")
        assert [r.id for r in completed_list] == [done_rec.id]

        cancel_rec = await backend.enqueue("cancel_target", queue="q6", metadata={"env": "test"})
        assert await backend.cancel_tasks(task_name="cancel_target", queue="q6", metadata={"env": "test"}) == 1
        cancelled = await backend.get_task(cancel_rec.id)
        assert cancelled is not None and cancelled.status == "cancelled"

        assert await backend.reserve_identity("forever-k", task_id=done_rec.id, task_name="done_job") is None
        assert await backend.has_identity("forever-k") is not None
        assert await backend.reset_identity("forever-k", expected_task_id=done_rec.id) is True

        assert await backend.acquire_maintenance("sweep", "tok-1", ttl=timedelta(seconds=5)) is True
        assert await backend.acquire_maintenance("sweep", "tok-2", ttl=timedelta(seconds=5)) is False
        assert await backend.release_maintenance("sweep", "tok-1") is True

        cleaned = await backend.cleanup_terminal(datetime.now(UTC) + timedelta(seconds=1))
        assert cleaned >= 3
    finally:
        await backend.close()
        SharedQueue.unlink(ring_name)


async def test_framework_shm_queue_backend_cross_handle_persistence() -> None:
    """Verify framework SharedQueueBackend persists tasks, leases, and identities in SharedQueue."""
    ring_name = f"vertebra-fw-shm-{uuid4().hex}-{'f' * 20}"
    cfg = FrameworkQueueConfig(backend_url=f"shm://{ring_name}", visibility_timeout_seconds=0.05)
    producer = FrameworkSharedQueueBackend(cfg)
    consumer = FrameworkSharedQueueBackend(cfg)
    try:
        env = TaskEnvelope(task_id="fw-task-1", task_name="compute", lane="cpu", args=(1,))
        await producer.enqueue(env)
        await producer.close()

        claimed = await consumer.dequeue(["cpu"], batch_size=1, timeout_seconds=0.1)
        assert len(claimed) == 1
        assert claimed[0].task_id == "fw-task-1"
        assert claimed[0].receipt_handle is not None
        assert await consumer.heartbeat(claimed[0], lease_seconds=1.0) == QueueHeartbeatResult(
            touched_job_ids=frozenset({"fw-task-1"})
        )
        await consumer.ack(claimed[0])

        assert await consumer.reserve_identity("fw-id", owner_id="worker-a") is True
        assert await consumer.reserve_identity("fw-id", owner_id="worker-b") is False
        assert await consumer.release_identity("fw-id", owner_id="worker-a") is True

        lease = await consumer.acquire_lease("cron:1", "worker-a", 5.0, slot="2026-01-01T00:00Z")
        assert lease is not None
        assert await consumer.acquire_lease("cron:1", "worker-b", 5.0) is None
        renewed = await consumer.renew_lease("cron:1", "worker-a", 10.0)
        assert renewed is not None
    finally:
        await consumer.close()
        SharedQueue.unlink(ring_name)


@task("vertebra_test_store_worker_record")
async def _store_worker_record_task(label: str, amount: int) -> dict[str, Any]:
    return {"label": label, "amount": amount * 2}


async def test_store_queue_backend_enqueue_many_preserves_fields_and_empty_noop() -> None:
    """Verify enqueue_many([]) is a no-op and batch TaskRequest fields survive StoreQueueBackend round-trips."""
    store = InMemoryAsyncQueueStore()
    backend = StoreQueueBackend(store=store)

    assert await backend.enqueue_many([]) == []
    assert store.enqueue_many_calls == 0

    expires_at = datetime.now(UTC) + timedelta(minutes=15)
    scheduled_at = datetime.now(UTC) - timedelta(seconds=1)
    requests = [
        TaskRequest(
            task_name="vertebra_test_store_worker_record",
            args=("invoice", 10),
            kwargs={},
            queue="billing",
            priority=9,
            max_retries=3,
            scheduled_at=scheduled_at,
            expires_at=expires_at,
            key="bill-key-1",
            execution_backend="local",
            execution_profile="high-mem",
            metadata={"tenant": "acme", "step": 1},
        ),
        TaskRequest(
            task_name="vertebra_test_store_worker_record",
            args=("welcome", 5),
            kwargs={},
            queue="emails",
            priority=4,
            max_retries=1,
            expires_at=expires_at,
            key="email-key-1",
            execution_backend="local",
            execution_profile="fast",
            metadata={"tenant": "beta", "step": 2},
        ),
    ]
    records = await backend.enqueue_many(requests)
    assert store.enqueue_many_calls == 1
    assert len(records) == 2
    assert records[0].id != records[1].id

    for req, rec in zip(requests, records, strict=True):
        assert rec.task_name == req.task_name
        assert rec.queue == req.queue
        assert rec.priority == req.priority
        assert rec.max_retries == req.max_retries
        assert rec.expires_at == req.expires_at
        assert rec.execution_backend == req.execution_backend
        assert rec.execution_profile == req.execution_profile
        assert rec.metadata == req.metadata
        assert rec.key == req.key

        loaded = await backend.get_task_by_key(req.key or "")
        assert loaded is not None
        assert loaded.id == rec.id
        assert loaded.queue == req.queue
        assert loaded.priority == req.priority
        assert loaded.expires_at == req.expires_at
        assert loaded.execution_backend == req.execution_backend
        assert loaded.execution_profile == req.execution_profile
        assert loaded.metadata == req.metadata


async def test_store_queue_backend_real_worker_execution_across_queues() -> None:
    """Drive real litestar_queues.Worker execution over StoreQueueBackend across non-default queues."""
    store = InMemoryAsyncQueueStore()
    backend = StoreQueueBackend(store=store)
    service = QueueService(
        QueueConfig(worker=WorkerConfig(batch_size=10, max_concurrency=4)),
        queue_backend=backend,
    )
    worker = Worker(service)

    enqueued = await backend.enqueue_many(
        [
            TaskRequest(
                task_name="vertebra_test_store_worker_record",
                args=("billing-1", 3),
                queue="billing",
                priority=10,
                key="worker-bill-1",
                metadata={"channel": "invoice"},
            ),
            TaskRequest(
                task_name="vertebra_test_store_worker_record",
                args=("email-1", 4),
                queue="emails",
                priority=5,
                key="worker-email-1",
                metadata={"channel": "smtp"},
            ),
        ]
    )
    assert len(await backend.list_pending(limit=10)) == 2
    assert len(await backend.list_pending(limit=10, queue="billing")) == 1

    processed = await worker.run_once()
    await worker.stop()
    assert processed == 2

    completed = await backend.list_completed_by_task("vertebra_test_store_worker_record", limit=10)
    assert {rec.id for rec in completed} == {rec.id for rec in enqueued}
    assert {rec.queue for rec in completed} == {"billing", "emails"}

    billing_rec = await backend.get_task_by_key("worker-bill-1")
    email_rec = await backend.get_task_by_key("worker-email-1")
    assert billing_rec is not None and billing_rec.status == "completed"
    assert email_rec is not None and email_rec.status == "completed"

    running_only = await backend.enqueue(
        "vertebra_test_store_worker_record",
        args=("running-1", 1),
        queue="billing",
        key="running-bill-key",
    )
    claimed = await backend.claim_task(running_only.id)
    assert claimed is not None
    running_external = await backend.list_running_external()
    assert [rec.id for rec in running_external] == [running_only.id]
    assert running_external[0].queue == "billing"


async def test_store_queue_backend_worker_start_loop_and_cleanup() -> None:
    """Run Worker.start() loop against StoreQueueBackend with maintenance and forever reservations."""
    store = InMemoryAsyncQueueStore()
    backend = StoreQueueBackend(store=store)
    service = QueueService(
        QueueConfig(worker=WorkerConfig(batch_size=10, max_concurrency=4)),
        queue_backend=backend,
    )
    worker = Worker(service)

    forever_id = uuid4()
    assert await backend.reserve_identity("forever-invoice", task_id=forever_id, task_name="bill") is None
    contender = await backend.reserve_identity("forever-invoice", task_id=uuid4(), task_name="bill")
    assert isinstance(contender, TaskReservation)
    assert contender.task_id == forever_id

    existing_res = await backend.has_identity("forever-invoice")
    assert isinstance(existing_res, TaskReservation)
    assert existing_res.task_id == forever_id
    assert existing_res.task_name == "bill"
    assert await backend.has_identity("missing-reservation") is None

    await backend.enqueue_many(
        [
            TaskRequest(
                task_name="vertebra_test_store_worker_record",
                args=("loop-a", 7),
                queue="billing",
            ),
            TaskRequest(
                task_name="vertebra_test_store_worker_record",
                args=("loop-b", 8),
                queue="emails",
            ),
        ]
    )

    worker_task = asyncio.create_task(worker.start())
    try:
        completed: list[Any] = []
        for _ in range(50):
            completed = await backend.list_completed_by_task("vertebra_test_store_worker_record", limit=10)
            if len(completed) == 2:
                break
            await asyncio.sleep(0.02)
        assert len(completed) == 2
    finally:
        await worker.stop()
        await worker_task

    deleted = await backend.cleanup_terminal(datetime.now(UTC) + timedelta(seconds=5), limit=10)
    assert deleted == 2
    assert await backend.list_completed_by_task("vertebra_test_store_worker_record", limit=10) == []

    retained_res = await backend.has_identity("forever-invoice")
    assert isinstance(retained_res, TaskReservation)
    assert retained_res.task_id == forever_id

    assert await backend.reset_identity("forever-invoice", expected_task_id=uuid4()) is False
    assert await backend.reset_identity("forever-invoice", expected_task_id=forever_id) is True
    assert await backend.has_identity("forever-invoice") is None


@pytest.mark.parametrize(
    ("wrong_worker", "wrong_retry"),
    [
        ("other-worker", 0),
        ("worker-alpha", 1),
    ],
)
async def test_store_queue_backend_worker_control_fencing_and_expiry(
    wrong_worker: str,
    wrong_retry: int,
) -> None:
    """Verify assign_worker, interrupt_task, null_heartbeats, cancel_tasks, and expire_overdue."""
    store = InMemoryAsyncQueueStore()
    backend = StoreQueueBackend(store=store)

    rec = await backend.enqueue(
        "vertebra_test_store_worker_record",
        args=("ctrl", 1),
        queue="billing",
        metadata={"env": "staging"},
    )
    claimed = await backend.claim_task(rec.id)
    assert claimed is not None

    assert await backend.assign_worker(rec.id, worker_id="worker-alpha", expected_retry_count=99) is None
    assigned = await backend.assign_worker(rec.id, worker_id="worker-alpha", expected_retry_count=0)
    assert assigned is not None
    assert assigned.worker_id == "worker-alpha"

    await backend.touch_heartbeats([HeartbeatTouch(task_id=rec.id, expected_retry_count=0)])
    hb_entry = await store.get_entry(str(rec.id))
    assert hb_entry is not None and hb_entry.heartbeat_at_ms is not None

    await backend.null_heartbeats([rec.id], expected_retry_count=99)
    still_hb = await store.get_entry(str(rec.id))
    assert still_hb is not None and still_hb.heartbeat_at_ms is not None

    await backend.null_heartbeats([rec.id], expected_retry_count=0)
    cleared_hb = await store.get_entry(str(rec.id))
    assert cleared_hb is not None and cleared_hb.heartbeat_at_ms is None

    assert (
        await backend.interrupt_task(
            rec.id,
            expected_retry_count=wrong_retry,
            worker_id=wrong_worker,
            queued_at=datetime.now(UTC),
        )
        is None
    )
    interrupted = await backend.interrupt_task(
        rec.id,
        expected_retry_count=0,
        worker_id="worker-alpha",
        queued_at=datetime.now(UTC),
    )
    assert interrupted is not None
    assert interrupted.status == "pending"

    overdue = await backend.enqueue(
        "vertebra_test_store_worker_record",
        args=("late", 2),
        queue="emails",
        expires_at=datetime.now(UTC) - timedelta(seconds=5),
    )
    expired = await backend.expire_overdue(limit=10)
    assert [item.id for item in expired] == [overdue.id]
    assert expired[0].status == "expired"

    to_cancel = await backend.enqueue(
        "vertebra_test_store_worker_record",
        args=("cancel-me", 3),
        queue="emails",
        metadata={"tag": "drop"},
    )
    assert await backend.cancel_tasks(metadata={"tag": "keep"}) == 0
    assert await backend.cancel_tasks(metadata={"tag": "drop"}) == 1
    cancelled = await backend.get_task(to_cancel.id)
    assert cancelled is not None and cancelled.status == "cancelled"


class _ClaimOnlyQueueStore:
    """Queue store exposing ``claim`` and ``release`` but no ``claim_job`` for fallback claim coverage."""

    def __init__(self) -> None:
        self._inner = StatefulAsyncQueueStore()

    async def enqueue(self, entry: QueueEntry) -> str:
        return await self._inner.enqueue(entry)

    async def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        return await self._inner.claim(queues, limit=limit, worker_id=worker_id, lease_seconds=lease_seconds)

    async def release(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        delay_seconds: float | None = None,
    ) -> bool:
        return await self._inner.release(job_id, attempt=attempt, worker_id=worker_id, delay_seconds=delay_seconds)

    async def get_entry(self, job_id: str) -> QueueEntry | None:
        return await self._inner.get_entry(job_id)

    async def get_entry_status(self, job_id: str) -> str | None:
        return await self._inner.get_entry_status(job_id)

    async def list_entries(
        self,
        queue: str | None = None,
        *,
        status: str | None = None,
        limit: int = 100,
    ) -> list[QueueEntry]:
        return await self._inner.list_entries(queue, status=status, limit=limit)

    def __getattr__(self, name: str) -> Any:
        if name == "claim_job":
            raise AttributeError(name)
        return getattr(self._inner, name)


async def test_store_queue_backend_claim_task_fallback_releases_other_entries_without_burning_attempts() -> None:
    """Verify claim_task over a store without claim_job returns non-target entries with their attempt intact."""
    store = _ClaimOnlyQueueStore()
    backend = StoreQueueBackend(store=cast("Any", store))
    first_id = uuid4()
    second_id = uuid4()
    await store.enqueue(QueueEntry(job_id=str(first_id), queue="default", task_name="a", payload=b"{}", max_attempts=3))
    await store.enqueue(
        QueueEntry(job_id=str(second_id), queue="default", task_name="b", payload=b"{}", max_attempts=3)
    )

    claimed = await backend.claim_task(second_id)

    assert claimed is not None
    assert claimed.id == second_id
    first_entry = await store.get_entry(str(first_id))
    assert first_entry is not None
    assert first_entry.attempt == 1
    assert await store.get_entry_status(str(first_id)) == "ready"


@task("vertebra_test_di_exclusion_unique", unique_by="arguments")
async def _di_exclusion_unique_task(
    order_id: str,
    config: NamedDependency[_QueueTestConfigService],
    typed_cfg: TypeDependency[_QueueTestConfigService],
    task_id: NamedDependency[str],
    *extra_args: Any,
    **extra_kwargs: Any,
) -> dict[str, Any]:
    return {
        "order_id": order_id,
        "app_name": config.app_name,
        "typed_app_name": typed_cfg.app_name,
        "task_id": task_id,
        "extra_args": list(extra_args),
        "extra_kwarg_keys": sorted(key for key in extra_kwargs if key != "_task_context"),
    }


async def test_di_task_dependency_provider_parameter_exclusion_and_execution() -> None:
    """Verify dependency_parameter_names excludes DI kwargs from enqueue/identity while injecting on run."""
    cfg = _QueueTestConfigService("VertebraQueues")
    registry = DIRegistry(
        "queue-exclusion",
        [
            Provider.value(cfg, key="config"),
            Provider.value(cfg),
        ],
    )
    provider = DITaskDependencyProvider(registry)

    assert provider.dependency_parameter_names(_di_exclusion_unique_task) == frozenset(
        {"config", "typed_cfg", "task_id"}
    )

    store = InMemoryAsyncQueueStore()
    backend = StoreQueueBackend(store=store)
    queue_config = QueueConfig(
        task_dependency_provider=provider,
        worker=WorkerConfig(placement="external"),
    )

    async with QueueService(queue_config, queue_backend=backend) as service:
        with pytest.raises(TypeError, match="attempt context"):
            await service.enqueue(_di_exclusion_unique_task, "ord-1", config="spoofed")

        with pytest.raises(TypeError, match="attempt context"):
            await service.enqueue(_di_exclusion_unique_task, "ord-1", task_id="spoofed-id")

        first = await service.enqueue(_di_exclusion_unique_task, "ord-1")
        second = await service.enqueue(_di_exclusion_unique_task, "ord-1")
        third = await service.enqueue(_di_exclusion_unique_task, "ord-2")

        assert first.record is not None
        assert second.record is not None
        assert third.record is not None
        assert first.record.key is not None
        assert second.record.key == first.record.key
        assert third.record.key != first.record.key

        claimed = await backend.claim_task(first.id)
        assert claimed is not None
        executed = await service.execute_record(claimed)
        assert executed.status == "completed"
        assert executed.result == {
            "order_id": "ord-1",
            "app_name": "VertebraQueues",
            "typed_app_name": "VertebraQueues",
            "task_id": str(first.id),
            "extra_args": [],
            "extra_kwarg_keys": [],
        }


def _install_monotonic_backend_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Patch queues.backend.datetime with a strictly increasing UTC clock."""
    base = datetime.now(UTC)
    tick = 0

    class _MonotonicDatetime:
        @staticmethod
        def now(tz: Any = None) -> datetime:
            nonlocal tick
            tick += 1
            current = base + timedelta(milliseconds=tick)
            return current if tz is None else current.astimezone(tz)

        @staticmethod
        def fromtimestamp(timestamp: float, tz: Any = None) -> datetime:
            return datetime.fromtimestamp(timestamp, tz=tz)

    monkeypatch.setattr("vertebra.extensions.litestar.queues.backend.datetime", _MonotonicDatetime)


def _install_monotonic_shm_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Patch queues.shm_backend._utc_now with a strictly increasing UTC clock."""
    base = datetime.now(UTC)
    tick = 0

    def _next_utc() -> datetime:
        nonlocal tick
        tick += 1
        return base + timedelta(milliseconds=tick)

    monkeypatch.setattr("vertebra.extensions.litestar.queues.shm_backend.utc_now", _next_utc)


async def test_di_task_dependency_provider_rejects_positional_only_dependency() -> None:
    """Verify DITaskDependencyProvider rejects positional-only Dependency parameters and accepts regular ones."""
    cfg = _QueueTestConfigService("VertebraQueues")
    registry = DIRegistry("queue-pos-only", [Provider.value(cfg, key="config")])
    provider = DITaskDependencyProvider(registry)

    def positional_dep_task(config: NamedDependency[_QueueTestConfigService], /) -> str:
        return config.app_name

    def positional_arg_with_kw_dep_task(
        order_id: str,
        /,
        config: NamedDependency[_QueueTestConfigService],
    ) -> str:
        return f"{order_id}:{config.app_name}"

    bad_task = _TaskStub(fn=positional_dep_task, name="positional_dep_task")
    record = QueuedTaskRecord(task_name="positional_dep_task")

    with pytest.raises(DIRegistrationError, match="positional-only"):
        provider.dependency_parameter_names(bad_task)

    with pytest.raises(DIRegistrationError, match="positional-only"):
        async with provider(bad_task, record, context=None):
            pass

    ok_task = _TaskStub(fn=positional_arg_with_kw_dep_task, name="positional_arg_with_kw_dep_task")
    assert provider.dependency_parameter_names(ok_task) == frozenset({"config"})
    async with provider(ok_task, record, context=None) as resolved:
        assert resolved == {"config": cfg}
    await provider.close()


async def test_store_queue_backend_list_tasks_filters_and_pagination(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify StoreQueueBackend.list_tasks filters by status, queue, task_name, key, and paginates newest first."""
    _install_monotonic_backend_clock(monkeypatch)
    store = InMemoryAsyncQueueStore()
    backend = StoreQueueBackend(store=store)
    service = QueueService(QueueConfig(worker=WorkerConfig(placement="external")), queue_backend=backend)

    rec_pending = await backend.enqueue("task.alpha", queue="q-a", key="key-pending")
    rec_scheduled = await backend.enqueue(
        "task.alpha",
        queue="q-a",
        key="key-sched",
        scheduled_at=datetime.now(UTC) + timedelta(minutes=10),
    )
    rec_running = await backend.enqueue("task.beta", queue="q-b", key="key-run")
    assert await backend.claim_task(rec_running.id) is not None
    rec_completed = await backend.enqueue("task.alpha", queue="q-a", key="key-done")
    assert await backend.claim_task(rec_completed.id) is not None
    assert await backend.complete_task(rec_completed.id, result="ok") is not None
    rec_failed = await backend.enqueue("task.beta", queue="q-b", key="key-fail")
    assert await backend.claim_task(rec_failed.id) is not None
    assert await backend.fail_task(rec_failed.id, error="boom", retry=False) is not None
    rec_cancelled = await backend.enqueue("task.gamma", queue="q-a", key="key-cancel")
    assert await backend.cancel_task(rec_cancelled.id) is True

    all_page = await backend.list_tasks(limit=10, offset=0)
    assert isinstance(all_page, TaskListPage)
    assert all_page.total == 6
    assert all_page.limit == 10
    assert all_page.offset == 0
    assert all_page.has_more is False
    assert [item.id for item in all_page.items] == [
        rec_cancelled.id,
        rec_failed.id,
        rec_completed.id,
        rec_running.id,
        rec_scheduled.id,
        rec_pending.id,
    ]

    page_one = await backend.list_tasks(limit=2, offset=0)
    assert page_one.total == 6
    assert page_one.has_more is True
    assert [item.id for item in page_one.items] == [rec_cancelled.id, rec_failed.id]

    page_two = await backend.list_tasks(limit=2, offset=2)
    assert page_two.total == 6
    assert page_two.has_more is True
    assert [item.id for item in page_two.items] == [rec_completed.id, rec_running.id]

    page_three = await backend.list_tasks(limit=2, offset=4)
    assert page_three.total == 6
    assert page_three.has_more is False
    assert [item.id for item in page_three.items] == [rec_scheduled.id, rec_pending.id]

    assert [item.id for item in (await backend.list_tasks(status="pending")).items] == [rec_pending.id]
    assert [item.id for item in (await backend.list_tasks(status="scheduled")).items] == [rec_scheduled.id]
    assert [item.id for item in (await backend.list_tasks(status="running")).items] == [rec_running.id]
    assert [item.id for item in (await backend.list_tasks(status="completed")).items] == [rec_completed.id]
    assert [item.id for item in (await backend.list_tasks(status="failed")).items] == [rec_failed.id]
    assert [item.id for item in (await backend.list_tasks(status="cancelled")).items] == [rec_cancelled.id]

    multi_status = await backend.list_tasks(status=("pending", "completed", "failed"))
    assert multi_status.total == 3
    assert [item.id for item in multi_status.items] == [rec_failed.id, rec_completed.id, rec_pending.id]

    empty_status = await backend.list_tasks(status=())
    assert empty_status.items == []
    assert empty_status.total == 0
    assert empty_status.has_more is False

    queue_filtered = await backend.list_tasks(queue="q-b")
    assert [item.id for item in queue_filtered.items] == [rec_failed.id, rec_running.id]

    task_filtered = await backend.list_tasks(task_name="task.alpha")
    assert [item.id for item in task_filtered.items] == [rec_completed.id, rec_scheduled.id, rec_pending.id]

    key_filtered = await service.list_tasks(key="key-done")
    assert key_filtered.total == 1
    assert [item.id for item in key_filtered.items] == [rec_completed.id]

    with pytest.raises(QueueConfigurationError):
        await backend.list_tasks(limit=0)
    with pytest.raises(QueueConfigurationError):
        await backend.list_tasks(offset=-1)
    with pytest.raises(QueueConfigurationError):
        await backend.list_tasks(status=cast("Any", "not-a-status"))


async def test_store_queue_backend_list_tasks_handles_over_1000_entries_in_single_bucket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify StoreQueueBackend.list_tasks adaptively fetches past 1,000 oldest-first entries without truncation."""
    _install_monotonic_backend_clock(monkeypatch)
    store = InMemoryAsyncQueueStore()
    backend = StoreQueueBackend(store=store)
    future_at = datetime.now(UTC) + timedelta(hours=1)

    records = []
    for idx in range(1050):
        task_name = "task.late_target" if idx in {1015, 1040} else "task.bulk"
        scheduled_at = future_at if idx in {1020, 1035} else None
        records.append(await backend.enqueue(task_name, queue="q-bulk", scheduled_at=scheduled_at))

    newest_page = await backend.list_tasks(limit=25, offset=0)
    assert newest_page.total == 1050
    assert newest_page.has_more is True
    assert [item.id for item in newest_page.items] == [rec.id for rec in reversed(records[-25:])]

    by_name = await backend.list_tasks(task_name="task.late_target")
    assert by_name.total == 2
    assert [item.id for item in by_name.items] == [records[1040].id, records[1015].id]

    by_scheduled = await backend.list_tasks(status="scheduled")
    assert by_scheduled.total == 2
    assert [item.id for item in by_scheduled.items] == [records[1035].id, records[1020].id]

    class _CappedStore(InMemoryAsyncQueueStore):
        def __init__(self, inner: InMemoryAsyncQueueStore, cap: int) -> None:
            super().__init__()
            self._inner = inner
            self._cap = cap
            self.limits_seen: list[int] = []

        async def list_entries(
            self,
            queue: str | None = None,
            *,
            status: str | None = "ready",
            limit: int = 100,
        ) -> list[QueueEntry]:
            self.limits_seen.append(limit)
            return await self._inner.list_entries(queue, status=status, limit=min(limit, self._cap))

    capped_store = _CappedStore(store, cap=1000)
    capped_backend = StoreQueueBackend(store=capped_store)
    capped_page = await capped_backend.list_tasks(status="pending", limit=10, offset=0)
    assert capped_page.total == 1000
    assert capped_store.limits_seen == [1000, 2000]


async def test_shm_queue_backend_list_tasks_filters_and_pagination(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify SharedQueueBackend.list_tasks filters by status, queue, task_name, key, and paginates newest first."""
    _install_monotonic_shm_clock(monkeypatch)
    ring_name = f"vertebra-list-tasks-ring-{uuid4().hex}"
    backend = SharedQueueBackend(ring_name=ring_name)
    try:
        rec_pending = await backend.enqueue("task.alpha", queue="q-a", key="shm-pending")
        rec_scheduled = await backend.enqueue(
            "task.alpha",
            queue="q-a",
            key="shm-sched",
            scheduled_at=datetime.now(UTC) + timedelta(minutes=10),
        )
        rec_running = await backend.enqueue("task.beta", queue="q-b", key="shm-run")
        assert await backend.claim_task(rec_running.id) is not None
        rec_completed = await backend.enqueue("task.alpha", queue="q-a", key="shm-done")
        assert await backend.claim_task(rec_completed.id) is not None
        assert await backend.complete_task(rec_completed.id, result="ok") is not None
        rec_cancelled = await backend.enqueue("task.gamma", queue="q-b", key="shm-cancel")
        assert await backend.cancel_task(rec_cancelled.id) is True

        all_page = await backend.list_tasks(limit=10, offset=0)
        assert isinstance(all_page, TaskListPage)
        assert all_page.total == 5
        assert all_page.has_more is False
        assert [item.id for item in all_page.items] == [
            rec_cancelled.id,
            rec_completed.id,
            rec_running.id,
            rec_scheduled.id,
            rec_pending.id,
        ]

        paged = await backend.list_tasks(limit=2, offset=1)
        assert paged.total == 5
        assert paged.limit == 2
        assert paged.offset == 1
        assert paged.has_more is True
        assert [item.id for item in paged.items] == [rec_completed.id, rec_running.id]

        multi_status = await backend.list_tasks(status=("pending", "completed"))
        assert multi_status.total == 2
        assert [item.id for item in multi_status.items] == [rec_completed.id, rec_pending.id]

        assert [item.id for item in (await backend.list_tasks(status="running")).items] == [rec_running.id]
        assert [item.id for item in (await backend.list_tasks(status="scheduled")).items] == [rec_scheduled.id]
        assert [item.id for item in (await backend.list_tasks(queue="q-b")).items] == [rec_cancelled.id, rec_running.id]
        assert [item.id for item in (await backend.list_tasks(task_name="task.alpha")).items] == [
            rec_completed.id,
            rec_scheduled.id,
            rec_pending.id,
        ]
        assert [item.id for item in (await backend.list_tasks(key="shm-sched")).items] == [rec_scheduled.id]

        empty_status = await backend.list_tasks(status=())
        assert empty_status.items == []
        assert empty_status.total == 0

        with pytest.raises(QueueConfigurationError):
            await backend.list_tasks(limit=0)
        with pytest.raises(QueueConfigurationError):
            await backend.list_tasks(offset=-1)
    finally:
        await backend.close()
        SharedQueue.unlink(ring_name)


def test_create_sqlspec_queue_config_forwards_016_options() -> None:
    """Verify create_sqlspec_queue_config forwards 0.16.0 SQLSpecBackendConfig and QueueConfig options."""
    primary_cfg = _StubSQLSpecConfig()
    heartbeat_cfg = _StubSQLSpecConfig()

    extra_col = EventHistoryExtraColumn(name="tenant_id", source="tenant_id", indexed=True)
    sqlspec_instance = SQLSpec()
    cfg = create_sqlspec_queue_config(
        sqlspec_config=primary_cfg,
        sqlspec=sqlspec_instance,
        migration_mode="versioned",
        terminal_ttl=3600.0,
        heartbeat_pool_config=heartbeat_cfg,
        event_history_extra_columns=(extra_col,),
        column_map={"task_key": "dedup_key"},
        native_json_columns=("metadata_json", "result_json"),
        execution_backends={"local": "local"},
    )

    assert isinstance(cfg.queue_backend, SQLSpecBackendConfig)
    assert cfg.queue_backend.sqlspec is sqlspec_instance
    assert cfg.queue_backend.migration_mode == "versioned"
    assert cfg.queue_backend.terminal_ttl == 3600.0
    assert cfg.queue_backend.heartbeat_pool_config is heartbeat_cfg
    assert cfg.queue_backend.event_history_extra_columns == (extra_col,)
    assert cfg.queue_backend.column_map["task_key"] == "dedup_key"
    assert cfg.queue_backend.native_json_columns == frozenset({"metadata_json", "result_json"})
    assert cfg.execution_backends == {"local": "local"}
    assert cfg.resolved_execution_backends() == {"local": "local"}

    sqlspec_only = create_sqlspec_queue_config(sqlspec=sqlspec_instance)
    assert isinstance(sqlspec_only.queue_backend, SQLSpecBackendConfig)
    assert sqlspec_only.queue_backend.sqlspec is sqlspec_instance
    assert sqlspec_only.queue_backend.sqlspec_config is None

    with pytest.raises(TypeError, match="native_json_columns"):
        create_sqlspec_queue_config(sqlspec_config=primary_cfg, native_json_columns="metadata_json")

    with pytest.raises(TypeError, match="native_json_columns"):
        create_sqlspec_queue_config(
            sqlspec_config=primary_cfg,
            native_json_columns=cast("Any", b"metadata_json"),
        )


async def test_shared_queue_backend_sorted_heartbeats_and_requeue_clears_execution_ref() -> None:
    """Verify SharedQueueBackend sorts touch_heartbeats and clears execution_ref on stale requeue."""
    ring_name = f"vertebra-lq-parity-{uuid4().hex[:12]}"
    backend = SharedQueueBackend(ring_name=ring_name)
    try:
        r1 = await backend.enqueue("parity_job", queue="q", max_retries=2, execution_backend="cloud_run")
        r2 = await backend.enqueue("parity_job", queue="q", max_retries=2)
        reserved = await backend.reserve_scheduled_execution_ref(
            r1.id,
            "cloud_run",
            "exec-stale-1",
            expected_retry_count=0,
            expected_execution_ref=None,
        )
        assert reserved is not None and reserved.execution_ref == "exec-stale-1"
        claimed = await backend.claim_many(limit=2, queues=("q",))
        assert len(claimed) == 2

        touches = sorted([r1.id, r2.id], key=str, reverse=True)
        hb_result = await backend.touch_heartbeats(
            [HeartbeatTouch(task_id=tid, expected_retry_count=0) for tid in touches]
        )
        assert hb_result.touched_task_ids == {r1.id, r2.id}

        recovery = await backend.requeue_stale_running(stale_after=timedelta(seconds=0))
        assert recovery.requeued == 2
        reloaded = await backend.get_task(r1.id)
        assert reloaded is not None
        assert reloaded.execution_ref is None
    finally:
        await backend.close()
        SharedQueue.unlink(ring_name)


async def test_store_queue_backend_renew_claims_limit_requeue_running_external_and_fencing() -> None:
    """Verify StoreQueueBackend renew_claims locked classification, bounded requeue, external listing, and fencing."""

    class _RenewAwareStore(InMemoryAsyncQueueStore):
        def __init__(self) -> None:
            super().__init__()
            self.renew_calls: list[list[str]] = []
            self.locked_ids: set[str] = set()

        async def renew_claims(
            self,
            job_ids: Sequence[str],
            *,
            worker_id: str,
            lease_seconds: float,
        ) -> QueueHeartbeatResult:
            _ = (worker_id, lease_seconds)
            ids = list(job_ids)
            self.renew_calls.append(ids)
            touched = {jid for jid in ids if jid in self.claimed and jid not in self.locked_ids}
            locked = {jid for jid in ids if jid in self.locked_ids}
            missed = {jid for jid in ids if jid not in touched and jid not in locked}
            return QueueHeartbeatResult(
                touched_job_ids=frozenset(touched),
                locked_job_ids=frozenset(locked),
                missed_job_ids=frozenset(missed),
            )

    store = _RenewAwareStore()
    backend = StoreQueueBackend(store=store)
    r1 = await backend.enqueue("ext_task", queue="q", max_retries=2)
    r2 = await backend.enqueue("ext_task", queue="q", max_retries=2)
    r3 = await backend.enqueue("ext_task", queue="q", max_retries=2)

    await backend.claim_task(r1.id)
    await backend.claim_task(r2.id)
    store.locked_ids.add(str(r2.id))
    reads_before = (store.get_entry_calls, store.get_entry_status_calls)
    hb_claimed = await backend.touch_heartbeats(
        [
            HeartbeatTouch(task_id=r2.id, expected_retry_count=0),
            HeartbeatTouch(task_id=r1.id, expected_retry_count=0),
        ]
    )
    assert (store.get_entry_calls, store.get_entry_status_calls) == reads_before
    assert hb_claimed.touched_task_ids == {r1.id, r2.id}
    assert hb_claimed.missed_task_ids == set()

    hb = await backend.touch_heartbeats(
        [
            HeartbeatTouch(task_id=r2.id, expected_retry_count=0),
            HeartbeatTouch(task_id=r1.id, expected_retry_count=0),
            HeartbeatTouch(task_id=r3.id, expected_retry_count=0),
        ]
    )
    assert (store.get_entry_calls, store.get_entry_status_calls) == (reads_before[0] + 1, reads_before[1])
    assert store.renew_calls[-1] == sorted([str(r1.id), str(r2.id), str(r3.id)])
    assert hb.touched_task_ids == {r1.id, r2.id}
    assert hb.missed_task_ids == {r3.id}

    payload_r3 = msgspec.json.decode(store.entries[str(r3.id)].payload)
    payload_r3["execution_ref"] = "ext-ref-pending"
    store.entries[str(r3.id)] = msgspec.structs.replace(
        store.entries[str(r3.id)],
        payload=msgspec.json.encode(payload_r3),
    )
    running_ext = await backend.list_running_external()
    assert {rec.id for rec in running_ext} == {r1.id, r2.id, r3.id}

    assert await backend.claim_task(r3.id, expected_execution_ref="wrong-ref") is None
    claimed_r3 = await backend.claim_task(r3.id, expected_execution_ref="ext-ref-pending")
    assert claimed_r3 is not None

    assert await backend.fail_task(r3.id, error="boom", expected_execution_ref="wrong-ref") is None
    failed_r3 = await backend.fail_task(
        r3.id,
        error="retryable",
        retry=True,
        expected_execution_ref="ext-ref-pending",
        clear_execution_ref=True,
    )
    assert failed_r3 is not None and failed_r3.execution_ref is None
    reloaded_r3 = await backend.get_task(r3.id)
    assert reloaded_r3 is not None and reloaded_r3.execution_ref is None

    for jid in (str(r1.id), str(r2.id)):
        p = msgspec.json.decode(store.entries[jid].payload)
        p["execution_ref"] = f"ref-{jid}"
        store.entries[jid] = msgspec.structs.replace(
            store.entries[jid],
            payload=msgspec.json.encode(p),
            lease_until_ms=1,
            heartbeat_at_ms=1,
        )
    bounded = await backend.requeue_stale_running(stale_after=timedelta(seconds=1), limit=1)
    assert bounded.requeued == 1
    assert len(bounded.requeued_task_ids) == 1
    requeued_rec = await backend.get_task(bounded.requeued_task_ids[0])
    assert requeued_rec is not None and requeued_rec.execution_ref is None


def test_create_sqlspec_queue_config_maintenance_coordination_and_native_uuid_id() -> None:
    """Verify create_sqlspec_queue_config forwards maintenance_coordination and handles native_uuid_id."""
    primary_cfg = _StubSQLSpecConfig()
    cfg = create_sqlspec_queue_config(
        sqlspec_config=primary_cfg,
        maintenance_coordination="table",
    )
    assert isinstance(cfg.queue_backend, SQLSpecBackendConfig)
    assert cfg.queue_backend.maintenance_coordination == "table"

    with pytest.raises(QueueConfigurationError, match="advisory_lock"):
        create_sqlspec_queue_config(
            sqlspec_config=primary_cfg,
            maintenance_coordination="advisory_lock",
        )

    if hasattr(SQLSpecBackendConfig, "native_uuid_id"):
        cfg_uuid = create_sqlspec_queue_config(sqlspec_config=primary_cfg, native_uuid_id=True)
        assert isinstance(cfg_uuid.queue_backend, SQLSpecBackendConfig)
        assert cast("Any", cfg_uuid.queue_backend).native_uuid_id is True
    else:
        with pytest.raises(TypeError, match="native_uuid_id"):
            create_sqlspec_queue_config(sqlspec_config=primary_cfg, native_uuid_id=True)


@pytest.mark.parametrize(
    ("worker_cfg", "expected_lease"),
    [
        (None, 99.0),
        (WorkerConfig(), 99.0),
        (WorkerConfig(stale_after=120.0), 120.0),
        (WorkerConfig(stale_after=10.0), 30.0),
        (WorkerConfig(heartbeat_interval=5.0, heartbeat_jitter_fraction=0.0, heartbeat_miss_threshold=1), 30.0),
        (WorkerConfig(heartbeat_interval=40.0, heartbeat_jitter_fraction=0.1, heartbeat_miss_threshold=2), 132.0),
    ],
)
def test_store_queue_backend_derives_lease_seconds_from_worker_config(
    worker_cfg: WorkerConfig | None,
    expected_lease: float,
) -> None:
    """StoreQueueBackend derives visibility lease seconds from WorkerConfig with a 30s floor."""
    store = InMemoryAsyncQueueStore()
    cfg = QueueConfig(worker=worker_cfg) if worker_cfg is not None else None
    backend = StoreQueueBackend(config=cfg, store=store)
    assert backend.lease_seconds == pytest.approx(expected_lease)


async def test_store_queue_backend_two_backends_sqlite_lease_refs_and_recovery(tmp_path: Path) -> None:
    """Verify two StoreQueueBackend instances sharing one SQLite store see persisted refs, 99s lease, and unified recovery."""
    db_path = str(tmp_path / "store_queue_two_backends.db")
    driver_a = AsyncSQLiteDriver(SQLiteConfig(database=db_path))
    driver_b = AsyncSQLiteDriver(SQLiteConfig(database=db_path))
    store_a = AsyncSQLiteQueueStore(driver_a)
    store_b = AsyncSQLiteQueueStore(driver_b)
    await store_a.ensure_schema()

    backend_a = StoreQueueBackend(config=QueueConfig(), store=store_a)
    backend_b = StoreQueueBackend(config=QueueConfig(), store=store_b)
    try:
        assert backend_a.lease_seconds == pytest.approx(99.0)

        long_task = await backend_a.enqueue("long.job", queue="default", max_retries=2)
        claimed_a = await backend_a.claim_task(long_task.id)
        assert claimed_a is not None
        claimed_entry = await store_b.get_entry(str(long_task.id))
        assert claimed_entry is not None
        now_ms = int(time.time() * 1000)
        assert claimed_entry.lease_until_ms >= now_ms + 90_000
        assert await store_b.reap_stale(now_ms=now_ms + 40_000) == 0
        assert await backend_b.claim_many(limit=5, queues=("default",)) == []
        assert await backend_a.complete_task(long_task.id) is not None

        ref_task = await backend_a.enqueue("ext.job", queue="ext", max_retries=2, execution_backend="cloud_run")
        set_rec = await backend_a.set_execution_ref(
            ref_task.id,
            "cloud_run",
            "exec-initial",
            execution_profile="gpu",
        )
        assert set_rec is not None and set_rec.execution_ref == "exec-initial"
        seen_by_b = await backend_b.get_task(ref_task.id)
        assert seen_by_b is not None
        assert seen_by_b.execution_ref == "exec-initial"
        assert seen_by_b.execution_profile == "gpu"

        claimed_ref = await backend_a.claim_task(ref_task.id, expected_execution_ref="exec-initial")
        assert claimed_ref is not None
        failed = await backend_a.fail_task(
            ref_task.id,
            error="transient",
            retry=True,
            expected_execution_ref="exec-initial",
            clear_execution_ref=True,
        )
        assert failed is not None and failed.execution_ref is None
        seen_cleared_by_b = await backend_b.get_task(ref_task.id)
        assert seen_cleared_by_b is not None
        assert seen_cleared_by_b.execution_ref is None
        assert seen_cleared_by_b.retry_count == 1

        stale_requeue = await backend_a.enqueue(
            "stale.requeue", queue="rec", max_retries=2, execution_backend="cloud_run"
        )
        assert await backend_a.set_execution_ref(stale_requeue.id, "cloud_run", "stale-ref-1") is not None
        assert await backend_a.claim_task(stale_requeue.id) is not None

        stale_exhausted = await backend_a.enqueue("stale.exhausted", queue="rec", max_retries=0)
        assert await backend_a.claim_task(stale_exhausted.id) is not None

        stale_no_requeue = await backend_a.enqueue(
            "stale.handler",
            queue="rec",
            max_retries=2,
            metadata={"requeue_on_stale": False},
        )
        assert await backend_a.claim_task(stale_no_requeue.id) is not None

        healthy_running = await backend_a.enqueue("healthy.running", queue="rec", max_retries=2)
        assert await backend_a.claim_task(healthy_running.id) is not None
        await backend_a.touch_heartbeats([HeartbeatTouch(task_id=healthy_running.id, expected_retry_count=0)])

        stale_hb_ms = int(time.time() * 1000) - 600_000
        await store_a.touch_heartbeats(
            [str(stale_requeue.id), str(stale_exhausted.id), str(stale_no_requeue.id)],
            heartbeat_at_ms=stale_hb_ms,
        )

        recovery = await backend_b.requeue_stale_running(stale_after=timedelta(seconds=60))
        assert recovery.requeued == 1
        assert recovery.requeued_task_ids == [stale_requeue.id]
        assert recovery.failed == 2
        assert set(recovery.failed_task_ids) == {stale_exhausted.id, stale_no_requeue.id}
        assert recovery.handler_needed == 1
        assert recovery.handler_needed_task_ids == [stale_no_requeue.id]

        reloaded_requeue_a = await backend_a.get_task(stale_requeue.id)
        reloaded_requeue_b = await backend_b.get_task(stale_requeue.id)
        assert reloaded_requeue_a is not None and reloaded_requeue_a.execution_ref is None
        assert reloaded_requeue_b is not None and reloaded_requeue_b.execution_ref is None
        assert reloaded_requeue_b.status == "pending"

        reloaded_healthy = await backend_b.get_task(healthy_running.id)
        assert reloaded_healthy is not None and reloaded_healthy.status == "running"
    finally:
        await backend_a.close()
        await backend_b.close()


async def test_store_queue_backend_external_dispatch_and_repair_methods_across_backends(tmp_path: Path) -> None:
    """Verify all execution-ref, external-dispatch, and repair-candidate methods persist across backends on SQLite."""
    db_path = str(tmp_path / "store_queue_external_dispatch.db")
    driver_a = AsyncSQLiteDriver(SQLiteConfig(database=db_path))
    driver_b = AsyncSQLiteDriver(SQLiteConfig(database=db_path))
    store_a = AsyncSQLiteQueueStore(driver_a)
    store_b = AsyncSQLiteQueueStore(driver_b)
    await store_a.ensure_schema()

    backend_a = StoreQueueBackend(store=store_a)
    backend_b = StoreQueueBackend(store=store_b)
    try:
        t1 = await backend_a.enqueue("dispatch.due", queue="ext", execution_backend="cloud_run")
        t2 = await backend_a.enqueue(
            "dispatch.future",
            queue="ext",
            execution_backend="cloud_run",
            scheduled_at=datetime.now(UTC) + timedelta(minutes=10),
        )
        t_expired = await backend_a.enqueue(
            "dispatch.expired",
            queue="ext",
            execution_backend="cloud_run",
            expires_at=datetime.now(UTC) - timedelta(seconds=5),
        )

        assert await backend_a.reserve_external_dispatch(t_expired.id, "cloud_run", "res-exp") is None
        expired_check = await backend_b.get_task(t_expired.id)
        assert expired_check is not None and expired_check.status == "expired"

        reserved = await backend_a.reserve_external_dispatch(
            t1.id, "cloud_run", "res-1", execution_profile="standard", expected_retry_count=0
        )
        assert reserved is not None and reserved.execution_ref == "res-1"
        assert await backend_b.reserve_external_dispatch(t1.id, "cloud_run", "res-2") is None

        released = await backend_b.release_external_dispatch(t1.id, "res-1", "cloud_run", execution_profile="standard")
        assert released is not None and released.execution_ref is None
        assert (await backend_a.get_task(t1.id)) is not None
        assert cast("QueuedTaskRecord", await backend_a.get_task(t1.id)).execution_ref is None

        reserved_again = await backend_a.reserve_external_dispatch(t1.id, "cloud_run", "res-3")
        assert reserved_again is not None
        assert await backend_b.finalize_external_dispatch(t1.id, "wrong-res", "cloud_run", "exec-1") is None
        finalized = await backend_b.finalize_external_dispatch(
            t1.id, "res-3", "cloud_run", "exec-1", execution_profile="large"
        )
        assert finalized is not None and finalized.execution_ref == "exec-1"
        assert finalized.execution_profile == "large"

        assert await backend_a.replace_execution_ref(t1.id, 0, "wrong-ref", "exec-2") is None
        rotated = await backend_a.replace_execution_ref(t1.id, 0, "exec-1", "exec-2")
        assert rotated is not None and rotated.execution_ref == "exec-2"

        cleared = await backend_b.clear_execution_ref(t1.id, 0, "exec-2")
        assert cleared is not None and cleared.execution_ref is None

        sched_res = await backend_a.reserve_scheduled_execution_ref(
            t2.id,
            "cloud_run",
            "sched-exec-1",
            expected_retry_count=0,
            expected_execution_ref=None,
        )
        assert sched_res is not None and sched_res.execution_ref == "sched-exec-1"
        assert (
            await backend_b.reserve_scheduled_execution_ref(
                t2.id,
                "cloud_run",
                "sched-exec-2",
                expected_retry_count=0,
                expected_execution_ref=None,
            )
            is None
        )

        with pytest.raises(QueueConfigurationError):
            await backend_a.list_dispatch_repair_candidates("cloud_run", limit=-1)

        empty_repair = await backend_a.list_dispatch_repair_candidates("cloud_run", limit=0)
        assert empty_repair.records == ()

        repair_page = await backend_a.list_dispatch_repair_candidates("cloud_run", limit=5)
        assert {rec.id for rec in repair_page.records} == {t1.id, t2.id}
        t2_after_repair = await backend_b.get_task(t2.id)
        assert t2_after_repair is not None and t2_after_repair.dispatch_checked_at is not None

        rebound = await backend_b.set_execution_backend(t2.id, "local", execution_profile=None)
        assert rebound is not None
        assert rebound.execution_backend == "local"
        assert rebound.execution_ref is None
        rebound_a = await backend_a.get_task(t2.id)
        assert rebound_a is not None
        assert rebound_a.execution_backend == "local"
        assert rebound_a.execution_ref is None
    finally:
        await backend_a.close()
        await backend_b.close()


async def test_store_queue_backend_uncapped_statistics_and_cancel_tasks() -> None:
    """Verify StoreQueueBackend.get_statistics and cancel_tasks operate past 1,000 entries."""
    store = InMemoryAsyncQueueStore()
    backend = StoreQueueBackend(store=store)
    requests = [TaskRequest(task_name="bulk.job", queue="bulk") for _ in range(1050)]
    await backend.enqueue_many(requests)
    await backend.enqueue("bulk.expired", queue="bulk", expires_at=datetime.now(UTC) - timedelta(seconds=5))
    await backend.expire_overdue()

    stats = await backend.get_statistics(queue="bulk")
    assert stats.pending == 1050
    assert stats.expired == 1
    assert stats.total == 1051

    cancelled = await backend.cancel_tasks(queue="bulk")
    assert cancelled == 1050
    stats_after = await backend.get_statistics(queue="bulk")
    assert stats_after.pending == 0
    assert stats_after.cancelled == 1050


async def test_store_queue_backend_warns_once_when_store_lacks_replace_payload(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a third-party AsyncQueueStore without replace_payload logs one warning and keeps references."""

    class _NoPayloadCasStore(AsyncQueueStore):
        def __init__(self) -> None:
            self._inner = InMemoryAsyncQueueStore()

        def __getattr__(self, name: str) -> Any:
            if name == "replace_payload":
                raise AttributeError(name)
            return getattr(self._inner, name)

        async def enqueue(self, entry: QueueEntry) -> str:
            return await self._inner.enqueue(entry)

        async def enqueue_many(self, entries: Sequence[QueueEntry]) -> list[str]:
            return await self._inner.enqueue_many(entries)

        async def claim(
            self, queues: Sequence[str], *, limit: int = 1, worker_id: str, lease_seconds: float = 30.0
        ) -> list[QueueEntry]:
            return await self._inner.claim(queues, limit=limit, worker_id=worker_id, lease_seconds=lease_seconds)

        async def ack(self, job_id: str, *, attempt: int, worker_id: str | None = None) -> bool:
            return await self._inner.ack(job_id, attempt=attempt, worker_id=worker_id)

        async def nack(
            self,
            job_id: str,
            *,
            attempt: int,
            error: str,
            retry_delay_s: float | None = None,
            worker_id: str | None = None,
        ) -> bool:
            return await self._inner.nack(
                job_id, attempt=attempt, error=error, retry_delay_s=retry_delay_s, worker_id=worker_id
            )

        async def cancel(self, job_id: str) -> bool:
            return await self._inner.cancel(job_id)

        async def heartbeat(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> int:
            return await self._inner.heartbeat(job_ids, worker_id=worker_id, lease_seconds=lease_seconds)

        async def reap_stale(self, *, lease_seconds: float = 300.0) -> int:
            return await self._inner.reap_stale(lease_seconds=lease_seconds)

        async def get_entry(self, job_id: str) -> QueueEntry | None:
            return await self._inner.get_entry(job_id)

        async def list_entries(
            self, queue: str | None = None, *, status: str | None = "ready", limit: int = 100
        ) -> list[QueueEntry]:
            return await self._inner.list_entries(queue, status=status, limit=limit)

        async def cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
            return await self._inner.cleanup_terminal(before_ms=before_ms, limit=limit)

        async def get_entry_by_key(self, key: str, *, queue: str | None = None) -> QueueEntry | None:
            return await self._inner.get_entry_by_key(key, queue=queue)

        async def reserve_identity(
            self, key: str, *, job_id: str, task_name: str, ttl_seconds: float | None = None
        ) -> QueueReservation | None:
            return await self._inner.reserve_identity(key, job_id=job_id, task_name=task_name, ttl_seconds=ttl_seconds)

        async def get_reservation(self, key: str) -> QueueReservation | None:
            return await self._inner.get_reservation(key)

        async def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
            return await self._inner.reset_identity(key, expected_job_id=expected_job_id)

        async def assign_worker(self, job_id: str, *, worker_id: str, attempt: int) -> bool:
            return await self._inner.assign_worker(job_id, worker_id=worker_id, attempt=attempt)

        async def touch_heartbeats(self, job_ids: Sequence[str], *, heartbeat_at_ms: int) -> int:
            return await self._inner.touch_heartbeats(job_ids, heartbeat_at_ms=heartbeat_at_ms)

        async def null_heartbeats(self, job_ids: Sequence[str]) -> int:
            return await self._inner.null_heartbeats(job_ids)

        async def interrupt_task(self, job_id: str, *, error: str | None = None) -> bool:
            return await self._inner.interrupt_task(job_id, error=error)

        async def expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int:
            return await self._inner.expire_overdue(now_ms=now_ms, limit=limit)

        async def next_due_delay(self, queues: Sequence[str]) -> float | None:
            return await self._inner.next_due_delay(queues)

        async def promote_scheduled(self, *, limit: int = 100) -> int:
            return await self._inner.promote_scheduled(limit=limit)

        async def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
            return await self._inner.reserve_unique_key(key, ttl_seconds=ttl_seconds)

        async def release_unique_key(self, key: str) -> bool:
            return await self._inner.release_unique_key(key)

        async def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
            return await self._inner.acquire_lease(lease_key, owner_id=owner_id, ttl_seconds=ttl_seconds)

        async def release_lease(self, lease_key: str, *, owner_id: str) -> bool:
            return await self._inner.release_lease(lease_key, owner_id=owner_id)

        async def ensure_schema(self) -> None:
            await self._inner.ensure_schema()

        async def aclose(self) -> None:
            await self._inner.aclose()

    store = _NoPayloadCasStore()
    assert not isinstance(store, AsyncQueuePayloadCapable)
    backend = StoreQueueBackend(store=store)
    rec = await backend.enqueue("third.party", queue="q", max_retries=2)
    payload = msgspec.json.decode(store._inner.entries[str(rec.id)].payload)
    payload["execution_ref"] = "kept-ref"
    store._inner.entries[str(rec.id)] = msgspec.structs.replace(
        store._inner.entries[str(rec.id)],
        payload=msgspec.json.encode(payload),
    )
    claimed = await backend.claim_many(limit=1, queues=("q",))
    assert [item.id for item in claimed] == [rec.id]

    with caplog.at_level(logging.WARNING, logger="vertebra.extensions.litestar.queues.backend"):
        assert await backend.set_execution_ref(rec.id, "cloud_run", "new-ref") is None
        failed = await backend.fail_task(rec.id, error="retry", retry=True, clear_execution_ref=True)
        assert failed is not None and failed.execution_ref == "kept-ref"

    warnings = [record.message for record in caplog.records if "replace_payload" in record.message]
    assert len(warnings) == 1


async def test_store_queue_backend_touch_heartbeats_fences_across_instances_and_reused_workers(tmp_path: Path) -> None:
    """touch_heartbeats enforces expected_retry_count on cache misses and reused worker IDs across instances."""
    db_path = tmp_path / "hb_fence.db"
    driver = AsyncSQLiteDriver(SQLiteConfig(database=str(db_path)))
    store = AsyncSQLiteQueueStore(driver)
    await store.ensure_schema()
    backend_a = StoreQueueBackend(store=store)
    backend_b = StoreQueueBackend(store=store)
    try:
        rec = await backend_a.enqueue("fence.job", queue="q", max_retries=3)
        claimed_a = await backend_a.claim_many(limit=1, queues=("q",))
        assert [item.id for item in claimed_a] == [rec.id]
        assert await store.assign_worker(str(rec.id), worker_id="worker-shared", attempt=1) is True
        backend_a._claimed_state[str(rec.id)] = ("worker-shared", 1, int(time.time() * 1000) + 60_000)

        cross_ok = await backend_b.touch_heartbeats(
            [HeartbeatTouch(task_id=rec.id, expected_retry_count=0)],
            worker_id=None,
        )
        assert cross_ok.touched_task_ids == {rec.id}
        assert cross_ok.missed_task_ids == set()

        failed = await backend_a.fail_task(rec.id, error="retry-1", retry=True)
        assert failed is not None and failed.retry_count == 1
        claimed_b = await backend_b.claim_many(limit=1, queues=("q",))
        assert [item.id for item in claimed_b] == [rec.id]
        assert await store.assign_worker(str(rec.id), worker_id="worker-shared", attempt=2) is True

        stale_cross = await backend_b.touch_heartbeats(
            [HeartbeatTouch(task_id=rec.id, expected_retry_count=0)],
            worker_id="worker-shared",
        )
        assert stale_cross.touched_task_ids == set()
        assert stale_cross.missed_task_ids == {rec.id}

        backend_a._claimed_state[str(rec.id)] = ("worker-shared", 1, int(time.time() * 1000) + 60_000)
        stale_reused = await backend_a.touch_heartbeats(
            [HeartbeatTouch(task_id=rec.id, expected_retry_count=0)],
            worker_id="worker-shared",
        )
        assert stale_reused.touched_task_ids == set()
        assert stale_reused.missed_task_ids == {rec.id}

        current_ok = await backend_b.touch_heartbeats(
            [HeartbeatTouch(task_id=rec.id, expected_retry_count=1)],
            worker_id="worker-shared",
        )
        assert current_ok.touched_task_ids == {rec.id}
    finally:
        await backend_a.close()
        await backend_b.close()
        await driver.close()


async def test_store_queue_backend_external_dispatch_rejects_concurrent_local_claim(tmp_path: Path) -> None:
    """replace_payload status_scope='unclaimed' blocks reserving a job claimed between read and CAS."""
    db_path = tmp_path / "cas_race.db"
    driver = AsyncSQLiteDriver(SQLiteConfig(database=str(db_path)))
    store = AsyncSQLiteQueueStore(driver)
    await store.ensure_schema()
    backend_local = StoreQueueBackend(store=store)
    backend_ext = StoreQueueBackend(store=store)
    try:
        rec = await backend_ext.enqueue("race.job", queue="q", max_retries=2)
        entry = await store.get_entry(str(rec.id))
        assert entry is not None

        claimed = await backend_local.claim_many(limit=1, queues=("q",))
        assert [item.id for item in claimed] == [rec.id]

        assert (
            await store.replace_payload(
                str(rec.id),
                attempt=entry.attempt,
                expected=entry.payload,
                payload=entry.payload + b" ",
                status_scope="unclaimed",
            )
            is False
        )
        assert (
            await store.replace_payload(
                str(rec.id),
                attempt=entry.attempt,
                expected=entry.payload,
                payload=entry.payload + b" ",
                status_scope="claimed",
            )
            is True
        )
    finally:
        await backend_local.close()
        await backend_ext.close()
        await driver.close()


async def test_store_queue_backend_expire_overdue_avoids_n_plus_one_and_1000_cap(tmp_path: Path) -> None:
    """StoreQueueBackend.expire_overdue expires >1000 overdue jobs without N+1 get_entry round-trips."""
    db_path = tmp_path / "expire_bulk.db"
    driver = AsyncSQLiteDriver(SQLiteConfig(database=str(db_path)))
    store = AsyncSQLiteQueueStore(driver)
    await store.ensure_schema()

    get_entry_calls = 0
    real_get_entry = store.get_entry

    async def _counting_get_entry(job_id: str) -> Any:
        nonlocal get_entry_calls
        get_entry_calls += 1
        return await real_get_entry(job_id)

    cast("Any", store).get_entry = _counting_get_entry
    backend = StoreQueueBackend(store=store)
    try:
        past_ms = int(time.time() * 1000) - 5_000
        entries = [
            QueueEntry(
                job_id=str(uuid4()),
                queue="bulk",
                task_name="bulk.job",
                payload=encode_json_bytes({"task_name": "bulk.job"}),
                expires_at_ms=past_ms,
            )
            for _ in range(1050)
        ]
        await store.enqueue_many(entries)
        get_entry_calls = 0
        expired = await backend.expire_overdue(limit=None)
        assert len(expired) == 1050
        assert get_entry_calls == 0
    finally:
        await backend.close()
        await driver.close()


async def test_store_queue_backend_claim_many_filters_execution_backend() -> None:
    """claim_many honors execution_backend on both claim_job stores and release-only stores."""
    store = InMemoryAsyncQueueStore()
    backend = StoreQueueBackend(store=store)
    local_rec = await backend.enqueue("local.job", queue="q", execution_backend="local")
    ext_rec = await backend.enqueue("ext.job", queue="q", execution_backend="cloud_run")

    claimed_ext = await backend.claim_many(limit=5, queues=("q",), execution_backend="cloud_run")
    assert [item.id for item in claimed_ext] == [ext_rec.id]
    assert await store.get_entry_status(str(local_rec.id)) == "ready"

    release_store = _ClaimOnlyQueueStore()
    release_backend = StoreQueueBackend(store=cast("Any", release_store))
    r_local = await release_backend.enqueue("local.job", queue="q", execution_backend="local")
    r_ext = await release_backend.enqueue("ext.job", queue="q", execution_backend="cloud_run")
    claimed_release_ext = await release_backend.claim_many(limit=5, queues=("q",), execution_backend="cloud_run")
    assert [item.id for item in claimed_release_ext] == [r_ext.id]
    assert await release_store.get_entry_status(str(r_local.id)) == "ready"


async def test_store_queue_backend_claim_task_shields_remaining_releases_on_cancel() -> None:
    """Cancelling claim_task during fallback release still releases all unrelated claimed entries."""
    store = _ClaimOnlyQueueStore()
    released: list[str] = []
    started = asyncio.Event()
    original_release = store.release

    async def _slow_release(job_id: str, *, attempt: int, worker_id: str | None = None) -> bool:
        if not started.is_set():
            started.set()
            await asyncio.sleep(0.05)
        released.append(job_id)
        return await original_release(job_id, attempt=attempt, worker_id=worker_id)

    cast("Any", store).release = _slow_release
    backend = StoreQueueBackend(store=cast("Any", store))
    first_id, second_id, target_id = uuid4(), uuid4(), uuid4()
    for uid in (first_id, second_id, target_id):
        await store.enqueue(QueueEntry(job_id=str(uid), queue="default", task_name="t", payload=b"{}", max_attempts=2))

    task = asyncio.create_task(backend.claim_task(target_id))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert set(released) == {str(first_id), str(second_id)}
    assert await store.get_entry_status(str(first_id)) == "ready"
    assert await store.get_entry_status(str(second_id)) == "ready"


async def test_store_queue_backend_get_statistics_fallback_and_bounded_claimed_state() -> None:
    """get_statistics falls back to concurrent bucket reads and _remember_claim stays bounded."""

    class _NoStatsStore:
        def __init__(self, inner: InMemoryAsyncQueueStore) -> None:
            self._inner = inner

        def __getattr__(self, name: str) -> Any:
            if name == "get_statistics":
                raise AttributeError(name)
            return getattr(self._inner, name)

    inner = InMemoryAsyncQueueStore()
    backend = StoreQueueBackend(store=cast("Any", _NoStatsStore(inner)))
    await backend.enqueue("a", queue="q")
    await backend.enqueue("b", queue="q", scheduled_at=datetime.now(UTC) + timedelta(minutes=5))
    stats = await backend.get_statistics(queue="q")
    assert stats.pending == 1
    assert stats.scheduled == 1

    future_ms = int(time.time() * 1000) + 60_000
    for idx in range(4150):
        backend._remember_claim(f"job-{idx}", "w", 1, future_ms)
    assert len(backend._claimed_state) == 4096
    assert "job-0" not in backend._claimed_state
    assert "job-4149" in backend._claimed_state


async def test_store_queue_backend_wait_for_wakeups_reuses_iterator_and_logs_close_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """wait_for_wakeups reuses one listen() iterator across timeouts and logs close errors at DEBUG."""
    listen_calls = 0
    closed = 0
    signal = asyncio.Event()

    class _FakeNotify:
        async def subscribe(self, channels: Sequence[str]) -> None:
            _ = channels

        def listen(self) -> AsyncGenerator[str, None]:
            nonlocal listen_calls
            listen_calls += 1

            async def _gen() -> AsyncGenerator[str, None]:
                nonlocal closed
                try:
                    await signal.wait()
                    yield "wake"
                    await asyncio.Event().wait()
                finally:
                    closed += 1
                    raise RuntimeError("close boom")

            return _gen()

    backend = StoreQueueBackend(store=InMemoryAsyncQueueStore(), notification_source=cast("Any", _FakeNotify()))
    assert await backend.wait_for_wakeups(timeout=0.01) is False
    signal.set()
    assert await backend.wait_for_wakeups(timeout=0.2) is True
    assert listen_calls == 1

    with caplog.at_level(logging.DEBUG, logger="vertebra.extensions.litestar.queues.backend"):
        await backend.close()
    assert closed == 1
    assert any("Failed to close queue wakeup notification iterator" in rec.message for rec in caplog.records)


def test_di_task_dependency_provider_caches_bindings(monkeypatch: pytest.MonkeyPatch) -> None:
    """DITaskDependencyProvider caches task dependency bindings via WeakIdentityCache."""
    calls = 0
    real_inspect: Any = queues_di_mod.__dict__["inspect_callable_bindings"]

    def _counting_inspect(fn: Any, *, di_plugins: Sequence[Any] = ()) -> Any:
        nonlocal calls
        calls += 1
        return real_inspect(fn, di_plugins=di_plugins)

    monkeypatch.setattr(queues_di_mod, "inspect_callable_bindings", _counting_inspect)

    def _sample_task(cfg: NamedDependency[_QueueTestConfigService]) -> None:
        _ = cfg

    registry = DIRegistry("cache-test", [Provider.value(_QueueTestConfigService("cached"), key="cfg")])
    provider = DITaskDependencyProvider(registry)
    task_obj = _TaskStub(fn=_sample_task, name="sample")
    assert provider.dependency_parameter_names(task_obj) == frozenset({"cfg"})
    assert provider.dependency_parameter_names(task_obj) == frozenset({"cfg"})
    assert calls == 1
