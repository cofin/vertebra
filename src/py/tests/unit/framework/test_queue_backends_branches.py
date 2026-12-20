"""Branch coverage for memory, SQL base, RESP, SQLite, DuckDB, and SHM queue backends."""

from __future__ import annotations

import time
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Any, cast

import msgspec
import pytest

import vertebra.framework.queues.backends.core as queue_core_mod
from tests._support.broker import FakeRedisStreamClient
from vertebra._vertebra import DatabaseError
from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, SyncDuckDBDriver
from vertebra.db.adapters.duckdb.config import DuckDBConfig
from vertebra.db.adapters.duckdb.queue import AsyncDuckDBQueueStore, SyncDuckDBQueueStore
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SyncSQLiteDriver
from vertebra.db.adapters.sqlite.config import SQLiteConfig
from vertebra.db.adapters.sqlite.queue import AsyncSQLiteQueueStore, SyncSQLiteQueueStore
from vertebra.db.driver.capabilities import QueueEntry, QueueHeartbeatResult
from vertebra.framework.queues.backends.duckdb import DuckDBQueueBackend
from vertebra.framework.queues.backends.memory import MemoryQueueBackend
from vertebra.framework.queues.backends.redis import RedisQueueBackend
from vertebra.framework.queues.backends.sql import (
    _SqlQueueBackendBase,
    decode_entry_envelope,
    decode_queue_result,
    envelope_to_queue_entry,
    error_type_and_message,
    pop_dead_letter_entry,
    unpack_queue_settings,
)
from vertebra.framework.queues.backends.sqlite import (
    SQLiteQueueBackend,
    _resolve_sqlite_config,
    _serialize_result,
)
from vertebra.framework.queues.base import (
    QueueBackendSettings,
    QueueConfig,
    TaskEnvelope,
    TaskRecord,
    TaskResultRecord,
)
from vertebra.typing import ImproperConfigurationError


def _make_envelope(
    *,
    task_id: str | None = None,
    task_name: str = "demo.work",
    lane: Any = "io",
    priority: int = 0,
    max_retries: int = 2,
    scheduled_at: float | None = None,
    expires_at: float | None = None,
    idempotency_key: str | None = None,
    queue: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> TaskEnvelope:
    """Create a TaskEnvelope with deterministic defaults for branch testing."""
    return TaskEnvelope(
        task_id=task_id or uuid.uuid4().hex,
        task_name=task_name,
        lane=lane,
        args=(1,),
        kwargs={"k": "v"},
        attempt=1,
        max_retries=max_retries,
        enqueued_at=time.time(),
        scheduled_at=scheduled_at,
        expires_at=expires_at,
        idempotency_key=idempotency_key,
        queue=queue,
        priority=priority,
        metadata=metadata or {},
    )


class _DummySqlBackend(_SqlQueueBackendBase[Any, Any]):
    """Concrete _SqlQueueBackendBase subclass for exercising fallback store seams."""

    def __init__(self, *, store: Any = None, sync_store: Any = None, config: QueueConfig | None = None) -> None:
        self._init_base(config or QueueConfig(poll_interval_seconds=0.001, visibility_timeout_seconds=10.0))
        self._claim_id = "worker-test"
        self._store = store
        self._sync_store = sync_store
        self._owns_store = store is not None
        self._owns_sync_store = sync_store is not None


class _MinimalFallbackSqlStore:
    """Minimal AsyncQueueStore exercising fallback paths in _SqlQueueBackendBase."""

    def __init__(
        self,
        *,
        heartbeat_return: int | None = None,
        with_pop_dlq: bool = False,
        with_cancel: bool = False,
        with_cleanup: bool = False,
    ) -> None:
        self.entries: dict[str, QueueEntry] = {}
        self.dlq_entries: list[QueueEntry] = []
        self.released_unique: list[str] = []
        self.reservations: dict[str, str] = {}
        self.claim_calls = 0
        self.closed = False
        self._heartbeat_return = heartbeat_return
        if with_pop_dlq:
            self.pop_dead_letter = self._pop_dlq
        if with_cancel:
            self.cancel = self._cancel
        if with_cleanup:
            self.cleanup_terminal = self._cleanup_terminal
        if heartbeat_return is not None:
            self.heartbeat = self._heartbeat

    async def enqueue(self, entry: QueueEntry) -> str:
        """Store entry by job_id."""
        self.entries[entry.job_id] = entry
        return entry.job_id

    async def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str = "",
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        """Return empty on first call to exercise timeout retry poll, then return entries."""
        _ = (queues, worker_id, lease_seconds)
        self.claim_calls += 1
        if self.claim_calls == 1:
            return []
        return list(self.entries.values())[:limit]

    async def ack(self, job_id: str, *, attempt: int, worker_id: str = "") -> bool:
        """Acknowledge entry if present."""
        _ = (attempt, worker_id)
        return self.entries.pop(job_id, None) is not None

    async def nack(
        self,
        job_id: str,
        *,
        attempt: int,
        error: str,
        retry_delay_s: float | None = None,
        worker_id: str = "",
    ) -> bool:
        """Return False for missing job_id and True for existing jobs."""
        _ = (attempt, error, retry_delay_s, worker_id)
        return job_id in self.entries

    async def promote_scheduled(self, *, limit: int = 100) -> int:
        """Return zero promoted entries."""
        _ = limit
        return 0

    async def list_entries(self, queue: str, *, status: str | None = None, limit: int = 100) -> list[QueueEntry]:
        """Return dead-letter or active entries for queue."""
        if status == "dead_letter":
            return [e for e in self.dlq_entries if e.queue == queue][:limit]
        return [e for e in self.entries.values() if e.queue == queue][:limit]

    async def get_entry(self, job_id: str) -> QueueEntry | None:
        """Return entry from active or DLQ storage."""
        if job_id in self.entries:
            return self.entries[job_id]
        for entry in self.dlq_entries:
            if entry.job_id == job_id:
                return entry
        return None

    async def release_unique_key(self, key: str) -> bool:
        """Record released unique key."""
        self.released_unique.append(key)
        return True

    async def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Grant lease only for owner-1."""
        _ = (lease_key, ttl_seconds)
        return owner_id == "owner-1"

    async def reserve_identity(
        self, key: str, *, job_id: str, task_name: str = "", ttl_seconds: float | None = None
    ) -> str | None:
        """Reserve identity key when unused."""
        _ = (task_name, ttl_seconds)
        if key in self.reservations:
            return self.reservations[key]
        self.reservations[key] = job_id
        return None

    async def get_reservation(self, key: str) -> str | None:
        """Return existing reservation owner."""
        return self.reservations.get(key)

    async def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        """Reset identity if owner matches."""
        cur = self.reservations.get(key)
        if cur is None or (expected_job_id is not None and cur != expected_job_id):
            return False
        del self.reservations[key]
        return True

    async def aclose(self) -> None:
        """Mark store closed."""
        self.closed = True

    def _heartbeat(self, task_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> int:
        _ = (task_ids, worker_id, lease_seconds)
        assert self._heartbeat_return is not None
        return self._heartbeat_return

    def _pop_dlq(self, job_id: str) -> QueueEntry | None:
        for idx, entry in enumerate(self.dlq_entries):
            if entry.job_id == job_id:
                return self.dlq_entries.pop(idx)
        return None

    def _cancel(self, job_id: str) -> bool:
        return self.entries.pop(job_id, None) is not None

    def _cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        _ = (before_ms, limit)
        return 3


class _FakeSyncRespClient:
    """Minimal SyncRESPStreamClient double for RESPStreamQueueBackend sync methods."""

    def __init__(self) -> None:
        self.streams: list[tuple[str, dict[str, Any]]] = []
        self.zsets: list[tuple[str, dict[str, float]]] = []
        self.kv: dict[str, str] = {}
        self.closed = False

    def xadd(
        self,
        stream: str,
        fields: dict[str, Any],
        id: str = "*",
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> str:
        """Append entry and return synthetic stream ID."""
        _ = (id, maxlen, approximate)
        self.streams.append((stream, dict(fields)))
        return f"1-{len(self.streams)}"

    def zadd(self, key: str, mapping: dict[str, float]) -> int:
        """Record scheduled ZSET entry."""
        self.zsets.append((key, dict(mapping)))
        return len(mapping)

    def set(self, key: str, value: str, nx: bool = False, px: int | None = None) -> bool:
        """Store KV entry."""
        _ = (nx, px)
        self.kv[key] = value
        return True

    def get(self, key: str) -> str | None:
        """Fetch KV entry."""
        return self.kv.get(key)

    def publish(self, channel: str, message: Any) -> int:
        """Record publish."""
        _ = (channel, message)
        return 1

    def close(self) -> None:
        """Mark closed."""
        self.closed = True


class _FailingNotifier:
    """Notification double raising DatabaseError to exercise warning fallback branches."""

    def publish(self, channel: str, payload: str) -> Any:
        """Raise DatabaseError on publish."""
        _ = (channel, payload)
        raise DatabaseError("notify unavailable")


class _FailingAsyncNotifier:
    """Async notification double raising DatabaseError to exercise warning fallback branches."""

    async def publish(self, channel: str, payload: str) -> None:
        """Raise DatabaseError on async publish."""
        _ = (channel, payload)
        raise DatabaseError("async notify unavailable")


async def test_memory_queue_backend_priority_expiry_heartbeat_cancel_dlq_and_purge() -> None:
    """MemoryQueueBackend exercises priority ordering, expiry, lease reclaim, cancel, DLQ replay, and purge."""
    backend = MemoryQueueBackend(QueueConfig(visibility_timeout_seconds=0.05))
    now = time.time()

    low = _make_envelope(task_id="t-low", priority=1, queue="q1", idempotency_key="idem-1")
    high = _make_envelope(task_id="t-high", priority=10, queue="q1")
    mid = _make_envelope(task_id="t-mid", priority=5, queue="q1")
    assert backend.enqueue_sync(low).task_id == "t-low"
    assert backend.enqueue_sync(_make_envelope(task_id="t-dup", idempotency_key="idem-1")).task_id == "t-low"
    await backend.enqueue(high)
    await backend.enqueue(mid)

    expired_ready = _make_envelope(task_id="t-exp-ready", priority=20, expires_at=now - 5.0, queue="q1")
    expired_sched = _make_envelope(task_id="t-exp-sched", scheduled_at=now + 100.0, expires_at=now - 5.0, queue="q1")
    due_expired_sched = _make_envelope(task_id="t-due-exp", scheduled_at=now - 1.0, expires_at=now - 0.5, queue="q1")
    future_sched = _make_envelope(task_id="t-future", scheduled_at=now + 60.0, queue="q2")
    await backend.enqueue(expired_ready)
    await backend.enqueue(expired_sched)
    backend._scheduled.append(due_expired_sched)
    await backend.enqueue(future_sched)

    claimed = await backend.dequeue(["io"], batch_size=3)
    assert [e.task_id for e in claimed] == ["t-high", "t-mid", "t-low"]
    exp_rec = await backend.get_task("t-exp-ready")
    assert exp_rec is not None and exp_rec.status == "expired"

    assert await backend.request_cancel("t-high") is True
    assert await backend.request_cancel("missing-id") is False
    hb_env = await backend.heartbeat(claimed[0], lease_seconds=5.0)
    assert hb_env.touched_job_ids == frozenset({"t-high"})
    assert hb_env.cancel_requested_job_ids == frozenset({"t-high"})
    hb_miss = await backend.heartbeat(_make_envelope(task_id="not-in-flight"))
    assert hb_miss.missed_job_ids == frozenset({"not-in-flight"})
    hb_seq = await backend.heartbeat(["t-high", "", "ghost"])
    assert hb_seq.touched_job_ids == frozenset({"t-high"})
    assert hb_seq.missed_job_ids == frozenset({"ghost"})

    assert await backend.release(_make_envelope(task_id="no-handle")) is False
    assert await backend.release(claimed[1], delay_seconds=30.0) is True
    assert await backend.release(claimed[2]) is True

    reclaimed_low = await backend.dequeue(["io"], batch_size=1)
    assert reclaimed_low[0].task_id == "t-low"
    dlq_entry = await backend.nack(reclaimed_low[0], error="fatal", send_to_dlq=True)
    assert dlq_entry is not None
    assert dlq_entry.error_type == "TaskExecutionError"
    assert len(await backend.list_dlq(limit=10)) == 1

    replayed = await backend.replay_dlq("t-low")
    assert replayed is not None and replayed.attempt == 1
    assert await backend.replay_dlq("missing-dlq") is None

    assert await backend.cancel_task("t-low") is True
    assert await backend.cancel_task("t-future") is True
    assert await backend.cancel_task("t-high", include_running=False) is False
    assert await backend.cancel_task("t-high", include_running=True) is True
    assert await backend.cancel_task("unknown") is False

    retried = await backend.retry_task("t-low")
    assert retried is not None and retried.attempt == 1
    assert await backend.retry_task("unknown") is None

    await backend.astore_result(TaskResultRecord(task_id="t-high", status="completed", result={"ok": True}))
    res = await backend.aget_result("t-high")
    assert res is not None and res.result == {"ok": True}

    tasks_filtered, total = await backend.list_tasks(
        status="ready", queue="q1", lane="io", task_name="demo.work", key="idem-1"
    )
    assert total == 1 and tasks_filtered[0].task_id == "t-low"
    stats = await backend.get_statistics(queue="q1")
    assert stats["total"] >= 1

    assert await backend.reserve_identity("id-1", "t-1", ttl_seconds=0.001) is True
    assert await backend.reserve_identity("id-1", "t-1", ttl_seconds=10.0) is True
    assert await backend.reserve_identity("id-1", "t-2", ttl_seconds=10.0) is False
    assert await backend.has_identity("id-1") is True
    assert await backend.reset_identity("id-1", expected_task_id="wrong") is False
    assert await backend.reset_identity("id-1", expected_task_id="t-1") is True
    assert await backend.has_identity("id-1") is False

    lease = await backend.acquire_lease("cron:1", "w1", 10.0, slot="s1")
    assert lease is not None
    assert await backend.acquire_lease("cron:1", "w2", 10.0) is None
    assert await backend.renew_lease("cron:1", "w2", 10.0) is None
    renewed = await backend.renew_lease("cron:1", "w1", 20.0)
    assert renewed is not None and renewed.last_slot == "s1"

    assert await backend.purge_terminal(limit=2) == 2
    await backend.on_drain()
    await backend.close()


async def test_sql_base_helpers_and_fallback_branches() -> None:
    """sql.py helpers and _SqlQueueBackendBase cover corrupt decode, fallback heartbeat/cancel/purge/retry."""
    env = _make_envelope(task_id="sql-1", idempotency_key="k1", queue="orders", metadata={"a": 1})
    entry = envelope_to_queue_entry(env)
    assert entry.headers["idempotency_key"] == "k1"
    assert entry.headers["queue"] == "orders"

    decoded = decode_entry_envelope(entry, receipt_handle="r1", attempt_override=2)
    assert decoded.receipt_handle == "r1" and decoded.attempt == 2

    corrupt = QueueEntry(job_id="bad-1", queue="io", task_name="t", payload=b"{broken-json")
    with pytest.raises(msgspec.DecodeError, match="Failed to decode queue payload for job 'bad-1'"):
        decode_entry_envelope(corrupt)

    assert decode_queue_result(b'{"x": 1}') == {"x": 1}
    assert decode_queue_result(b"\xff\xfe") == b"\xff\xfe"
    assert decode_queue_result(42) == 42
    assert error_type_and_message(ValueError("bad")) == ("ValueError", "bad")
    assert error_type_and_message("oops") == ("TaskExecutionError", "oops")

    settings = QueueBackendSettings(kind="sqlite", store="S", sync_store="SS", driver="D", sync_driver="SD")
    assert unpack_queue_settings(settings, None, None, None, None) == ("S", "SS", "D", "SD")

    unconfigured = _DummySqlBackend(store=None, sync_store=None)
    with pytest.raises(ImproperConfigurationError, match="Synchronous enqueue requires"):
        unconfigured.enqueue_sync(env)
    with pytest.raises(ImproperConfigurationError, match="Asynchronous queue operations require"):
        await unconfigured.enqueue(env)

    store = _MinimalFallbackSqlStore(heartbeat_return=1, with_pop_dlq=True, with_cancel=True, with_cleanup=True)
    backend = _DummySqlBackend(store=store)
    await backend.enqueue(env)
    claimed = await backend.dequeue(["io"], batch_size=1, timeout_seconds=0.01)
    assert len(claimed) == 1 and store.claim_calls == 2

    hb_partial = await backend.heartbeat(["sql-1", "sql-2"])
    assert hb_partial.touched_job_ids == frozenset({"sql-1"})
    assert hb_partial.missed_job_ids == frozenset({"sql-2"})
    assert await backend.heartbeat([]) == QueueHeartbeatResult()

    no_hb_backend = _DummySqlBackend(store=_MinimalFallbackSqlStore(heartbeat_return=None))
    assert (await no_hb_backend.heartbeat(["a"])).missed_job_ids == frozenset({"a"})

    zero_hb_backend = _DummySqlBackend(store=_MinimalFallbackSqlStore(heartbeat_return=0))
    assert (await zero_hb_backend.heartbeat(["a"])).missed_job_ids == frozenset({"a"})

    assert await backend.release(env) is False
    assert await backend.nack(_make_envelope(task_id="missing"), error="e", send_to_dlq=True) is None
    assert await backend.nack(env, error=RuntimeError("retryable"), delay_seconds=2.0) is None

    dlq_env = _make_envelope(task_id="dlq-1", idempotency_key="idem-dlq", lane="io")
    dlq_entry_1 = msgspec.structs.replace(
        envelope_to_queue_entry(dlq_env), error="ValueError: bad", completed_at_ms=1000
    )
    dlq_entry_2 = msgspec.structs.replace(
        envelope_to_queue_entry(_make_envelope(task_id="dlq-2", lane="io")), error="bare error"
    )
    dlq_entry_3 = msgspec.structs.replace(
        envelope_to_queue_entry(_make_envelope(task_id="dlq-3", lane="io")), error=None
    )
    store.dlq_entries.extend([dlq_entry_1, dlq_entry_2, dlq_entry_3])

    dlq_list = await backend.list_dlq(limit=3)
    assert [(d.error_type, d.error_message) for d in dlq_list] == [
        ("ValueError", "bad"),
        ("DeadLetterError", "bare error"),
        ("DeadLetterError", "Job exceeded max retries"),
    ]
    popped = await pop_dead_letter_entry(cast("Any", store), "dlq-1")
    assert popped is not None and popped.job_id == "dlq-1"
    store.dlq_entries.append(dlq_entry_1)
    replayed = await backend.replay_dlq("dlq-1")
    assert replayed is not None and store.released_unique == ["idem-dlq"]
    assert await backend.replay_dlq("absent") is None

    assert await backend.get_task("sql-1") is not None
    assert await backend.get_task("absent") is None
    recs, total = await backend.list_tasks(queue="orders", task_name="demo.work", key="k1")
    assert total == 1 and isinstance(recs[0], TaskRecord)
    stats = await backend.get_statistics(queue="orders")
    assert stats["total"] == 1

    assert await backend.cancel_task("sql-1") is True
    assert await backend.cancel_task("absent", include_running=True) is False
    assert await backend.purge_terminal(older_than_seconds=10.0, limit=5) == 3

    assert await backend.acquire_lease("l1", "owner-1", 5.0) is not None
    assert await backend.acquire_lease("l1", "owner-2", 5.0) is None
    assert await backend.reserve_identity("rk", "t1") is True
    assert await backend.has_identity("rk") is True
    assert await backend.reset_identity("rk", expected_task_id="t1") is True
    await backend.on_drain()
    await backend.close()
    assert store.closed is True


async def test_resp_stream_queue_backend_branches() -> None:
    """RESPStreamQueueBackend covers sync/async enqueue, notification failures, heartbeat, cancel, release, nack, and DLQ."""
    fake_async = FakeRedisStreamClient()
    fake_sync = _FakeSyncRespClient()
    backend = RedisQueueBackend(
        QueueConfig(visibility_timeout_seconds=1.0),
        client=cast("Any", fake_async),
        sync_client=cast("Any", fake_sync),
        notification_source=cast("Any", _FailingAsyncNotifier()),
        sync_notification_source=cast("Any", _FailingNotifier()),
    )

    now = time.time()
    sync_env = _make_envelope(task_id="resp-sync", lane="io")
    assert backend.enqueue_sync(sync_env).receipt_handle is not None
    sched_sync = _make_envelope(task_id="resp-sched-sync", scheduled_at=now + 60.0)
    assert backend.enqueue_sync(sched_sync).receipt_handle is None
    assert len(fake_sync.zsets) == 1

    backend.store_result(TaskResultRecord(task_id="resp-sync", status="completed", result={"ok": 1}), ttl_seconds=None)
    assert backend.get_result("resp-sync") is not None
    assert backend.get_result("missing") is None
    await backend.astore_result(TaskResultRecord(task_id="resp-async", status="completed", result=42))
    assert (await backend.aget_result("resp-async")) is not None
    assert await backend.aget_result("missing") is None

    env = _make_envelope(task_id="resp-1", lane="io", max_retries=2)
    await backend.enqueue(env)
    claimed = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1 and claimed[0].task_id == "resp-1"

    with pytest.raises(ImproperConfigurationError, match="lease_seconds must be > 0"):
        await backend.heartbeat(claimed[0], lease_seconds=0.0)
    assert await backend.heartbeat([]) == QueueHeartbeatResult()

    assert await backend.request_cancel("") is False
    assert await backend.request_cancel("missing-task") is False
    assert await backend.request_cancel("resp-1") is True
    hb = await backend.heartbeat(claimed[0], lease_seconds=5.0)
    assert hb.touched_job_ids == frozenset({"resp-1"})
    assert hb.cancel_requested_job_ids == frozenset({"resp-1"})

    assert await backend.release(_make_envelope(task_id="no-handle")) is False
    assert await backend.release(claimed[0], delay_seconds=0.0) is True

    claimed_again = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed_again) == 1
    assert await backend.nack(claimed_again[0], error="retry-err", delay_seconds=0.0) is None
    promoted = await backend.promote_scheduled(now=time.time() + 5.0)
    assert promoted == 1

    claimed_retry = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed_retry) == 1
    dlq = await backend.nack(claimed_retry[0], error=RuntimeError("boom"), send_to_dlq=True)
    assert dlq is not None and dlq.error_type == "RuntimeError"
    assert len(await backend.list_dlq()) == 1
    dlq_task = await backend.get_task("resp-1")
    assert dlq_task is not None and dlq_task.status == "dead_letter"

    replayed = await backend.replay_dlq(dlq.dlq_id)
    assert replayed is not None and replayed.task_id == "resp-1"
    assert await backend.replay_dlq("missing-dlq") is None

    claimed_final = await backend.dequeue(["io"], batch_size=1)
    assert await backend.ack(_make_envelope(task_id="no-handle")) is False
    assert await backend.ack(claimed_final[0]) is True
    assert await backend.ack(claimed_final[0]) is False

    lease = await backend.acquire_lease("cron:r", "w1", 10.0, slot="s1")
    assert lease is not None
    assert await backend.acquire_lease("cron:r", "w2", 10.0) is None
    assert await backend.renew_lease("cron:r", "w1", 10.0, slot="s2") is not None


async def test_sqlite_and_duckdb_queue_backend_branches(tmp_path: Path) -> None:
    """SQLiteQueueBackend and DuckDBQueueBackend exercise config variants, lifecycle, events, and helpers."""
    assert _resolve_sqlite_config(None).path == ":memory:"
    assert _resolve_sqlite_config("sqlite:///:memory:").path == ":memory:"
    assert _resolve_sqlite_config(str(tmp_path / "q.db")).path == str(tmp_path / "q.db")
    assert _serialize_result(None) == b"null"
    assert _serialize_result(b"raw") == b"raw"
    assert _serialize_result(bytearray(b"ba")) == b"ba"
    assert _serialize_result(memoryview(b"mv")) == b"mv"
    assert decode_queue_result(b'{"k": 1}') == {"k": 1}
    assert decode_queue_result(b"\xff\x00") == b"\xff\x00"

    sq_backend = SQLiteQueueBackend.from_settings(
        QueueConfig(backend_url="sqlite:///:memory:", visibility_timeout_seconds=1.0),
        auto_create_schema=False,
    )
    assert sq_backend.auto_create_schema is False
    await sq_backend.ensure_schema()

    e1 = _make_envelope(task_id="sq-1", lane="io", max_retries=2)
    assert sq_backend.enqueue_sync(e1).task_id == "sq-1"
    assert await sq_backend.get_result("sq-1") is None
    claimed = await sq_backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1
    hb = await sq_backend.heartbeat(claimed[0], lease_seconds=5.0)
    assert "sq-1" in hb.touched_job_ids
    assert await sq_backend.ack(claimed[0], result={"answer": 42}) is True
    res = await sq_backend.aget_result("sq-1")
    assert res is not None and res.result == {"answer": 42}
    await sq_backend.astore_result(TaskResultRecord(task_id="sq-1", status="completed", result=b"opaque"))

    e2 = _make_envelope(task_id="sq-2", lane="io", max_retries=1)
    await sq_backend.enqueue(e2)
    c2 = await sq_backend.dequeue(["io"], batch_size=1)
    dlq = await sq_backend.nack(c2[0], error="bad payload", send_to_dlq=True)
    assert dlq is not None
    assert len(await sq_backend.list_dlq()) == 1
    replayed = await sq_backend.replay_dlq(dlq.dlq_id)
    assert replayed is not None
    assert await sq_backend.retry_task("missing") is None
    assert await sq_backend.cancel_task("sq-2") is True
    assert await sq_backend.cancel_task("missing", include_running=True) is False
    assert await sq_backend.reap_stale() == 0
    assert await sq_backend.promote_scheduled(now=time.time()) == 0
    assert await sq_backend.purge_terminal(older_than_seconds=0.0, limit=10) >= 0

    lease = await sq_backend.acquire_lease("sq-cron", "w1", 10.0, slot="s1")
    assert lease is not None
    assert await sq_backend.renew_lease("sq-cron", "w1", 20.0, slot="s2") is not None
    assert await sq_backend.release_lease("sq-cron", "w1") is True
    assert sq_backend.reserve_identity_sync("sq-id", "t1") is True
    assert await sq_backend.has_identity("sq-id") is True
    assert await sq_backend.reset_identity("sq-id", expected_task_id="t1") is True

    ev_sync = sq_backend.append_event_sync("sq-1", "started", {"step": 1})
    ev_async = await sq_backend.append_event("sq-1", "finished", b"done")
    assert ev_sync["event_type"] == "started" and ev_async["event_type"] == "finished"
    events = await sq_backend.list_events("sq-1")
    assert len(events) == 2
    await sq_backend.close()

    sync_sq_drv = SyncSQLiteDriver(SQLiteConfig(path=":memory:"))
    from_sync_drv = SQLiteQueueBackend(driver=sync_sq_drv)
    assert from_sync_drv.sqlite_config == sync_sq_drv.config
    from_sync_store = SQLiteQueueBackend(store=SyncSQLiteQueueStore(sync_sq_drv))
    assert from_sync_store.sync_store is not None
    sync_sq_drv.close()

    async_sq_drv = AsyncSQLiteDriver(SQLiteConfig(path=":memory:"))
    from_async_store = SQLiteQueueBackend(store=AsyncSQLiteQueueStore(async_sq_drv))
    assert from_async_store.store is not None
    await async_sq_drv.close()

    with pytest.raises(ImproperConfigurationError, match="DuckDBQueueBackend requires"):
        DuckDBQueueBackend("postgres://localhost/db")

    ddb_backend = DuckDBQueueBackend.from_settings(
        QueueConfig(backend_url="duckdb:///:memory:", visibility_timeout_seconds=1.0),
    )
    assert ddb_backend.dsn == "duckdb:///:memory:"
    await ddb_backend.ensure_schema()

    de1 = _make_envelope(task_id="ddb-1", lane="io", max_retries=2)
    assert ddb_backend.enqueue_sync(de1).task_id == "ddb-1"
    dc1 = await ddb_backend.dequeue(["io"], batch_size=1)
    assert len(dc1) == 1
    assert await ddb_backend.nack(dc1[0], error=ValueError("retry"), delay_seconds=0.0) is None
    assert await ddb_backend.promote_scheduled(now=time.time() + 5.0) >= 0
    dc2 = await ddb_backend.dequeue(["io"], batch_size=1)
    assert len(dc2) == 1
    ddb_dlq = await ddb_backend.nack(dc2[0], error="dead", send_to_dlq=True)
    assert ddb_dlq is not None
    assert await ddb_backend.reap_stale() == 0
    assert await ddb_backend.acquire_lease("ddb-lease", "w1", 10.0) is not None
    assert await ddb_backend.release_lease("ddb-lease", "w1") is True
    await ddb_backend.close()

    sync_ddb = SyncDuckDBDriver(DuckDBConfig(path=":memory:", database=":memory:"))
    from_sync_ddb = DuckDBQueueBackend(driver=sync_ddb)
    assert from_sync_ddb.duckdb_config == sync_ddb.config
    from_sync_ddb_store = DuckDBQueueBackend(store=SyncDuckDBQueueStore(sync_ddb))
    assert from_sync_ddb_store.sync_store is not None
    sync_ddb.close()

    async_ddb = AsyncDuckDBDriver(DuckDBConfig(path=":memory:", database=":memory:"))
    from_async_ddb_store = DuckDBQueueBackend(store=AsyncDuckDBQueueStore(async_ddb))
    assert from_async_ddb_store.store is not None
    await async_ddb.close()


class _FakeSharedQueue:
    """In-memory SharedQueue double for exercising SharedQueueBackend without requiring POSIX SHM."""

    def __init__(
        self,
        name: str,
        *,
        capacity: int = 64,
        slot_bytes: int = 4096,
        spill_dir: str | None = None,
    ) -> None:
        self.name = name
        self.capacity = capacity
        self.slot_bytes = slot_bytes
        self.spill_dir = spill_dir
        self.records: dict[str, bytes] = {}
        self.wakeups: list[bytes] = []
        self.woken = False
        self.closed = False

    def put_record(self, key: str, value: bytes) -> None:
        """Store raw record bytes."""
        self.records[key] = bytes(value)

    def get_record(self, key: str) -> bytes | None:
        """Fetch raw record bytes."""
        return self.records.get(key)

    def cas_record(self, key: str, expected: bytes | None, replacement: bytes | None) -> bool:
        """Atomically compare-and-swap a record entry."""
        current = self.records.get(key)
        if current != expected:
            return False
        if replacement is None:
            self.records.pop(key, None)
        else:
            self.records[key] = bytes(replacement)
        return True

    def list_records(self, prefix: str) -> list[tuple[str, bytes]]:
        """List all records matching prefix."""
        return [(k, v) for k, v in self.records.items() if k.startswith(prefix)]

    def push(self, payload: bytes) -> bool:
        """Append wakeup token."""
        self.wakeups.append(bytes(payload))
        return True

    def try_pop(self) -> bytes | None:
        """Pop one wakeup token if available."""
        return self.wakeups.pop(0) if self.wakeups else None

    def wait(self, timeout_ms: int) -> bool:
        """Return False immediately so timeout loops terminate deterministically."""
        _ = timeout_ms
        return False

    def wake(self, all_waiters: bool = False) -> None:
        """Record wake call."""
        _ = all_waiters
        self.woken = True

    def close(self) -> None:
        """Mark ring closed."""
        self.closed = True


async def test_shared_queue_backend_branches(monkeypatch: pytest.MonkeyPatch) -> None:
    """SharedQueueBackend exercises lifecycle, lease reclaim, cancel, DLQ, identity, results, and purge."""
    monkeypatch.setattr(queue_core_mod, "SharedQueue", _FakeSharedQueue)
    backend = queue_core_mod.SharedQueueBackend(
        QueueConfig(backend_url="shm://test-ring?capacity=64&slot_bytes=4096", visibility_timeout_seconds=1.0)
    )
    assert backend.ring_name == "test-ring"
    assert backend.capacity == 64
    assert backend.slot_bytes == 4096
    assert backend.spill_dir is None

    now = time.time()
    e1 = _make_envelope(task_id="shm-1", lane="io", idempotency_key="shm-idem", priority=5, max_retries=2)
    assert backend.enqueue_sync(e1).task_id == "shm-1"
    assert backend.enqueue_sync(_make_envelope(task_id="shm-dup", idempotency_key="shm-idem")).task_id == "shm-dup"
    await backend.enqueue(_make_envelope(task_id="shm-sched", lane="io", scheduled_at=now + 60.0))
    await backend.enqueue(_make_envelope(task_id="shm-exp", lane="io", expires_at=now - 5.0))
    assert await backend.expire_overdue(now=now) == 1

    claimed = await backend.dequeue(["io"], batch_size=2)
    assert len(claimed) == 1 and claimed[0].task_id == "shm-1"

    assert await backend.request_cancel("") is False
    assert await backend.request_cancel("shm-1") is True
    hb_env = await backend.heartbeat(claimed[0], lease_seconds=5.0)
    assert hb_env.touched_job_ids == frozenset({"shm-1"})
    assert hb_env.cancel_requested_job_ids == frozenset({"shm-1"})
    assert (await backend.heartbeat(_make_envelope(task_id="no-handle"))).missed_job_ids == frozenset({"no-handle"})
    hb_seq = await backend.heartbeat(["shm-1", "missing"])
    assert hb_seq.touched_job_ids == frozenset({"shm-1"})
    assert hb_seq.missed_job_ids == frozenset({"missing"})
    assert await backend.heartbeat([]) == QueueHeartbeatResult()

    assert await backend.release(_make_envelope(task_id="no-handle")) is False
    assert await backend.release(claimed[0], delay_seconds=0.0) is True

    reclaimed = await backend.dequeue(["io"], batch_size=1)
    assert len(reclaimed) == 1
    assert await backend.nack(reclaimed[0], error="retry", delay_seconds=0.0) is None
    reclaimed_2 = await backend.dequeue(["io"], batch_size=1)
    dlq = await backend.nack(reclaimed_2[0], error=RuntimeError("fatal"), send_to_dlq=True)
    assert dlq is not None
    assert len(await backend.list_dlq()) == 1
    assert (await backend.get_task("shm-1")) is not None

    replayed = await backend.retry_task("shm-1")
    assert replayed is not None and replayed.attempt == 1
    assert await backend.retry_task("absent") is None

    assert await backend.cancel_task("shm-1") is True
    assert await backend.cancel_task("shm-sched") is True
    assert await backend.cancel_task("absent") is False
    assert await backend.ack(_make_envelope(task_id="no-handle")) is False

    await backend.astore_result(
        TaskResultRecord(task_id="shm-res", status="completed", result={"ok": True}, completed_at=now)
    )
    res = await backend.aget_result("shm-res")
    assert res is not None and res.result == {"ok": True}
    assert await backend.get_task("shm-res") is not None

    recs, total = await backend.list_tasks(status="completed")
    assert total >= 1 and len(recs) >= 1
    stats = await backend.get_statistics()
    assert stats["total"] >= 1

    assert await backend.acquire_lease("shm-cron", "w1", 10.0, slot="s1") is not None
    assert await backend.acquire_lease("shm-cron", "w2", 10.0) is None
    assert await backend.renew_lease("shm-cron", "w1", 10.0, slot="s2") is not None
    assert await backend.renew_lease("shm-cron", "w2", 10.0) is None

    assert await backend.reserve_identity("id-k", "t1", ttl_seconds=10.0) is True
    assert await backend.reserve_identity("id-k", "t2", ttl_seconds=10.0) is False
    assert await backend.has_identity("id-k") is True
    assert await backend.reset_identity("id-k", expected_task_id="t1") is True
    assert await backend.has_identity("id-k") is False

    assert await backend.purge_terminal(limit=5) >= 1
    await backend.on_drain()
    await backend.close()
