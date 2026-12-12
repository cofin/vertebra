"""Unit tests for database driver capability protocols and record structs."""

from __future__ import annotations

import gc
import time
import weakref
from collections.abc import Iterator, Mapping, Sequence
from types import TracebackType
from typing import Any, Self

import pytest

from tests.unit.db._doubles import ConformingAsyncChangeSource, ConformingNotificationSource
from vertebra._vertebra import VectorBatchView, VectorView
from vertebra.db import (
    ChangeEvent,
)
from vertebra.db.adapters.bigquery.config import BigQueryConfig, BigQueryDryRunResult
from vertebra.db.adapters.databricks.config import DatabricksConfig
from vertebra.db.adapters.db2.config import DB2Config
from vertebra.db.adapters.duckdb.config import DuckDBConfig
from vertebra.db.adapters.mongodb.config import MongoDBConfig
from vertebra.db.adapters.mssql.config import MSSQLConfig
from vertebra.db.adapters.mysql.config import MySQLConfig
from vertebra.db.adapters.oracle.config import OracleConfig, OracleWallet
from vertebra.db.adapters.postgres.config import PostgreSQLConfig
from vertebra.db.adapters.postgres.types import (
    PgArray,
    PgBitString,
    PgComposite,
    PgInterval,
    PgJSON,
    PgParameter,
    PgTemporal,
    PgUnchangedToast,
    PgVector,
    PostgresColumn,
    PostgresErrorInfo,
    PostgresPipelineOperation,
    PostgresPipelineOutcome,
    PostgresQueryResult,
    PostgresReplicationIdentity,
)
from vertebra.db.adapters.redis.config import RedisConfig
from vertebra.db.adapters.spanner.change_stream import SpannerChangeStreamRecord
from vertebra.db.adapters.spanner.config import SpannerConfig
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
from vertebra.db.adapters.sybase.config import SybaseConfig
from vertebra.db.adapters.valkey.config import ValkeyConfig
from vertebra.db.driver._common import BaseDatabaseConfig
from vertebra.db.driver._resp import BaseRESPConfig
from vertebra.db.driver.capabilities import (
    AsyncChangeSource,
    AsyncNotificationSource,
    AsyncPipeline,
    AsyncPipelineCapable,
    AsyncQueueStore,
    EmbeddingPushdown,
    NotificationEvent,
    QueueEntry,
    QueueExtraColumn,
    QueueReservation,
    SyncChangeSource,
    SyncNotificationSource,
    SyncPipeline,
    SyncPipelineCapable,
    SyncQueueStore,
)
from vertebra.db.rls import TenantPredicate
from vertebra.utils.serializers import (
    decode_json,
    decode_msgpack,
    encode_json_bytes,
    encode_msgpack_bytes,
)


class _ConformingSyncPipeline:
    """Minimal conforming stand-in for `SyncPipeline`."""

    __slots__ = ("_ops",)

    def __init__(self) -> None:
        self._ops: list[tuple[str, str, Any]] = []

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    def execute(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> None:
        self._ops.append(("execute", sql, parameters))

    def select(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> None:
        self._ops.append(("select", sql, parameters))

    def results(self) -> list[Any]:
        return list(self._ops)


class _ConformingAsyncPipeline:
    """Minimal conforming stand-in for `AsyncPipeline`."""

    __slots__ = ("_ops",)

    def __init__(self) -> None:
        self._ops: list[tuple[str, str, Any]] = []

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    def execute(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> None:
        self._ops.append(("execute", sql, parameters))

    def select(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> None:
        self._ops.append(("select", sql, parameters))

    async def results(self) -> list[Any]:
        return list(self._ops)


class _ConformingSyncPipelineDriver:
    """Minimal conforming stand-in for `SyncPipelineCapable`."""

    def pipeline(self) -> SyncPipeline:
        return _ConformingSyncPipeline()


class _ConformingAsyncPipelineDriver:
    """Minimal conforming stand-in for `AsyncPipelineCapable`."""

    def pipeline(self) -> AsyncPipeline:
        return _ConformingAsyncPipeline()


class _ConformingSyncNotificationSource:
    """Minimal conforming stand-in for `SyncNotificationSource`."""

    __slots__ = ("_events", "_subscribed")

    def __init__(self) -> None:
        self._subscribed: set[str] = set()
        self._events: list[NotificationEvent] = []

    @property
    def subscribed_channels(self) -> list[str]:
        return list(self._subscribed)

    def publish(self, channel: str, payload: bytes | str) -> None:
        raw = payload.encode("utf-8") if isinstance(payload, str) else payload
        if channel in self._subscribed:
            self._events.append(NotificationEvent(channel=channel, payload=raw, sender_id="sync-standin"))

    def subscribe(self, channels: Sequence[str]) -> None:
        self._subscribed.update(channels)

    def unsubscribe(self, channels: Sequence[str]) -> None:
        self._subscribed.difference_update(channels)

    def listen(self) -> Iterator[NotificationEvent]:
        yield from tuple(self._events)

    def close(self) -> None:
        pass

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> None:
        pass


class _ConformingSyncChangeSource:
    """Minimal conforming stand-in for `SyncChangeSource`."""

    def stream(self) -> Iterator[ChangeEvent]:
        yield ChangeEvent(event_id=1, channel="orders", operation="INSERT", payload={"id": 1})


class _ConformingSyncQueueStore:
    """Minimal conforming stand-in for `SyncQueueStore`."""

    __slots__ = ("_jobs", "_leases", "_ready", "_reservations", "_unique_keys")

    def __init__(self) -> None:
        self._ready = False
        self._jobs: dict[str, QueueEntry] = {}
        self._leases: dict[str, tuple[str, float]] = {}
        self._reservations: dict[str, QueueReservation] = {}
        self._unique_keys: set[str] = set()

    def ensure_schema(self) -> None:
        self._ready = True

    def enqueue(self, entry: QueueEntry) -> str:
        jid = entry.job_id or f"job-{len(self._jobs) + 1}"
        stored = QueueEntry(
            job_id=jid,
            queue=entry.queue,
            task_name=entry.task_name,
            payload=entry.payload,
            attempt=entry.attempt,
            max_attempts=entry.max_attempts,
            lease_until_ms=entry.lease_until_ms,
            scheduled_at_ms=entry.scheduled_at_ms,
            headers=dict(entry.headers),
        )
        self._jobs[jid] = stored
        return jid

    def enqueue_many(self, entries: Sequence[QueueEntry]) -> list[str]:
        return [self.enqueue(e) for e in entries]

    def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        _ = worker_id
        claimed: list[QueueEntry] = []
        for jid, job in list(self._jobs.items()):
            if job.queue in queues and len(claimed) < limit:
                leased = QueueEntry(
                    job_id=job.job_id,
                    queue=job.queue,
                    task_name=job.task_name,
                    payload=job.payload,
                    attempt=job.attempt,
                    max_attempts=job.max_attempts,
                    lease_until_ms=int(lease_seconds * 1000),
                    headers=dict(job.headers),
                )
                self._jobs[jid] = leased
                claimed.append(leased)
        return claimed

    def ack(self, job_id: str, *, attempt: int, worker_id: str | None = None) -> bool:
        _ = worker_id
        job = self._jobs.get(job_id)
        if job is None or job.attempt != attempt:
            return False
        self._jobs.pop(job_id, None)
        return True

    def nack(
        self,
        job_id: str,
        *,
        attempt: int,
        error: str,
        retry_delay_s: float | None = None,
        worker_id: str | None = None,
    ) -> bool:
        _ = (attempt, error, retry_delay_s, worker_id)
        self._jobs.pop(job_id, None)
        return True

    def heartbeat(
        self,
        job_ids: Sequence[str],
        *,
        worker_id: str,
        lease_seconds: float,
    ) -> int:
        _ = (worker_id, lease_seconds)
        return sum(1 for jid in job_ids if jid in self._jobs)

    def reap_stale(self, *, lease_seconds: float = 300.0) -> int:
        _ = lease_seconds
        return 0

    def promote_scheduled(self, *, limit: int = 100) -> int:
        _ = limit
        return 0

    def cancel(self, job_id: str) -> bool:
        return self._jobs.pop(job_id, None) is not None

    def get_entry(self, job_id: str) -> QueueEntry | None:
        return self._jobs.get(job_id)

    def list_entries(
        self,
        queue: str | None = None,
        *,
        status: str | None = None,
        limit: int = 100,
    ) -> list[QueueEntry]:
        _ = status
        if queue is None:
            return list(self._jobs.values())[:limit]
        return [j for j in self._jobs.values() if j.queue == queue][:limit]

    def cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        _ = (before_ms, limit)
        return 0

    def get_entry_by_key(self, key: str, *, queue: str | None = None) -> QueueEntry | None:
        _ = queue
        res = self._reservations.get(key)
        return self._jobs.get(res.job_id) if res is not None else None

    def reserve_identity(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str,
        ttl_seconds: float | None = None,
    ) -> QueueReservation | None:
        _ = ttl_seconds
        existing = self._reservations.get(key)
        if existing is not None:
            return existing
        self._reservations[key] = QueueReservation(
            key=key,
            job_id=job_id,
            task_name=task_name,
            created_at_ms=int(time.time() * 1000),
        )
        return None

    def get_reservation(self, key: str) -> QueueReservation | None:
        return self._reservations.get(key)

    def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        existing = self._reservations.get(key)
        if existing is None:
            return False
        if expected_job_id is not None and existing.job_id != expected_job_id:
            return False
        self._reservations.pop(key, None)
        return True

    def assign_worker(self, job_id: str, *, worker_id: str, attempt: int) -> bool:
        _ = (worker_id, attempt)
        return job_id in self._jobs

    def touch_heartbeats(self, job_ids: Sequence[str], *, heartbeat_at_ms: int) -> int:
        _ = heartbeat_at_ms
        return sum(1 for jid in job_ids if jid in self._jobs)

    def null_heartbeats(self, job_ids: Sequence[str]) -> int:
        return sum(1 for jid in job_ids if jid in self._jobs)

    def interrupt_task(self, job_id: str, *, error: str | None = None) -> bool:
        _ = error
        return self._jobs.pop(job_id, None) is not None

    def expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int:
        _ = (now_ms, limit)
        return 0

    def next_due_delay(self, queues: Sequence[str]) -> float | None:
        _ = queues
        return None

    def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        _ = ttl_seconds
        if key in self._unique_keys:
            return False
        self._unique_keys.add(key)
        return True

    def release_unique_key(self, key: str) -> bool:
        if key in self._unique_keys:
            self._unique_keys.remove(key)
            return True
        return False

    def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        now = time.time()
        existing = self._leases.get(lease_key)
        if existing is None or existing[1] <= now or existing[0] == owner_id:
            self._leases[lease_key] = (owner_id, now + ttl_seconds)
            return True
        return False

    def release_lease(self, lease_key: str, *, owner_id: str) -> bool:
        existing = self._leases.get(lease_key)
        if existing is not None and existing[0] == owner_id:
            del self._leases[lease_key]
            return True
        return False

    def close(self) -> None:
        self._jobs.clear()
        self._leases.clear()
        self._unique_keys.clear()


class _ConformingAsyncQueueStore:
    """Minimal conforming stand-in for `AsyncQueueStore`."""

    __slots__ = ("_sync",)

    def __init__(self) -> None:
        self._sync = _ConformingSyncQueueStore()

    async def ensure_schema(self) -> None:
        self._sync.ensure_schema()

    async def enqueue(self, entry: QueueEntry) -> str:
        return self._sync.enqueue(entry)

    async def enqueue_many(self, entries: Sequence[QueueEntry]) -> list[str]:
        return self._sync.enqueue_many(entries)

    async def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        return self._sync.claim(queues, limit=limit, worker_id=worker_id, lease_seconds=lease_seconds)

    async def ack(self, job_id: str, *, attempt: int, worker_id: str | None = None) -> bool:
        return self._sync.ack(job_id, attempt=attempt, worker_id=worker_id)

    async def nack(
        self,
        job_id: str,
        *,
        attempt: int,
        error: str,
        retry_delay_s: float | None = None,
        worker_id: str | None = None,
    ) -> bool:
        return self._sync.nack(
            job_id,
            attempt=attempt,
            error=error,
            retry_delay_s=retry_delay_s,
            worker_id=worker_id,
        )

    async def heartbeat(
        self,
        job_ids: Sequence[str],
        *,
        worker_id: str,
        lease_seconds: float,
    ) -> int:
        return self._sync.heartbeat(job_ids, worker_id=worker_id, lease_seconds=lease_seconds)

    async def reap_stale(self, *, lease_seconds: float = 300.0) -> int:
        return self._sync.reap_stale(lease_seconds=lease_seconds)

    async def promote_scheduled(self, *, limit: int = 100) -> int:
        return self._sync.promote_scheduled(limit=limit)

    async def cancel(self, job_id: str) -> bool:
        return self._sync.cancel(job_id)

    async def get_entry(self, job_id: str) -> QueueEntry | None:
        return self._sync.get_entry(job_id)

    async def list_entries(
        self,
        queue: str | None = None,
        *,
        status: str | None = None,
        limit: int = 100,
    ) -> list[QueueEntry]:
        return self._sync.list_entries(queue, status=status, limit=limit)

    async def cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        return self._sync.cleanup_terminal(before_ms=before_ms, limit=limit)

    async def get_entry_by_key(self, key: str, *, queue: str | None = None) -> QueueEntry | None:
        return self._sync.get_entry_by_key(key, queue=queue)

    async def reserve_identity(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str,
        ttl_seconds: float | None = None,
    ) -> QueueReservation | None:
        return self._sync.reserve_identity(key, job_id=job_id, task_name=task_name, ttl_seconds=ttl_seconds)

    async def get_reservation(self, key: str) -> QueueReservation | None:
        return self._sync.get_reservation(key)

    async def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        return self._sync.reset_identity(key, expected_job_id=expected_job_id)

    async def assign_worker(self, job_id: str, *, worker_id: str, attempt: int) -> bool:
        return self._sync.assign_worker(job_id, worker_id=worker_id, attempt=attempt)

    async def touch_heartbeats(self, job_ids: Sequence[str], *, heartbeat_at_ms: int) -> int:
        return self._sync.touch_heartbeats(job_ids, heartbeat_at_ms=heartbeat_at_ms)

    async def null_heartbeats(self, job_ids: Sequence[str]) -> int:
        return self._sync.null_heartbeats(job_ids)

    async def interrupt_task(self, job_id: str, *, error: str | None = None) -> bool:
        return self._sync.interrupt_task(job_id, error=error)

    async def expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int:
        return self._sync.expire_overdue(now_ms=now_ms, limit=limit)

    async def next_due_delay(self, queues: Sequence[str]) -> float | None:
        return self._sync.next_due_delay(queues)

    async def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        return self._sync.reserve_unique_key(key, ttl_seconds=ttl_seconds)

    async def release_unique_key(self, key: str) -> bool:
        return self._sync.release_unique_key(key)

    async def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        return self._sync.acquire_lease(lease_key, owner_id=owner_id, ttl_seconds=ttl_seconds)

    async def release_lease(self, lease_key: str, *, owner_id: str) -> bool:
        return self._sync.release_lease(lease_key, owner_id=owner_id)

    async def aclose(self) -> None:
        self._sync.close()


class _ConformingEmbeddingPushdown:
    """Minimal conforming stand-in for `EmbeddingPushdown`."""

    async def embed_documents(
        self,
        texts: Sequence[str],
        *,
        task: str = "document",
        dimensions: int | None = None,
        normalize: bool = True,
    ) -> VectorBatchView:
        _ = task
        dim = dimensions or 3
        rows = [[float(idx + 1)] * dim for idx, _ in enumerate(texts)]
        return VectorBatchView.from_f32_rows(rows, normalize=normalize)

    async def embed_query(
        self,
        text: str,
        *,
        dimensions: int | None = None,
        normalize: bool = True,
    ) -> VectorView:
        _ = text
        dim = dimensions or 3
        return VectorView.from_f32([1.0] * dim, normalize=normalize)

    async def similarity_search(
        self,
        query_vector: VectorView | Sequence[float],
        *,
        table: str,
        embedding_column: str = "embedding",
        top_k: int = 10,
        metric: str = "cosine",
    ) -> list[dict[str, Any]]:
        vec_len = len(query_vector)
        return [
            {
                "table": table,
                "column": embedding_column,
                "top_k": top_k,
                "metric": metric,
                "dimensions": vec_len,
            }
        ]


@pytest.mark.parametrize(
    ("record_cls", "default_kwargs", "full_kwargs", "mutate_attr", "mutate_val", "dict_attr"),
    [
        (
            NotificationEvent,
            {"channel": "orders", "payload": b"\x00\x01notify"},
            {
                "channel": "orders",
                "payload": b"\x00\x01notify",
                "sender_id": "pg-backend-42",
                "metadata": {"lsn": "0/16B3748", "attempt": 1},
            },
            "channel",
            "mutated",
            "metadata",
        ),
        (
            QueueEntry,
            {
                "job_id": "job-101",
                "queue": "emails",
                "task_name": "send_receipt",
                "payload": b"\x80\x02payload",
                "attempt": 1,
                "max_attempts": 5,
                "lease_until_ms": 1_700_000_030_000,
            },
            {
                "job_id": "job-101",
                "queue": "emails",
                "task_name": "send_receipt",
                "payload": b"\x80\x02payload",
                "attempt": 2,
                "max_attempts": 5,
                "lease_until_ms": 1_700_000_060_000,
                "headers": {"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
            },
            "attempt",
            99,
            "headers",
        ),
    ],
)
def test_capability_records_frozen_gc_tracked_and_serializer_roundtrip(
    record_cls: type[Any],
    default_kwargs: dict[str, Any],
    full_kwargs: dict[str, Any],
    mutate_attr: str,
    mutate_val: Any,
    dict_attr: str,
) -> None:
    """Verify NotificationEvent and QueueEntry are frozen, GC-tracked, isolated on defaults, and round-trip."""
    first = record_cls(**default_kwargs)
    second = record_cls(**default_kwargs)
    populated = record_cls(**full_kwargs)

    if record_cls is NotificationEvent:
        assert gc.is_tracked(first) is True
        assert gc.is_tracked(populated) is True
        assert first.sender_id is None
    assert getattr(first, dict_attr) == {}
    assert getattr(first, dict_attr) is not getattr(second, dict_attr)

    with pytest.raises(AttributeError):
        setattr(populated, mutate_attr, mutate_val)

    json_roundtrip = decode_json(encode_json_bytes(populated), type=record_cls)
    assert json_roundtrip == populated
    if record_cls is NotificationEvent:
        assert gc.is_tracked(json_roundtrip) is True

    msgpack_roundtrip = decode_msgpack(encode_msgpack_bytes(populated), type=record_cls)
    assert msgpack_roundtrip == populated
    if record_cls is NotificationEvent:
        assert gc.is_tracked(msgpack_roundtrip) is True


def test_notification_event_collects_metadata_cycles() -> None:
    """Verify reference cycles stored inside NotificationEvent.metadata are reclaimed by gc.collect()."""

    class _CycleTarget:
        def __init__(self) -> None:
            self.owner: Any = None

    target: Any = _CycleTarget()
    event = NotificationEvent(channel="events", payload=b"cycle", metadata={"target": target})
    target.owner = event
    event.metadata["self"] = event
    assert gc.is_tracked(event) is True
    target_ref = weakref.ref(target)
    del event, target
    gc.collect()
    assert target_ref() is None


def test_queue_extra_column_remains_gc_untracked() -> None:
    """Verify strictly primitive QueueExtraColumn structs remain untracked by cyclic GC."""
    column = QueueExtraColumn(name="tenant_id", source="tenant")
    assert QueueExtraColumn.__struct_config__.gc is False
    assert gc.is_tracked(column) is False


@pytest.mark.parametrize(
    ("struct_cls", "expected_gc"),
    [
        (BaseDatabaseConfig, True),
        (BaseRESPConfig, True),
        (NotificationEvent, True),
        (ChangeEvent, True),
        (TenantPredicate, True),
        (BigQueryConfig, True),
        (BigQueryDryRunResult, True),
        (DatabricksConfig, True),
        (DB2Config, True),
        (DuckDBConfig, True),
        (MongoDBConfig, True),
        (MSSQLConfig, True),
        (MySQLConfig, True),
        (OracleWallet, True),
        (OracleConfig, True),
        (PostgreSQLConfig, True),
        (RedisConfig, True),
        (SpannerChangeStreamRecord, True),
        (SpannerConfig, True),
        (SQLiteConfig, True),
        (SybaseConfig, True),
        (ValkeyConfig, True),
        (PostgresQueryResult, True),
        (PgArray, True),
        (PgComposite, True),
        (PgJSON, True),
        (PgParameter, True),
        (PostgresPipelineOperation, True),
        (PostgresPipelineOutcome, True),
        (QueueExtraColumn, False),
        (PostgresColumn, False),
        (PgInterval, False),
        (PgTemporal, False),
        (PgBitString, False),
        (PgVector, False),
        (PostgresErrorInfo, False),
        (PgUnchangedToast, False),
        (PostgresReplicationIdentity, False),
    ],
)
def test_db_structs_gc_tracking_policy(struct_cls: type[Any], expected_gc: bool) -> None:
    """Verify cyclic-capable DB structs enable cyclic GC while strictly primitive structs opt out."""
    assert struct_cls.__struct_config__.gc is expected_gc


@pytest.mark.parametrize(
    ("standin_factory", "expected_protocol"),
    [
        (_ConformingSyncPipeline, SyncPipeline),
        (_ConformingAsyncPipeline, AsyncPipeline),
        (_ConformingSyncPipelineDriver, SyncPipelineCapable),
        (_ConformingAsyncPipelineDriver, AsyncPipelineCapable),
        (ConformingNotificationSource, AsyncNotificationSource),
        (_ConformingSyncNotificationSource, SyncNotificationSource),
        (_ConformingSyncChangeSource, SyncChangeSource),
        (ConformingAsyncChangeSource, AsyncChangeSource),
        (_ConformingSyncQueueStore, SyncQueueStore),
        (_ConformingAsyncQueueStore, AsyncQueueStore),
        (_ConformingEmbeddingPushdown, EmbeddingPushdown),
    ],
)
def test_capability_protocols_runtime_isinstance_and_sqlite_negative_checks(
    standin_factory: Any,
    expected_protocol: Any,
) -> None:
    """Verify conforming stand-ins satisfy runtime isinstance while SQLite drivers evaluate False."""
    instance = standin_factory()
    assert isinstance(instance, expected_protocol)
    assert not isinstance(object(), expected_protocol)

    sqlite_sync = SyncSQLiteDriver(SQLiteConfig(database=":memory:"))
    sqlite_async = AsyncSQLiteDriver(SQLiteConfig(database=":memory:"))
    try:
        assert isinstance(sqlite_sync, SyncPipelineCapable) is True
        assert isinstance(sqlite_async, AsyncPipelineCapable) is True
        sync_pipe = sqlite_sync.pipeline()
        async_pipe = sqlite_async.pipeline()
        assert isinstance(sync_pipe, SyncPipeline) is True
        assert isinstance(sync_pipe, AsyncPipeline) is False
        assert isinstance(async_pipe, AsyncPipeline) is True
        assert isinstance(async_pipe, SyncPipeline) is False
        if expected_protocol not in (SyncPipelineCapable, AsyncPipelineCapable):
            assert isinstance(sqlite_sync, expected_protocol) is False
            assert isinstance(sqlite_async, expected_protocol) is False
    finally:
        sqlite_sync.close()


@pytest.mark.anyio
async def test_capability_protocols_static_subtyping_and_end_to_end_behavior() -> None:
    """Verify static structural typing and end-to-end execution across all capability protocols."""
    sync_capable: SyncPipelineCapable = _ConformingSyncPipelineDriver()
    async_capable: AsyncPipelineCapable = _ConformingAsyncPipelineDriver()
    async_notif_source: AsyncNotificationSource = ConformingNotificationSource()
    sync_notif_source: SyncNotificationSource = _ConformingSyncNotificationSource()
    sync_cdc: SyncChangeSource = _ConformingSyncChangeSource()
    async_cdc: AsyncChangeSource = ConformingAsyncChangeSource()
    sync_queue_store: SyncQueueStore = _ConformingSyncQueueStore()
    async_queue_store: AsyncQueueStore = _ConformingAsyncQueueStore()
    pushdown: EmbeddingPushdown = _ConformingEmbeddingPushdown()

    raw_sync_pipe = sync_capable.pipeline()
    assert isinstance(raw_sync_pipe, SyncPipeline)
    sync_pipe_obj: object = raw_sync_pipe
    assert not isinstance(sync_pipe_obj, AsyncPipeline)
    with raw_sync_pipe as sync_pipe:
        sync_pipe.execute("INSERT INTO items VALUES (1)")
        sync_pipe.select("SELECT 1")
        assert len(sync_pipe.results()) == 2

    raw_async_pipe = async_capable.pipeline()
    assert isinstance(raw_async_pipe, AsyncPipeline)
    async_pipe_obj: object = raw_async_pipe
    assert not isinstance(async_pipe_obj, SyncPipeline)
    async with raw_async_pipe as async_pipe:
        async_pipe.execute("INSERT INTO items VALUES (2)")
        async_pipe.select("SELECT 2")
        assert len(await async_pipe.results()) == 2

    await async_notif_source.subscribe(["events"])
    await async_notif_source.publish("events", "hello")
    received = [evt async for evt in async_notif_source.listen()]
    assert received == [NotificationEvent(channel="events", payload=b"hello", sender_id="standin")]
    await async_notif_source.unsubscribe(["events"])

    sync_notif_source.subscribe(["events"])
    sync_notif_source.publish("events", "hello-sync")
    sync_received = list(sync_notif_source.listen())
    assert sync_received == [NotificationEvent(channel="events", payload=b"hello-sync", sender_id="sync-standin")]
    sync_notif_source.unsubscribe(["events"])

    sync_events = list(sync_cdc.stream())
    assert len(sync_events) == 1 and sync_events[0].operation == "INSERT"
    async_events = [evt async for evt in async_cdc.stream()]
    assert len(async_events) == 1 and async_events[0].operation == "UPDATE"

    sync_queue_store.ensure_schema()
    s_jid = sync_queue_store.enqueue(
        QueueEntry(job_id="", queue="default", task_name="work", payload=b"body", headers={"k": "v"})
    )
    s_bulk_ids = sync_queue_store.enqueue_many(
        [QueueEntry(job_id="", queue="default", task_name="work2", payload=b"b2")]
    )
    assert len(s_bulk_ids) == 1
    s_claimed = sync_queue_store.claim(["default"], limit=2, lease_seconds=15.0, worker_id="w1")
    assert len(s_claimed) == 2 and s_claimed[0].job_id == s_jid
    assert sync_queue_store.heartbeat([s_jid], worker_id="w1", lease_seconds=30.0) == 1
    assert sync_queue_store.ack(s_jid, attempt=1) is True
    assert sync_queue_store.nack(s_bulk_ids[0], attempt=1, error="boom", retry_delay_s=0.5) is True

    await async_queue_store.ensure_schema()
    a_jid = await async_queue_store.enqueue(
        QueueEntry(job_id="", queue="default", task_name="work", payload=b"body", headers={"k": "v"})
    )
    a_bulk_ids = await async_queue_store.enqueue_many(
        [QueueEntry(job_id="", queue="default", task_name="work2", payload=b"b2")]
    )
    assert len(a_bulk_ids) == 1
    a_claimed = await async_queue_store.claim(["default"], limit=2, lease_seconds=15.0, worker_id="w1")
    assert len(a_claimed) == 2 and a_claimed[0].job_id == a_jid
    assert await async_queue_store.heartbeat([a_jid], worker_id="w1", lease_seconds=30.0) == 1
    assert await async_queue_store.ack(a_jid, attempt=1) is True
    assert await async_queue_store.nack(a_bulk_ids[0], attempt=1, error="boom", retry_delay_s=0.5) is True

    batch_vec = await pushdown.embed_documents(["doc-a", "doc-b"], dimensions=4)
    assert batch_vec.count == 2 and batch_vec.dimensions == 4
    query_vec = await pushdown.embed_query("find docs", dimensions=4)
    assert query_vec.dimensions == 4
    hits = await pushdown.similarity_search(query_vec, table="docs", top_k=5)
    assert hits[0]["table"] == "docs" and hits[0]["dimensions"] == 4
