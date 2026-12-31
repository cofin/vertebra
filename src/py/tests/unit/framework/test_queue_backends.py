"""Consolidated unit tests for SQL, DuckDB, NoSQL, RESP, SHM, and memory queue backends."""

import asyncio
import concurrent.futures
import contextlib
import logging
import multiprocessing
import sys
import threading
import time
import types
import uuid
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, cast
from unittest.mock import Mock, call

import msgspec
import pytest

import vertebra.framework.queues.backends.core as queue_core_mod
import vertebra.framework.queues.backends.mongodb as mongodb_queue_mod
import vertebra.framework.queues.backends.mssql as mssql_queue_mod
import vertebra.framework.queues.backends.mysql as mysql_queue_mod
import vertebra.framework.queues.backends.oracle as oracle_queue_mod
import vertebra.framework.queues.backends.postgres as postgres_queue_mod
import vertebra.framework.queues.backends.redis as redis_queue_mod
import vertebra.framework.queues.backends.resp as resp_queue_mod
import vertebra.framework.queues.backends.spanner as spanner_queue_mod
import vertebra.framework.queues.backends.sql as sql_queue_mod
import vertebra.framework.queues.backends.valkey as valkey_queue_mod
from tests._support.broker import (
    FakeRedisStreamClient,
    InMemoryAsyncNotificationSource,
    InMemoryAsyncRESPQueueStoreDriver,
    InMemoryRESPQueueStoreDriver,
    StatefulAsyncQueueStore,
    create_backend_by_url,
)
from vertebra._vertebra import ConnectionFailure, DatabaseError, OperationalError, ProgrammingError, SharedQueue
from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, DuckDBConfig, SyncDuckDBDriver
from vertebra.db.adapters.duckdb.queue import AsyncDuckDBQueueStore, SyncDuckDBQueueStore
from vertebra.db.adapters.mongodb import (
    AsyncMongoDBDriver,
    AsyncMongoDBQueueStore,
    MongoDBConfig,
    SyncMongoDBDriver,
    SyncMongoDBQueueStore,
)
from vertebra.db.adapters.mssql import AsyncMSSQLDriver, MSSQLConfig, SyncMSSQLDriver
from vertebra.db.adapters.mssql.queue import AsyncMSSQLQueueStore, SyncMSSQLQueueStore
from vertebra.db.adapters.mysql import AsyncMySQLDriver, MySQLConfig, SyncMySQLDriver
from vertebra.db.adapters.mysql.queue import AsyncMySQLQueueStore, SyncMySQLQueueStore
from vertebra.db.adapters.oracle.queue import AsyncOracleQueueStore, SyncOracleQueueStore
from vertebra.db.adapters.postgres import PostgreSQLConfig
from vertebra.db.adapters.postgres.queue import AsyncPostgresQueueStore, SyncPostgresQueueStore
from vertebra.db.adapters.redis import AsyncRedisQueueStore, SyncRedisQueueStore
from vertebra.db.adapters.redis.driver import (
    AsyncRedisQueueStore as DirectAsyncRedisQueueStore,
)
from vertebra.db.adapters.redis.driver import (
    SyncRedisQueueStore as DirectSyncRedisQueueStore,
)
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SyncSQLiteDriver
from vertebra.db.adapters.sqlite.config import SQLiteConfig
from vertebra.db.adapters.sqlite.queue import AsyncSQLiteQueueStore, SyncSQLiteQueueStore
from vertebra.db.driver import AsyncQueueStore, QueueEntry, QueueReservation, SyncQueueStore
from vertebra.db.driver.capabilities import AsyncQueueReleaseCapable, QueueHeartbeatResult, SyncQueueReleaseCapable
from vertebra.db.driver.resp_queue import AsyncRESPQueueStore, SyncRESPQueueStore
from vertebra.extensions.litestar.queues.backend import StoreQueueBackend, StoreQueueBackendConfig
from vertebra.extensions.litestar.queues.shm_backend import SharedQueueBackendConfig
from vertebra.framework.queues import (
    AsyncRESPStreamClient,
    DeadLetterEntry,
    DuckDBQueueBackend,
    MemoryQueueBackend,
    MongoDBQueueBackend,
    MSSQLQueueBackend,
    MySQLQueueBackend,
    OracleQueueBackend,
    PostgreSQLQueueBackend,
    QueueBackendSettings,
    QueueConfig,
    QueueService,
    RedisQueueBackend,
    SharedQueueBackend,
    SpannerQueueBackend,
    SQLiteQueueBackend,
    TaskEnvelope,
    TaskRecord,
    TaskResultRecord,
    ValkeyQueueBackend,
    task,
)
from vertebra.framework.queues.backends.core import (
    ValkeyQueueBackend as BackendsValkeyQueueBackend,
)
from vertebra.framework.queues.backends.core import (
    cas_delete_fenced_record,
    cas_record_update,
    drain_ring_wakeups,
    emit_ring_wakeup,
)
from vertebra.framework.queues.backends.duckdb import DUCKDB_QUEUE_DDL, _resolve_duckdb_config
from vertebra.framework.queues.backends.sql import (
    SqlQueueBackendBase,
    decode_entry_envelope,
    decode_queue_result,
    envelope_to_queue_entry,
    error_type_and_message,
    pop_dead_letter_entry,
    unpack_queue_settings,
)
from vertebra.framework.queues.backends.sqlite import _resolve_sqlite_config, _serialize_result
from vertebra.framework.queues.backends.valkey import (
    AsyncRESPStreamClient as DirectValkeyStreamClient,
)
from vertebra.framework.queues.backends.valkey import (
    ValkeyQueueBackend as DirectValkeyQueueBackend,
)
from vertebra.framework.queues.service.core import build_backend, enqueue_sync_with_options
from vertebra.typing import (
    ImproperConfigurationError,
    MissingDependencyError,
    UnsupportedBackendError,
    reset_dependency_cache,
)
from vertebra.utils.serializers import decode_json, encode_json_bytes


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
    """Create a TaskEnvelope with deterministic defaults for queue backend tests."""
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


def _to_payload_variant(raw: bytes, kind: Literal["bytes", "bytearray", "memoryview", "str"]) -> Any:
    """Convert raw JSON bytes into the requested buffer or string payload type."""
    if kind == "bytes":
        return raw
    if kind == "bytearray":
        return bytearray(raw)
    if kind == "memoryview":
        return memoryview(raw)
    return raw.decode("utf-8")


def _forbid_convert(*args: Any, **kwargs: Any) -> Any:
    """Fail immediately if two-pass msgspec.convert is called on a typed decode path."""
    del args, kwargs
    msg = "two-pass msgspec.convert must not be called"
    raise AssertionError(msg)


class _SpyRing:
    """Thin SharedQueue wrapper recording list_records prefix calls."""

    def __init__(self, inner: SharedQueue) -> None:
        self._inner = inner
        self.list_calls: list[str] = []

    def list_records(self, prefix: str = "") -> list[tuple[str, bytes]]:
        self.list_calls.append(prefix)
        return self._inner.list_records(prefix)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _FakeSharedQueue:
    """In-memory SharedQueue double for exercising SharedQueueBackend without POSIX SHM."""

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
        self.records[key] = bytes(value)

    def get_record(self, key: str) -> bytes | None:
        return self.records.get(key)

    def cas_record(self, key: str, expected: bytes | None, replacement: bytes | None) -> bool:
        current = self.records.get(key)
        if current != expected:
            return False
        if replacement is None:
            self.records.pop(key, None)
        else:
            self.records[key] = bytes(replacement)
        return True

    def list_records(self, prefix: str) -> list[tuple[str, bytes]]:
        return [(k, v) for k, v in self.records.items() if k.startswith(prefix)]

    def push(self, payload: bytes) -> bool:
        self.wakeups.append(bytes(payload))
        return True

    def try_pop(self) -> bytes | None:
        return self.wakeups.pop(0) if self.wakeups else None

    def wait(self, timeout_ms: int) -> bool:
        _ = timeout_ms
        return False

    def wake(self, all_waiters: bool = False) -> None:
        _ = all_waiters
        self.woken = True

    def close(self) -> None:
        self.closed = True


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
        del id, maxlen, approximate
        self.streams.append((stream, dict(fields)))
        return f"1-{len(self.streams)}"

    def zadd(self, key: str, mapping: dict[str, float]) -> int:
        self.zsets.append((key, dict(mapping)))
        return len(mapping)

    def set(self, key: str, value: str, nx: bool = False, px: int | None = None) -> bool:
        del nx, px
        self.kv[key] = value
        return True

    def get(self, key: str) -> str | None:
        return self.kv.get(key)

    def publish(self, channel: str, message: Any) -> int:
        del channel, message
        return 1

    def close(self) -> None:
        self.closed = True


class _FailingSyncNotifier:
    """Sync notification double raising a configured error on publish."""

    def __init__(self, exc: Exception | None = None) -> None:
        self._exc = exc or DatabaseError("notify unavailable")

    def publish(self, channel: str, message: str) -> Any:
        del channel, message
        raise self._exc


class _FailingAsyncNotifier:
    """Async notification double raising a configured error on publish."""

    def __init__(self, exc: Exception | None = None) -> None:
        self._exc = exc or DatabaseError("async notify unavailable")

    async def publish(self, channel: str, message: str) -> None:
        del channel, message
        raise self._exc


class _StoreBackendSpec(msgspec.Struct, frozen=True):
    """Declarative specification for SQL and document store-backed queue backends."""

    name: str
    backend_cls: type[Any]
    async_store_cls: type[Any]
    sync_store_cls: type[Any]
    native_module: str
    extra_package: str
    config_cls: type[Any]
    config_kwarg: str
    async_driver_factory: Callable[[Any], Any]
    sync_driver_factory: Callable[[Any], Any]
    valid_urls: tuple[str, ...]
    bare_urls: tuple[str, ...]
    bare_error_match: str | None = None
    stub_native_for_build: bool = False
    url_attr: str = "dsn"
    expected_database: str | None = None
    close_after_build: bool = False


_STORE_BACKEND_SPECS: tuple[_StoreBackendSpec, ...] = (
    _StoreBackendSpec(
        name="mysql",
        backend_cls=MySQLQueueBackend,
        async_store_cls=AsyncMySQLQueueStore,
        sync_store_cls=SyncMySQLQueueStore,
        native_module="vertebra.db.adapters.mysql._native",
        extra_package="vertebra-core[mysql]",
        config_cls=MySQLConfig,
        config_kwarg="mysql_config",
        async_driver_factory=AsyncMySQLDriver,
        sync_driver_factory=SyncMySQLDriver,
        valid_urls=("mysql://user:pw@localhost/db", "mariadb://user:pw@localhost/db"),
        bare_urls=(
            "",
            "mysql://",
            "mariadb://",
            "mysql+vertebra://",
            "cloudsql://",
            "memory://",
            "redis://localhost:6379/0",
            "postgres://user:pw@localhost/db",
            "mssql://user:pw@localhost/db",
            "sqlite:///tmp/queue.db",
        ),
        bare_error_match="MySQL or MariaDB DSN",
        stub_native_for_build=True,
    ),
    _StoreBackendSpec(
        name="mssql",
        backend_cls=MSSQLQueueBackend,
        async_store_cls=AsyncMSSQLQueueStore,
        sync_store_cls=SyncMSSQLQueueStore,
        native_module="vertebra.db.adapters.mssql._native",
        extra_package="vertebra-core[mssql]",
        config_cls=MSSQLConfig,
        config_kwarg="mssql_config",
        async_driver_factory=lambda cfg: AsyncMSSQLDriver(cfg, client=cast("Any", object())),
        sync_driver_factory=lambda cfg: SyncMSSQLDriver(cfg, client=cast("Any", object())),
        valid_urls=("mssql://sa:pw@localhost/db", "sqlserver://sa:pw@localhost/db"),
        bare_urls=("", "mssql://", "sqlserver://", "memory://"),
    ),
    _StoreBackendSpec(
        name="mongodb",
        backend_cls=MongoDBQueueBackend,
        async_store_cls=AsyncMongoDBQueueStore,
        sync_store_cls=SyncMongoDBQueueStore,
        native_module="vertebra.db.adapters.mongodb._native",
        extra_package="vertebra-core[mongodb]",
        config_cls=MongoDBConfig,
        config_kwarg="mongodb_config",
        async_driver_factory=AsyncMongoDBDriver,
        sync_driver_factory=SyncMongoDBDriver,
        valid_urls=("mongodb://localhost:27017/app", "mongodb+srv://cluster.example/app"),
        bare_urls=("", "mongodb://", "mongodb+srv://", "memory://"),
        url_attr="url",
        expected_database="app",
        close_after_build=True,
    ),
)

_STORE_BACKEND_URL_CASES = [
    pytest.param(spec, url, id=f"{spec.name}-{url.split('://', 1)[0]}")
    for spec in _STORE_BACKEND_SPECS
    for url in spec.valid_urls
]

_STORE_BACKEND_BARE_URL_CASES = [
    pytest.param(spec, bare_url, id=f"{spec.name}-{bare_url or 'empty'}")
    for spec in _STORE_BACKEND_SPECS
    for bare_url in spec.bare_urls
]

_SQL_PAIR_SPECS = [
    pytest.param((PostgreSQLQueueBackend, "postgres://fake", False), id="postgres-store"),
    pytest.param((OracleQueueBackend, "oracle://fake", False), id="oracle-store"),
    pytest.param((SpannerQueueBackend, "spanner://fake", True), id="spanner-store"),
]


class _DeadLetterReportingQueueStore(StatefulAsyncQueueStore):
    """Stateful queue store that reports dead-letter rows through nack_with_dlq."""

    def __init__(self) -> None:
        super().__init__()
        self.dead_letter_rows: list[dict[str, Any]] = []

    async def list_dlq_rows(self, *, limit: int = 100) -> list[dict[str, Any]]:
        return self.dead_letter_rows[:limit]

    async def nack_with_dlq(
        self,
        job_id: str,
        *,
        attempt: int,
        error_type: str,
        error_message: str,
        retry_delay_s: float | None = None,
        force_dlq: bool = False,
        worker_id: str | None = None,
    ) -> tuple[bool, dict[str, Any] | None]:
        entry = await self.get_entry(job_id)
        settled = await self.nack(
            job_id,
            attempt=attempt,
            error=f"{error_type}: {error_message}",
            retry_delay_s=None if force_dlq else retry_delay_s,
            worker_id=worker_id,
        )
        if not settled or entry is None:
            return False, None
        if force_dlq or retry_delay_s is None:
            row = {
                "dlq_id": f"dlq-{job_id}",
                "task_id": job_id,
                "payload": entry.payload,
                "error_type": error_type,
                "error_message": error_message,
                "failed_at": 0.0,
            }
            self.dead_letter_rows.append(row)
            return True, row
        return True, None


def _make_sql_store_pair(
    backend_cls: type[Any],
    url: str,
    *,
    named_consumers: bool = False,
    dlq_reporting: bool = False,
) -> tuple[Any, Any]:
    store = cast("Any", _DeadLetterReportingQueueStore() if dlq_reporting else StatefulAsyncQueueStore())
    if named_consumers:
        return (
            backend_cls(QueueConfig(backend_url=url, consumer_name="w-1"), store=store),
            backend_cls(QueueConfig(backend_url=url, consumer_name="w-2"), store=store),
        )
    return (
        backend_cls(QueueConfig(backend_url=url), store=store),
        backend_cls(QueueConfig(backend_url=url), store=store),
    )


class _DummySqlBackend(SqlQueueBackendBase[Any, Any]):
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
        del queues, worker_id, lease_seconds
        self.claim_calls += 1
        if self.claim_calls == 1:
            return []
        return list(self.entries.values())[:limit]

    async def ack(self, job_id: str, *, attempt: int, worker_id: str = "") -> bool:
        del attempt, worker_id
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
        del attempt, error, retry_delay_s, worker_id
        return job_id in self.entries

    async def promote_scheduled(self, *, limit: int = 100) -> int:
        del limit
        return 0

    async def list_entries(self, queue: str, *, status: str | None = None, limit: int = 100) -> list[QueueEntry]:
        if status == "dead_letter":
            return [e for e in self.dlq_entries if e.queue == queue][:limit]
        return [e for e in self.entries.values() if e.queue == queue][:limit]

    async def get_entry(self, job_id: str) -> QueueEntry | None:
        if job_id in self.entries:
            return self.entries[job_id]
        for entry in self.dlq_entries:
            if entry.job_id == job_id:
                return entry
        return None

    async def release_unique_key(self, key: str) -> bool:
        self.released_unique.append(key)
        return True

    async def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        del lease_key, ttl_seconds
        return owner_id == "owner-1"

    async def reserve_identity(
        self, key: str, *, job_id: str, task_name: str = "", ttl_seconds: float | None = None
    ) -> str | None:
        del task_name, ttl_seconds
        if key in self.reservations:
            return self.reservations[key]
        self.reservations[key] = job_id
        return None

    async def get_reservation(self, key: str) -> str | None:
        return self.reservations.get(key)

    async def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        cur = self.reservations.get(key)
        if cur is None or (expected_job_id is not None and cur != expected_job_id):
            return False
        del self.reservations[key]
        return True

    async def aclose(self) -> None:
        self.closed = True

    def _heartbeat(self, task_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> int:
        del worker_id, lease_seconds
        assert self._heartbeat_return is not None
        if len(task_ids) == 1 and self._heartbeat_return > 0:
            return 1 if task_ids[0] in self.entries else 0
        return self._heartbeat_return

    def _pop_dlq(self, job_id: str) -> QueueEntry | None:
        for idx, entry in enumerate(self.dlq_entries):
            if entry.job_id == job_id:
                return self.dlq_entries.pop(idx)
        return None

    def _cancel(self, job_id: str) -> bool:
        return self.entries.pop(job_id, None) is not None

    def _cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        del before_ms, limit
        return 3


class _AsyncOnlyQueueBackend:
    """Minimal async-only QueueBackend exposing no enqueue_sync or sync_store."""

    def __init__(self, *, fail_with: Exception | None = None) -> None:
        self.items: list[TaskEnvelope] = []
        self.fail_with = fail_with
        self.reserved: dict[str, str] = {}
        self.rollbacks: list[tuple[str, str | None]] = []

    def reserve_identity_sync(self, key: str, owner_id: str, *, ttl_seconds: float | None = None) -> bool:
        del ttl_seconds
        if key in self.reserved:
            return False
        self.reserved[key] = owner_id
        return True

    def reset_identity_sync(self, key: str, *, expected_task_id: str | None = None) -> bool:
        self.rollbacks.append((key, expected_task_id))
        if expected_task_id is None or self.reserved.get(key) == expected_task_id:
            self.reserved.pop(key, None)
            return True
        return False

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        await asyncio.sleep(0)
        if self.fail_with is not None:
            raise self.fail_with
        updated = msgspec.structs.replace(envelope, metadata={**envelope.metadata, "bridged": True})
        self.items.append(updated)
        return updated

    async def dequeue(
        self,
        lanes: Any,
        *,
        batch_size: int = 1,
        timeout_seconds: float = 0.0,
    ) -> list[TaskEnvelope]:
        del timeout_seconds
        claimed = [env for env in self.items if env.lane in lanes][:batch_size]
        claimed_ids = {env.task_id for env in claimed}
        self.items = [env for env in self.items if env.task_id not in claimed_ids]
        return claimed

    async def ack(self, envelope: TaskEnvelope) -> bool:
        del envelope
        return True

    async def nack(
        self,
        envelope: TaskEnvelope,
        *,
        error: Exception | str,
        delay_seconds: float | None = None,
        send_to_dlq: bool = False,
    ) -> DeadLetterEntry | None:
        del envelope, error, delay_seconds, send_to_dlq
        return None

    async def promote_scheduled(self, *, now: float | None = None, batch_size: int = 100) -> int:
        del now, batch_size
        return 0

    async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
        del limit
        return []

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        del dlq_id
        return None

    async def acquire_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> bool:
        del lease_key, owner_id, ttl_seconds, slot
        return True

    async def release_lease(self, lease_key: str, owner_id: str) -> bool:
        del lease_key, owner_id
        return True

    async def close(self) -> None:
        return None


@pytest.mark.parametrize(
    "backend_kind",
    ["memory", "shared_queue", "redis", "valkey", "sql"],
    ids=["memory", "shared_queue", "redis", "valkey", "sql"],
)
async def test_queue_backend_contract_priority_expiry_heartbeat_cancel_dlq_and_purge(
    backend_kind: Literal["memory", "shared_queue", "redis", "valkey", "sql"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Shared QueueBackend contract covers enqueue, release, heartbeat, cancel, DLQ replay, leases, and purge."""
    if backend_kind == "memory":
        backend: Any = MemoryQueueBackend(QueueConfig(visibility_timeout_seconds=0.05))
    elif backend_kind == "shared_queue":
        monkeypatch.setattr(queue_core_mod, "SharedQueue", _FakeSharedQueue)
        backend = queue_core_mod.SharedQueueBackend(
            QueueConfig(backend_url="shm://test-ring?capacity=64&slot_bytes=4096", visibility_timeout_seconds=1.0)
        )
    elif backend_kind == "redis":
        backend = RedisQueueBackend(
            QueueConfig(backend_url="redis://127.0.0.1:6379/0", visibility_timeout_seconds=1.0),
            client=cast("Any", FakeRedisStreamClient()),
            sync_client=cast("Any", _FakeSyncRespClient()),
            notification_source=cast("Any", _FailingAsyncNotifier()),
            sync_notification_source=cast("Any", _FailingSyncNotifier()),
        )
    elif backend_kind == "valkey":
        backend = ValkeyQueueBackend(
            QueueConfig(backend_url="valkey://127.0.0.1:6379/0", visibility_timeout_seconds=1.0),
            client=cast("Any", FakeRedisStreamClient()),
            sync_client=cast("Any", _FakeSyncRespClient()),
            notification_source=cast("Any", _FailingAsyncNotifier()),
            sync_notification_source=cast("Any", _FailingSyncNotifier()),
        )
    else:
        backend = PostgreSQLQueueBackend(
            QueueConfig(backend_url="postgresql://localhost:5432/vtb", visibility_timeout_seconds=1.0),
            store=cast("Any", StatefulAsyncQueueStore()),
        )

    try:
        env = _make_envelope(
            task_id=f"{backend_kind}-1", lane="io", priority=5, max_retries=2, idempotency_key="idem-c"
        )
        await backend.enqueue(env)
        claimed = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1
        assert claimed[0].task_id == env.task_id

        assert await backend.heartbeat([]) == QueueHeartbeatResult()
        assert await backend.release(claimed[0], delay_seconds=0.0) is True
        reclaimed = await backend.dequeue(["io"], batch_size=1)
        assert [item.task_id for item in reclaimed] == [env.task_id]
        assert reclaimed[0].attempt == 1

        dlq = await backend.nack(reclaimed[0], error=RuntimeError("boom"), send_to_dlq=True)
        assert dlq is not None
        assert dlq.error_type == "RuntimeError"
        assert len(await backend.list_dlq()) == 1
        if backend_kind == "sql":
            assert await backend.store.get_entry_status(env.task_id) == "dead_letter"
        else:
            dlq_task = await backend.get_task(env.task_id)
            assert dlq_task is not None and dlq_task.status == "dead_letter"

        replayed = await backend.replay_dlq(dlq.dlq_id)
        assert replayed is not None and replayed.task_id == env.task_id
        assert await backend.replay_dlq("missing-dlq") is None

        claimed_final = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed_final) == 1
        assert await backend.ack(claimed_final[0]) is True

        lease = await backend.acquire_lease(f"cron:{backend_kind}", "w1", 10.0, slot="s1")
        assert lease is not None
        if backend_kind in {"memory", "shared_queue", "redis", "valkey"}:
            assert await backend.acquire_lease(f"cron:{backend_kind}", "w2", 10.0) is None
            assert await backend.renew_lease(f"cron:{backend_kind}", "w2", 10.0) is None
            assert await backend.renew_lease(f"cron:{backend_kind}", "w1", 20.0, slot="s2") is not None

        if backend_kind in {"memory", "shared_queue"}:
            assert await backend.reserve_identity("id-k", "t1", ttl_seconds=10.0) is True
            assert await backend.reserve_identity("id-k", "t2", ttl_seconds=10.0) is False
            assert await backend.has_identity("id-k") is True
            assert await backend.reset_identity("id-k", expected_task_id="wrong") is False
            assert await backend.reset_identity("id-k", expected_task_id="t1") is True
            assert await backend.has_identity("id-k") is False
            assert await backend.purge_terminal(limit=5) >= 0

        if backend_kind != "sql":
            await backend.on_drain()
    finally:
        await backend.close()


@pytest.mark.parametrize(
    "backend_kind",
    ["memory", "shm", "redis", "valkey"],
    ids=["memory", "shm", "redis", "valkey"],
)
async def test_queue_backends_release_keeps_attempt_and_stale_settlement_skips_dlq(
    backend_kind: Literal["memory", "shm", "redis", "valkey"],
) -> None:
    """Memory, SHM, Redis, and Valkey backends preserve attempt on release and reject stale settlements."""
    ring_name: str | None = None
    if backend_kind == "memory":
        backend: Any = MemoryQueueBackend(QueueConfig(consumer_name="w-1"))
    elif backend_kind == "shm":
        ring_name = f"vtb-test-q-{uuid.uuid4().hex[:8]}"
        backend = SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="w-1"))
    elif backend_kind == "redis":
        backend = RedisQueueBackend(
            QueueConfig(backend_url="redis://localhost", consumer_name="w-1"),
            client=FakeRedisStreamClient(),
        )
    else:
        backend = ValkeyQueueBackend(
            QueueConfig(backend_url="valkey://localhost", consumer_name="w-1"),
            client=FakeRedisStreamClient(),
        )

    try:
        await backend.enqueue(TaskEnvelope(task_id=f"{backend_kind}-1", task_name="work", lane="io", max_retries=1))
        claimed = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1

        if backend_kind == "memory":
            assert await backend.release(claimed[0]) is True
            assert await backend.nack(claimed[0], error="stale", send_to_dlq=True) is None
            assert await backend.list_dlq() == []
            reclaimed = await backend.dequeue(["io"], batch_size=1)
        elif backend_kind == "shm":
            assert await backend.release(claimed[0]) is True
            reclaimed = await backend.dequeue(["io"], batch_size=1)
        else:
            reclaimed = claimed

        assert [envelope.attempt for envelope in reclaimed] == [1]
        assert await backend.ack(reclaimed[0]) is True
        assert await backend.ack(reclaimed[0]) is False
        assert await backend.nack(reclaimed[0], error="stale", send_to_dlq=True) is None
        assert await backend.list_dlq() == []
        if backend_kind != "memory":
            await backend.on_drain()
    finally:
        await backend.close()
        if ring_name is not None:
            SharedQueue.unlink(ring_name)


@pytest.mark.parametrize(
    (
        "backend_cls",
        "native_module",
        "extra_package",
        "primary_url",
        "service_url",
        "memory_err",
        "bare_url",
        "bare_err",
        "extra_kwargs",
    ),
    [
        pytest.param(
            OracleQueueBackend,
            "vertebra.db.adapters.oracle._native",
            "vertebra-core[oracle]",
            "oracle://localhost:1521/FREEPDB1",
            "oracle://localhost:1521/FREEPDB1",
            "is unsupported",
            "oracle://",
            "configured Oracle DSN, driver, or store",
            {},
            id="oracle",
        ),
        pytest.param(
            PostgreSQLQueueBackend,
            "vertebra.db.adapters.postgres._native",
            "vertebra-core[postgres]",
            "postgresql://localhost:5432/vtb",
            "postgres://localhost:5432/vtb",
            "do not support memory:// DSNs",
            "postgresql://",
            "configured PostgreSQL DSN, driver, or store",
            {
                "postgres_config": PostgreSQLConfig(
                    dsn="postgresql://pooler:6432/db",
                    direct_dsn="postgresql://primary:5432/db",
                )
            },
            id="postgres",
        ),
    ],
)
async def test_oracle_and_postgres_queue_backends_require_native_module_and_store(
    monkeypatch: pytest.MonkeyPatch,
    backend_cls: type[Any],
    native_module: str,
    extra_package: str,
    primary_url: str,
    service_url: str,
    memory_err: str,
    bare_url: str,
    bare_err: str,
    extra_kwargs: dict[str, Any],
) -> None:
    """Oracle and PostgreSQL queue backends require their native module and validate DSNs without an injected store."""
    monkeypatch.setitem(sys.modules, native_module, None)
    reset_dependency_cache(native_module)
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            backend_cls(QueueConfig(backend_url=primary_url))
        assert exc_info.value.package == extra_package
        assert exc_info.value.install_package == extra_package
        assert extra_package in exc_info.value.hint

        with pytest.raises(MissingDependencyError) as svc_exc:
            QueueService(QueueConfig(backend_url=service_url))
        assert svc_exc.value.package == extra_package

        cfg = QueueConfig(backend_url=primary_url)
        backend = backend_cls(cfg, store=cast("Any", StatefulAsyncQueueStore()), **extra_kwargs)
        if "postgres_config" in extra_kwargs:
            assert backend.direct_dsn == "postgresql://primary:5432/db"
        service = QueueService(cfg, backend=backend)

        def ping(val: int) -> int:
            return val + 1

        service.register(task(name="ping", lane="io")(ping))
        await service.enqueue("ping", 41)
        assert await service.drain_once(("io",)) == [42]
        await service.close()

        monkeypatch.setitem(sys.modules, native_module, types.ModuleType(native_module))
        reset_dependency_cache(native_module)
        with pytest.raises(ImproperConfigurationError, match=memory_err):
            backend_cls(QueueConfig())
        with pytest.raises(ImproperConfigurationError, match=bare_err) as cfg_exc:
            backend_cls(QueueConfig(backend_url=bare_url))
        assert "executor" not in str(cfg_exc.value).lower()
    finally:
        reset_dependency_cache(native_module)


@pytest.mark.parametrize(("spec", "url"), _STORE_BACKEND_URL_CASES)
async def test_store_queue_backend_requires_native_module_and_builds_from_url(
    monkeypatch: pytest.MonkeyPatch,
    spec: _StoreBackendSpec,
    url: str,
) -> None:
    """Store-backed queue backends validate their native module and build sync/async stores from DSNs."""
    with monkeypatch.context() as missing_ctx:
        missing_ctx.setitem(sys.modules, spec.native_module, None)
        reset_dependency_cache(spec.native_module)
        try:
            with pytest.raises(MissingDependencyError) as exc_info:
                spec.backend_cls(QueueConfig(backend_url=url))
            assert exc_info.value.package == spec.extra_package
            assert exc_info.value.install_package == spec.extra_package

            with pytest.raises(MissingDependencyError) as build_exc:
                build_backend(QueueConfig(backend_url=url))
            assert build_exc.value.package == spec.extra_package
        finally:
            reset_dependency_cache(spec.native_module)

    if spec.stub_native_for_build:
        monkeypatch.setitem(sys.modules, spec.native_module, types.ModuleType(spec.native_module))
    reset_dependency_cache(spec.native_module)
    backend: Any = None
    try:
        backend = build_backend(QueueConfig(backend_url=url))
        assert isinstance(backend, spec.backend_cls)
        assert isinstance(backend.store, spec.async_store_cls)
        assert isinstance(backend.sync_store, spec.sync_store_cls)
        assert getattr(backend.store._driver.config, spec.url_attr) == url
        assert getattr(backend.sync_store._driver.config, spec.url_attr) == url
        if spec.expected_database is not None:
            assert backend.store._driver.config.database == spec.expected_database
    finally:
        if backend is not None and spec.close_after_build:
            await backend.close()
        reset_dependency_cache(spec.native_module)


@pytest.mark.parametrize(("spec", "bare_url"), _STORE_BACKEND_BARE_URL_CASES)
def test_store_queue_backend_rejects_bare_or_memory_urls(
    monkeypatch: pytest.MonkeyPatch,
    spec: _StoreBackendSpec,
    bare_url: str,
) -> None:
    """Store-backed queue backends reject empty, bare scheme, and memory:// DSNs without injected drivers or stores."""
    if spec.stub_native_for_build:
        monkeypatch.setitem(sys.modules, spec.native_module, types.ModuleType(spec.native_module))
    reset_dependency_cache(spec.native_module)
    try:
        with pytest.raises(ImproperConfigurationError, match=spec.bare_error_match):
            spec.backend_cls(QueueConfig(backend_url=bare_url))
    finally:
        reset_dependency_cache(spec.native_module)


@pytest.mark.parametrize("url", ["mysql+vertebra://user:pw@localhost/db", "mysql+pymysql://user:pw@localhost/db"])
def test_mysql_queue_backend_accepts_mysql_dialect_scheme_urls(
    monkeypatch: pytest.MonkeyPatch,
    url: str,
) -> None:
    """MySQLQueueBackend accepts explicit MySQL driver-prefixed DSNs."""
    monkeypatch.setitem(
        sys.modules, "vertebra.db.adapters.mysql._native", types.ModuleType("vertebra.db.adapters.mysql._native")
    )
    reset_dependency_cache("vertebra.db.adapters.mysql._native")
    try:
        backend = MySQLQueueBackend(QueueConfig(backend_url=url))
        assert isinstance(backend.store, AsyncMySQLQueueStore)
        assert isinstance(backend.sync_store, SyncMySQLQueueStore)
    finally:
        reset_dependency_cache("vertebra.db.adapters.mysql._native")


@pytest.mark.parametrize(("spec", "url"), _STORE_BACKEND_URL_CASES)
def test_store_queue_backend_accepts_injected_drivers_and_stores(
    monkeypatch: pytest.MonkeyPatch,
    spec: _StoreBackendSpec,
    url: str,
) -> None:
    """Store-backed queue backends bind injected drivers, stores, and configs without requiring native modules."""
    monkeypatch.setitem(sys.modules, spec.native_module, None)
    reset_dependency_cache(spec.native_module)
    try:
        cfg = spec.config_cls.from_url(url)
        async_driver = spec.async_driver_factory(cfg)
        sync_driver = spec.sync_driver_factory(cfg)
        via_drivers = spec.backend_cls(
            QueueConfig(backend_url=url),
            driver=async_driver,
            sync_driver=sync_driver,
            **{spec.config_kwarg: cfg},
        )
        assert getattr(via_drivers, spec.config_kwarg) is cfg
        assert isinstance(via_drivers.store, spec.async_store_cls)
        assert isinstance(via_drivers.sync_store, spec.sync_store_cls)
        assert via_drivers.store._driver is async_driver
        assert via_drivers.sync_store._driver is sync_driver

        store = StatefulAsyncQueueStore()
        sync_marker: Any = object()
        via_stores = spec.backend_cls(
            QueueConfig(backend_url=url),
            store=cast("Any", store),
            sync_store=sync_marker,
        )
        assert via_stores.store is cast("Any", store)
        assert via_stores.sync_store is sync_marker

        scheme = url.split("://", 1)[0]
        kind = scheme if scheme in {"mariadb", "sqlserver"} else spec.name
        via_settings = build_backend(QueueBackendSettings(kind=cast("Any", kind), store=store, sync_store=sync_marker))
        assert isinstance(via_settings, spec.backend_cls)
        assert via_settings.store is cast("Any", store)
        assert via_settings.sync_store is sync_marker
    finally:
        reset_dependency_cache(spec.native_module)


@pytest.mark.parametrize(("spec", "url"), _STORE_BACKEND_URL_CASES)
async def test_store_queue_backend_lifecycle_operations(
    spec: _StoreBackendSpec,
    url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Store-backed queue backends support enqueue, dequeue, ack, nack, DLQ, cancel_task, and QueueService drain."""
    now = [time.time()]
    monkeypatch.setattr(time, "time", lambda: now[0])
    store = StatefulAsyncQueueStore()
    cfg = QueueConfig(backend_url=url, consumer_name=f"{spec.name}-worker-1")
    backend = spec.backend_cls(cfg, store=cast("Any", store))

    ack_id = f"{spec.name}-ack-1"
    await backend.enqueue(
        TaskEnvelope(task_id=ack_id, task_name="billing.charge", lane="io", args=(100,), max_retries=2)
    )
    claimed = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1
    assert claimed[0].task_id == ack_id
    assert await backend.ack(claimed[0]) is True
    completed_rec = await backend.get_task(ack_id)
    assert isinstance(completed_rec, TaskRecord)
    assert completed_rec.status == "completed"

    nack_id = f"{spec.name}-nack-1"
    await backend.enqueue(TaskEnvelope(task_id=nack_id, task_name="billing.notify", lane="io", max_retries=2))
    first_claim = await backend.dequeue(["io"], batch_size=1)
    assert len(first_claim) == 1
    assert await backend.nack(first_claim[0], error="transient", delay_seconds=0.001) is None
    now[0] += 0.01
    second_claim = await backend.dequeue(["io"], batch_size=1)
    assert len(second_claim) == 1
    assert second_claim[0].attempt == 2
    dlq_entry = await backend.nack(second_claim[0], error="permanent", send_to_dlq=True)
    assert isinstance(dlq_entry, DeadLetterEntry)
    assert dlq_entry.dlq_id == nack_id

    cancel_id = f"{spec.name}-cancel-1"
    await backend.enqueue(TaskEnvelope(task_id=cancel_id, task_name="billing.cleanup", lane="io", max_retries=2))
    assert await backend.cancel_task(cancel_id) is True
    assert await store.get_entry_status(cancel_id) == "cancelled"
    assert await backend.dequeue(["io"], batch_size=1) == []

    service = QueueService(cfg, backend=backend)

    def ping(val: int) -> int:
        return val + 5

    service.register(task(name=f"{spec.name}_ping", lane="io")(ping))
    await service.enqueue(f"{spec.name}_ping", 37)
    assert await service.drain_once(("io",)) == [42]
    await service.close()


async def test_oracle_and_postgres_queue_stores_reap_fencing_and_sql_validation() -> None:
    """Oracle and Postgres queue stores validate table_name and fence zombie workers in reap_stale."""
    dummy_drv: Any = object()
    with pytest.raises(ValueError, match="table_name"):
        SyncOracleQueueStore(dummy_drv, table_name="bad;table")
    with pytest.raises(ValueError, match="table_name"):
        AsyncOracleQueueStore(dummy_drv, table_name="bad;table")
    with pytest.raises(ValueError, match="table_name"):
        SyncPostgresQueueStore(dummy_drv, table_name="bad;table")
    with pytest.raises(ValueError, match="table_name"):
        AsyncPostgresQueueStore(dummy_drv, table_name="bad;table")

    executed_oracle_sql: list[str] = []

    class _RecordingOracleDriver:
        def execute(self, sql: str, _params: Any = None) -> int:
            executed_oracle_sql.append(sql)
            return 1

        @contextlib.contextmanager
        def transaction(self) -> Any:
            yield

        def select_one_or_none(self, sql: str, _params: Any = None) -> dict[str, Any] | None:
            executed_oracle_sql.append(sql)
            return {
                "job_id": "ora-dlq-1",
                "queue": "io",
                "task_name": "sync_task",
                "payload": b"{}",
                "attempt": 2,
                "max_attempts": 2,
                "lease_until_ms": 0,
                "scheduled_at_ms": None,
                "headers": None,
            }

    ora_sync_sql_store = SyncOracleQueueStore(cast("Any", _RecordingOracleDriver()), table_name="custom_ora_jobs")
    assert ora_sync_sql_store.reap_stale() == 1
    assert "attempt >= max_attempts THEN 'dead_letter'" in executed_oracle_sql[0]
    assert "ELSE attempt + 1" in executed_oracle_sql[0]
    popped_ora = ora_sync_sql_store.pop_dead_letter("ora-dlq-1")
    assert popped_ora is not None
    assert popped_ora.job_id == "ora-dlq-1"
    assert any("DELETE FROM custom_ora_jobs" in s for s in executed_oracle_sql)

    store = StatefulAsyncQueueStore()
    await store.enqueue(
        QueueEntry(job_id="zombie-job", queue="io", task_name="work", payload=b"{}", attempt=1, max_attempts=2)
    )
    first_claim = await store.claim(["io"], limit=1, worker_id="worker-zombie", lease_seconds=0.0)
    assert len(first_claim) == 1
    assert first_claim[0].attempt == 1

    assert await store.reap_stale() == 1
    assert await store.ack("zombie-job", attempt=1) is False
    assert await store.nack("zombie-job", attempt=1, error="late crash") is False

    second_claim = await store.claim(["io"], limit=1, worker_id="worker-healthy", lease_seconds=0.0)
    assert len(second_claim) == 1
    assert second_claim[0].attempt == 2

    assert await store.reap_stale() == 1
    assert await store.get_entry_status("zombie-job") == "dead_letter"
    assert await store.claim(["io"], limit=1, worker_id="worker-3", lease_seconds=30.0) == []


@pytest.mark.parametrize(
    ("backend_kind", "backend_cls"),
    [("postgres", PostgreSQLQueueBackend), ("oracle", OracleQueueBackend)],
    ids=["postgres", "oracle"],
)
async def test_native_queue_store_settings_and_dlq_replay(
    backend_kind: Literal["postgres", "oracle"],
    backend_cls: type[Any],
) -> None:
    """Native Postgres and Oracle QueueBackendSettings wire store/sync_store and support DLQ replay."""
    backing_store = StatefulAsyncQueueStore()
    sync_marker: Any = object()
    native_backend = backend_cls(QueueBackendSettings(kind=backend_kind, store=backing_store, sync_store=sync_marker))
    assert native_backend.store is backing_store
    assert native_backend.sync_store is sync_marker

    await backing_store.reserve_unique_key("dedup-key-1", ttl_seconds=60.0)
    await backing_store.release_unique_key("dedup-key-1")
    env = TaskEnvelope(
        task_id="dlq-replay-task",
        task_name="sync_invoice",
        lane="io",
        max_retries=1,
        idempotency_key="dedup-key-1",
    )
    await native_backend.enqueue(env)
    claimed_batch = await native_backend.dequeue(["io"], batch_size=1)
    assert len(claimed_batch) == 1
    dlq_item = await native_backend.nack(claimed_batch[0], error="boom", send_to_dlq=True)
    assert dlq_item is not None
    dlq_listed = await native_backend.list_dlq()
    assert len(dlq_listed) == 1
    assert dlq_listed[0].dlq_id == "dlq-replay-task"

    replayed_env = await native_backend.replay_dlq(dlq_listed[0].dlq_id)
    assert replayed_env is not None
    assert replayed_env.attempt == 1
    reclaimed_after_replay = await native_backend.dequeue(["io"], batch_size=1)
    assert len(reclaimed_after_replay) == 1
    assert reclaimed_after_replay[0].task_id == "dlq-replay-task"
    await native_backend.ack(reclaimed_after_replay[0])


@pytest.mark.parametrize(("payload", "expected"), [(b'{"sum":42}', {"sum": 42}), (b"\xff\x00", b"\xff\x00")])
async def test_store_queue_result_preserves_binary_payloads(payload: bytes, expected: object) -> None:
    store = StatefulAsyncQueueStore()
    task_id = uuid.uuid4()
    await store.enqueue(QueueEntry(job_id=str(task_id), queue="default", task_name="work", payload=b"", result=payload))
    record = await StoreQueueBackend(store=store).get_task(task_id)
    assert record is not None
    assert record.result == expected


async def test_litestar_targeted_claim_requires_safe_release() -> None:
    """StoreQueueBackend rejects targeted claim_task when the store lacks both claim_job and release."""

    class _NoTargetedClaimStore:
        def __init__(self, inner: StatefulAsyncQueueStore) -> None:
            self._inner = inner

        async def enqueue(self, entry: QueueEntry) -> str:
            return await self._inner.enqueue(entry)

        async def claim(
            self,
            queues: Sequence[str],
            *,
            limit: int = 1,
            worker_id: str = "worker",
            lease_seconds: float = 30.0,
        ) -> list[QueueEntry]:
            return await self._inner.claim(queues, limit=limit, worker_id=worker_id, lease_seconds=lease_seconds)

        async def get_entry(self, job_id: str) -> QueueEntry | None:
            return await self._inner.get_entry(job_id)

        async def list_entries(self, queue: str, *, status: str | None = None, limit: int = 100) -> list[QueueEntry]:
            return await self._inner.list_entries(queue, status=status, limit=limit)

    backend = StoreQueueBackend(store=cast("Any", _NoTargetedClaimStore(StatefulAsyncQueueStore())))
    first = await backend.enqueue("first", max_retries=0)
    target = await backend.enqueue("second")

    with pytest.raises(ImproperConfigurationError, match="claim_job.*release"):
        await backend.claim_task(target.id)

    claimed = await backend.claim_many(limit=2)
    assert [(item.id, item.retry_count) for item in claimed] == [(first.id, 0), (target.id, 0)]


async def test_litestar_batch_claim_releases_a_retried_target(monkeypatch: pytest.MonkeyPatch) -> None:
    """A retry between lookup and batch claim must not change the caller's attempt."""
    store = StatefulAsyncQueueStore()
    backend = StoreQueueBackend(store=store)
    task_rec = await backend.enqueue("work", max_retries=3)
    claim_job = store.claim_job
    claim = store.claim
    monkeypatch.delattr(StatefulAsyncQueueStore, "claim_job")

    async def claim_after_retry(**kwargs: Any) -> list[QueueEntry]:
        first = await claim_job(str(task_rec.id), worker_id="competitor")
        assert first is not None
        assert await store.nack(first.job_id, attempt=first.attempt, error="retry", retry_delay_s=0.0)
        return await claim(**kwargs)

    monkeypatch.setattr(store, "claim", claim_after_retry)
    assert await backend.claim_task(task_rec.id, expected_retry_count=0) is None
    available = await claim(queues=("default",), worker_id="next")
    assert [(entry.job_id, entry.attempt) for entry in available] == [(str(task_rec.id), 2)]


async def test_litestar_store_and_shm_queue_backend_configs_and_fenced_lifecycle() -> None:
    """StoreQueueBackendConfig and SharedQueueBackendConfig are frozen and StoreQueueBackend enforces retry fencing."""
    store = StatefulAsyncQueueStore()
    notif = InMemoryAsyncNotificationSource()
    store_cfg = StoreQueueBackendConfig(store=store, notification_source=notif)
    shm_cfg = SharedQueueBackendConfig()

    store_cfg_any: Any = store_cfg
    shm_cfg_any: Any = shm_cfg
    with pytest.raises(AttributeError):
        store_cfg_any.terminal_ttl = timedelta(seconds=10)
    with pytest.raises(AttributeError):
        shm_cfg_any.max_concurrency = 99

    backend: StoreQueueBackend = store_cfg.create_backend()
    rec1 = await backend.enqueue("compute_report", args=(7,), max_retries=2)
    claimed1 = await backend.claim_task(rec1.id)
    assert claimed1 is not None
    assert claimed1.status == "running"
    assert claimed1.retry_count == 0
    assert await backend.claim_task(rec1.id) is None

    failed_retry = await backend.fail_task(rec1.id, "transient", retry=True, expected_retry_count=0)
    assert failed_retry is not None
    assert failed_retry.retry_count == 1
    assert failed_retry.status == "pending"

    claimed2 = await backend.claim_next()
    assert claimed2 is not None
    assert claimed2.id == rec1.id
    assert claimed2.retry_count == 1
    assert claimed2.status == "running"

    running_ext = await backend.list_running_external()
    assert [r.id for r in running_ext] == [rec1.id]
    assert running_ext[0].status == "running"

    completed1 = await backend.complete_task(rec1.id, expected_retry_count=claimed2.retry_count)
    assert completed1 is not None
    assert completed1.status == "completed"

    rec_fatal = await backend.enqueue("fatal_job", max_retries=3)
    claimed_fatal = await backend.claim_task(rec_fatal.id)
    assert claimed_fatal is not None
    failed_fatal = await backend.fail_task(rec_fatal.id, "unrecoverable", retry=False)
    assert failed_fatal is not None
    assert failed_fatal.status == "failed"

    await backend.enqueue("pending_job")
    await backend.enqueue("sched_job", scheduled_at=datetime.now(UTC) + timedelta(minutes=10))
    rec_cancel = await backend.enqueue("cancel_job")
    assert await backend.cancel_task(rec_cancel.id) is True

    stats = await backend.get_statistics(queue="default")
    assert stats.pending == 1
    assert stats.scheduled == 1
    assert stats.running == 0
    assert stats.completed == 1
    assert stats.failed == 1
    assert stats.cancelled == 1

    assert await backend.wait_for_wakeups(timeout=0.02) is False

    listener_ready = asyncio.Event()
    notif.listener_ready = listener_ready

    async def _emit_wakeup() -> None:
        await asyncio.wait_for(listener_ready.wait(), timeout=1.0)
        await notif.publish("vertebra_queue_wakeup", "default")

    emitter = asyncio.create_task(_emit_wakeup())
    assert await backend.wait_for_wakeups(timeout=1.0) is True
    await emitter
    await backend.close()


async def test_async_queue_store_extended_protocol_and_reservations() -> None:
    """Verify QueueEntry defaults, QueueReservation, and extended AsyncQueueStore protocol methods."""
    store = StatefulAsyncQueueStore()
    assert isinstance(store, AsyncQueueStore)

    minimal_entry = QueueEntry(job_id="job-min", queue="default", task_name="send_email", payload=b"{}")
    assert minimal_entry.priority == 0
    assert minimal_entry.expires_at_ms is None
    assert minimal_entry.completed_at_ms is None
    assert minimal_entry.worker_id is None
    assert minimal_entry.heartbeat_at_ms is None
    assert minimal_entry.result is None
    assert minimal_entry.error is None

    first_res = await store.reserve_identity("idem-forever", job_id="job-1", task_name="bill_customer")
    assert first_res is None
    contender_res = await store.reserve_identity("idem-forever", job_id="job-2", task_name="other_task")
    assert isinstance(contender_res, QueueReservation)
    assert contender_res.job_id == "job-1"
    assert contender_res.task_name == "bill_customer"
    assert await store.get_reservation("idem-forever") == contender_res

    res_any: Any = contender_res
    with pytest.raises(AttributeError):
        res_any.job_id = "mutated"

    assert await store.reset_identity("idem-forever", expected_job_id="job-wrong") is False
    assert await store.get_reservation("idem-forever") is not None

    await store.enqueue(
        QueueEntry(
            job_id="job-old-done",
            queue="q-alpha",
            task_name="t1",
            payload=b"{}",
            completed_at_ms=100,
            headers={"key": "lookup-key-1"},
        )
    )
    await store.claim_job("job-old-done", worker_id="w-0", lease_seconds=30.0)
    assert await store.ack("job-old-done", attempt=1) is True

    await store.enqueue(
        QueueEntry(
            job_id="job-active",
            queue="q-beta",
            task_name="t2",
            payload=b"{}",
            priority=5,
            headers={"key": "lookup-key-2"},
        )
    )
    await store.enqueue(
        QueueEntry(job_id="job-overdue", queue="q-beta", task_name="t3", payload=b"{}", expires_at_ms=500)
    )

    by_key = await store.get_entry_by_key("lookup-key-2")
    assert by_key is not None
    assert by_key.job_id == "job-active"
    assert await store.get_entry_by_key("lookup-key-2", queue="q-alpha") is None

    all_entries = await store.list_entries(queue=None, limit=10)
    assert [e.job_id for e in all_entries] == ["job-old-done", "job-active", "job-overdue"]
    assert len(await store.list_entries(queue=None, limit=2)) == 2

    assert await store.expire_overdue(now_ms=600) == 1
    assert await store.get_entry_status("job-overdue") == "expired"

    claimed_active = await store.claim_job("job-active", worker_id="w-1", lease_seconds=30.0)
    assert claimed_active is not None
    assert await store.assign_worker("job-active", worker_id="w-2", attempt=1) is True
    assert await store.assign_worker("job-active", worker_id="w-3", attempt=99) is False
    assert await store.touch_heartbeats(["job-active", "missing"], heartbeat_at_ms=12345) == 1
    touched_entry = await store.get_entry("job-active")
    assert touched_entry is not None
    assert touched_entry.worker_id == "w-2"
    assert touched_entry.heartbeat_at_ms == 12345

    assert await store.null_heartbeats(["job-active"]) == 1
    nulled_entry = await store.get_entry("job-active")
    assert nulled_entry is not None
    assert nulled_entry.heartbeat_at_ms is None

    assert await store.cleanup_terminal(before_ms=200) == 1
    assert await store.get_entry("job-old-done") is None
    assert await store.get_entry("job-active") is not None
    assert await store.get_reservation("idem-forever") == contender_res

    assert await store.interrupt_task("job-active", error="shutdown") is True
    interrupted = await store.get_entry("job-active")
    assert interrupted is not None
    assert interrupted.error == "shutdown"
    assert await store.get_entry_status("job-active") == "interrupted"

    assert await store.reset_identity("idem-forever", expected_job_id="job-1") is True
    assert await store.get_reservation("idem-forever") is None

    assert await store.reserve_identity("idem-uncond", job_id="job-u", task_name="t_u") is None
    assert await store.reset_identity("idem-uncond") is True


@pytest.mark.parametrize("pair_spec", _SQL_PAIR_SPECS)
async def test_sql_queue_backends_fence_other_consumers_and_release_keeps_attempt(
    pair_spec: tuple[type[Any], str, bool],
) -> None:
    """Verify a second consumer cannot settle a claim it does not own and a released task is redelivered intact."""
    backend_cls, url, dlq_reporting = pair_spec
    owner, other = _make_sql_store_pair(backend_cls, url, named_consumers=True, dlq_reporting=dlq_reporting)
    await owner.enqueue(TaskEnvelope(task_id="sql-1", task_name="work", lane="io", max_retries=1))
    claimed = await owner.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1

    assert await other.ack(claimed[0]) is False
    assert await other.nack(claimed[0], error="fenced", send_to_dlq=True) is None
    assert await owner.list_dlq() == []

    assert await owner.release(claimed[0]) is True
    reclaimed = await other.dequeue(["io"], batch_size=1)
    assert [envelope.attempt for envelope in reclaimed] == [1]
    assert await other.ack(reclaimed[0]) is True


@pytest.mark.parametrize("pair_spec", _SQL_PAIR_SPECS)
async def test_default_config_backends_get_distinct_claim_ids_and_fence_after_release(
    pair_spec: tuple[type[Any], str, bool],
) -> None:
    """Verify two default-config worker backends still fence each other after release preserves attempt."""
    backend_cls, url, dlq_reporting = pair_spec
    worker_a, worker_b = _make_sql_store_pair(backend_cls, url, dlq_reporting=dlq_reporting)
    assert worker_a.claim_id != worker_b.claim_id

    await worker_a.enqueue(TaskEnvelope(task_id="def-1", task_name="work", lane="io", max_retries=1))
    claimed_a = await worker_a.dequeue(["io"], batch_size=1)
    assert len(claimed_a) == 1

    assert await worker_a.release(claimed_a[0]) is True
    claimed_b = await worker_b.dequeue(["io"], batch_size=1)
    assert len(claimed_b) == 1
    assert claimed_b[0].attempt == claimed_a[0].attempt

    assert await worker_a.ack(claimed_a[0]) is False
    assert await worker_a.nack(claimed_a[0], error="stale", send_to_dlq=True) is None
    assert await worker_a.release(claimed_a[0]) is False
    assert await worker_b.list_dlq() == []
    assert await worker_b.ack(claimed_b[0]) is True


@pytest.mark.parametrize(
    ("corrupt_payload", "cause_type"),
    [
        pytest.param(b"{not-valid-json", msgspec.DecodeError, id="invalid-json"),
        pytest.param(b"{}", msgspec.ValidationError, id="missing-envelope-fields"),
    ],
)
def test_decode_entry_envelope_raises_on_corrupt_payload(
    corrupt_payload: bytes,
    cause_type: type[Exception],
) -> None:
    """decode_entry_envelope raises msgspec.DecodeError naming job_id and task_name instead of returning empty args."""
    entry = QueueEntry(
        job_id="job-corrupt-42",
        queue="io",
        task_name="orders.charge",
        payload=corrupt_payload,
        attempt=2,
        max_attempts=3,
    )
    with pytest.raises(msgspec.DecodeError) as exc_info:
        sql_queue_mod.decode_entry_envelope(entry, receipt_handle="job-corrupt-42:2")

    message = str(exc_info.value)
    assert "job-corrupt-42" in message
    assert "orders.charge" in message
    assert isinstance(exc_info.value.__cause__, cause_type)


async def test_sql_queue_backend_dequeue_propagates_corrupt_payload_error() -> None:
    """SQL queue backends propagate payload decode errors on dequeue instead of yielding empty-args envelopes."""
    store = StatefulAsyncQueueStore()
    await store.enqueue(
        QueueEntry(
            job_id="job-bad-row",
            queue="io",
            task_name="billing.invoice",
            payload=b"<<<corrupt>>>",
            attempt=1,
            max_attempts=3,
        )
    )
    backend = PostgreSQLQueueBackend(
        QueueConfig(backend_url="postgresql://localhost:5432/vtb"),
        store=cast("Any", store),
    )
    with pytest.raises(msgspec.DecodeError) as exc_info:
        await backend.dequeue(["io"], batch_size=1)

    message = str(exc_info.value)
    assert "job-bad-row" in message
    assert "billing.invoice" in message


def test_decode_entry_envelope_valid_payload_and_overrides() -> None:
    """decode_entry_envelope decodes valid envelopes and applies receipt_handle and attempt overrides."""
    original = TaskEnvelope(
        task_id="job-valid-7",
        task_name="emails.deliver",
        lane="io",
        args=(10, "ok"),
        kwargs={"priority": "high"},
        attempt=1,
        max_retries=5,
    )
    entry = QueueEntry(
        job_id="job-valid-7",
        queue="io",
        task_name="emails.deliver",
        payload=encode_json_bytes(original),
        attempt=3,
        max_attempts=5,
    )

    plain = sql_queue_mod.decode_entry_envelope(entry)
    assert plain.task_id == "job-valid-7"
    assert plain.attempt == 1
    assert plain.receipt_handle is None

    with_handle = sql_queue_mod.decode_entry_envelope(entry, receipt_handle="job-valid-7:3")
    assert with_handle.attempt == 3
    assert with_handle.receipt_handle == "job-valid-7:3"
    assert with_handle.args == (10, "ok")
    assert with_handle.kwargs == {"priority": "high"}

    with_both = sql_queue_mod.decode_entry_envelope(entry, receipt_handle="custom:9", attempt_override=9)
    assert with_both.attempt == 9
    assert with_both.receipt_handle == "custom:9"

    with_attempt_only = sql_queue_mod.decode_entry_envelope(entry, attempt_override=4)
    assert with_attempt_only.attempt == 4
    assert with_attempt_only.receipt_handle is None


@pytest.mark.parametrize("payload_kind", ["bytes", "bytearray", "memoryview", "str"])
def test_decode_envelope_bytes_and_entry_accept_buffer_and_str(
    payload_kind: Literal["bytes", "bytearray", "memoryview", "str"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """decode_envelope_bytes and decode_entry_envelope decode buffer and str payloads in a single pass."""
    original = TaskEnvelope(
        task_id="job-buf-1",
        task_name="orders.sync",
        lane="io",
        args=(10, "ok"),
        kwargs={"priority": "high"},
        attempt=2,
        max_retries=4,
    )
    payload = _to_payload_variant(encode_json_bytes(original), payload_kind)
    monkeypatch.setattr(msgspec, "convert", _forbid_convert)

    decoded = sql_queue_mod.decode_envelope_bytes(payload)
    assert isinstance(decoded, TaskEnvelope)
    assert decoded == original

    entry = QueueEntry(
        job_id="job-buf-1",
        queue="io",
        task_name="orders.sync",
        payload=cast("Any", payload),
        attempt=3,
        max_attempts=4,
    )
    from_entry = sql_queue_mod.decode_entry_envelope(entry, receipt_handle="job-buf-1:3")
    assert isinstance(from_entry, TaskEnvelope)
    assert from_entry.attempt == 3
    assert from_entry.receipt_handle == "job-buf-1:3"


@pytest.mark.parametrize(
    ("raw_corrupt", "payload_kind", "expected_exc"),
    [
        pytest.param(b"{not-valid-json", "bytes", msgspec.DecodeError, id="bytes-corrupt"),
        pytest.param(b"{not-valid-json", "bytearray", msgspec.DecodeError, id="bytearray-corrupt"),
        pytest.param(b"{not-valid-json", "memoryview", msgspec.DecodeError, id="memoryview-corrupt"),
        pytest.param(b"{not-valid-json", "str", msgspec.DecodeError, id="str-corrupt"),
        pytest.param(b"{}", "bytes", msgspec.ValidationError, id="bytes-missing-fields"),
        pytest.param(b"{}", "bytearray", msgspec.ValidationError, id="bytearray-missing-fields"),
        pytest.param(b"{}", "memoryview", msgspec.ValidationError, id="memoryview-missing-fields"),
        pytest.param(b"{}", "str", msgspec.ValidationError, id="str-missing-fields"),
    ],
)
def test_decode_envelope_bytes_and_entry_reject_corrupt_or_incomplete_payload(
    raw_corrupt: bytes,
    payload_kind: Literal["bytes", "bytearray", "memoryview", "str"],
    expected_exc: type[Exception],
) -> None:
    """decode_envelope_bytes and decode_entry_envelope raise DecodeError on corrupt JSON or missing fields."""
    bad_payload = _to_payload_variant(raw_corrupt, payload_kind)
    with pytest.raises(expected_exc):
        sql_queue_mod.decode_envelope_bytes(bad_payload)

    entry = QueueEntry(
        job_id="job-bad-buf",
        queue="io",
        task_name="orders.sync",
        payload=cast("Any", bad_payload),
        attempt=1,
        max_attempts=3,
    )
    with pytest.raises(msgspec.DecodeError) as exc_info:
        sql_queue_mod.decode_entry_envelope(entry)
    assert isinstance(exc_info.value.__cause__, expected_exc)


@pytest.mark.parametrize("payload_kind", ["bytes", "bytearray", "memoryview", "str"])
@pytest.mark.parametrize("result_kind", ["bytes", "bytearray", "memoryview"])
def test_queue_service_coerce_task_record_single_pass_buffer_and_str(
    payload_kind: Literal["bytes", "bytearray", "memoryview", "str"],
    result_kind: Literal["bytes", "bytearray", "memoryview"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """QueueService._coerce_task_record decodes buffer/str payloads and buffer results in a single pass."""
    monkeypatch.setattr(msgspec, "convert", _forbid_convert)
    envelope = TaskEnvelope(
        task_id="svc-rec-1",
        task_name="reports.generate",
        lane="io",
        args=("q1",),
        kwargs={"format": "csv"},
        enqueued_at=42.5,
        idempotency_key="idem-42",
    )
    raw_row = {
        "task_id": "svc-rec-1",
        "status": "completed",
        "lane": "io",
        "payload": _to_payload_variant(encode_json_bytes(envelope), payload_kind),
        "result": _to_payload_variant(b'{"rows": 12}', result_kind),
    }
    record = QueueService._coerce_task_record(raw_row)
    assert record.envelope == envelope
    assert record.task_name == "reports.generate"
    assert record.idempotency_key == "idem-42"
    assert record.enqueued_at == 42.5
    assert record.result == {"rows": 12}

    raw_non_json = {
        "task_id": "svc-rec-2",
        "status": "completed",
        "lane": "io",
        "payload": _to_payload_variant(b"{corrupt", payload_kind),
        "result": _to_payload_variant(b"opaque-binary-result", result_kind),
    }
    fallback_record = QueueService._coerce_task_record(raw_non_json)
    assert fallback_record.envelope is None
    assert fallback_record.result == b"opaque-binary-result"


@pytest.mark.parametrize(
    ("envelope_metadata", "entry_metadata", "expected_metadata"),
    [
        ({}, {}, {}),
        ({"region": "us-east"}, {}, {"region": "us-east"}),
        ({}, {"tenant": "acme", "priority_tier": "gold"}, {"tenant": "acme", "priority_tier": "gold"}),
        ({"region": "us-east"}, {"region": "eu-west", "tenant": "acme"}, {"region": "eu-west", "tenant": "acme"}),
    ],
    ids=["both-empty", "envelope-only", "store-only", "store-overlay"],
)
def test_sql_queue_metadata_conversion_and_store_merge(
    envelope_metadata: dict[str, Any],
    entry_metadata: dict[str, Any],
    expected_metadata: dict[str, Any],
) -> None:
    """SQL queue entry/envelope/record helpers copy and merge metadata cleanly."""
    envelope = TaskEnvelope(
        task_id="sql-meta-1",
        task_name="orders.process",
        lane="io",
        metadata=envelope_metadata,
    )
    converted = sql_queue_mod.envelope_to_queue_entry(envelope)
    assert converted.metadata == envelope_metadata

    stored_entry = msgspec.structs.replace(converted, metadata=entry_metadata)
    decoded = sql_queue_mod.decode_entry_envelope(stored_entry, receipt_handle="sql-meta-1:1")
    assert decoded.metadata == expected_metadata
    assert decoded.receipt_handle == "sql-meta-1:1"

    record = sql_queue_mod._entry_to_task_record(stored_entry)
    assert record.metadata == expected_metadata
    assert record.envelope is not None
    assert record.envelope.metadata == expected_metadata


@pytest.mark.parametrize("target", ["memory", "file"], ids=["memory", "file"])
async def test_duckdb_queue_backend_end_to_end_lifecycle(
    target: Literal["memory", "file"],
    tmp_path: Path,
) -> None:
    """DuckDBQueueBackend shares :memory: and file databases across sync/async with threads=1."""
    assert "CREATE TABLE IF NOT EXISTS vertebra_queue_jobs" in DUCKDB_QUEUE_DDL
    db_file = tmp_path / "q.duckdb"
    db_path = ":memory:" if target == "memory" else str(db_file)
    url = "duckdb:///:memory:" if target == "memory" else f"duckdb:///{db_file}"
    backend = DuckDBQueueBackend(
        QueueConfig(backend_url=url, consumer_name="duckdb-worker-1"),
        duckdb_config=DuckDBConfig(path=db_path, database=db_path, threads=1),
    )
    try:
        sync_env = TaskEnvelope(
            task_id="duck-sync-1",
            task_name="jobs.sync",
            lane="io",
            max_retries=2,
            metadata={"tenant": "acme", "nested": {"step": 1}},
        )
        assert backend.enqueue_sync(sync_env).task_id == "duck-sync-1"

        claimed_sync = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed_sync) == 1
        assert claimed_sync[0].metadata == {"tenant": "acme", "nested": {"step": 1}}

        assert await backend.request_cancel("duck-sync-1") is True
        hb = await backend.heartbeat(claimed_sync[0])
        assert hb == QueueHeartbeatResult(
            touched_job_ids=frozenset({"duck-sync-1"}),
            cancel_requested_job_ids=frozenset({"duck-sync-1"}),
        )
        assert await backend.ack(claimed_sync[0]) is True

        completed_rec = await backend.get_task("duck-sync-1")
        assert isinstance(completed_rec, TaskRecord)
        assert completed_rec.status == "completed"
        assert completed_rec.metadata == {"tenant": "acme", "nested": {"step": 1}}

        async_env = TaskEnvelope(
            task_id="duck-async-1",
            task_name="jobs.async",
            lane="io",
            max_retries=2,
            metadata={"tenant": "globex", "tags": ["urgent"]},
        )
        await backend.enqueue(async_env)
        first_claim = await backend.dequeue(["io"], batch_size=1)
        assert len(first_claim) == 1
        assert first_claim[0].metadata == {"tenant": "globex", "tags": ["urgent"]}

        assert await backend.nack(first_claim[0], error=RuntimeError("transient"), delay_seconds=0.0) is None
        second_claim = await backend.dequeue(["io"], batch_size=1)
        assert len(second_claim) == 1
        assert second_claim[0].attempt == 2
        assert second_claim[0].metadata == {"tenant": "globex", "tags": ["urgent"]}

        dlq_entry = await backend.nack(second_claim[0], error="permanent", send_to_dlq=True)
        assert isinstance(dlq_entry, DeadLetterEntry)
        assert dlq_entry.dlq_id == "duck-async-1"
        assert len(await backend.list_dlq()) == 1

        replayed = await backend.replay_dlq("duck-async-1")
        assert replayed is not None
        assert replayed.attempt == 1
        reclaimed = await backend.dequeue(["io"], batch_size=1)
        assert len(reclaimed) == 1
        assert await backend.ack(reclaimed[0]) is True
    finally:
        await backend.close()

    if target == "file":
        assert db_file.exists()


async def test_duckdb_queue_backend_settings_injection_and_native_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DuckDBQueueBackend validates native module, unpacks settings, resolves DSNs, and preserves caller resources."""
    assert _resolve_duckdb_config(None).resolved_path() == ":memory:"
    assert _resolve_duckdb_config("duckdb:///:memory:").resolved_path() == ":memory:"
    assert _resolve_duckdb_config("duckdb:///tmp/vtb_test.duckdb").resolved_path() == "tmp/vtb_test.duckdb"
    assert _resolve_duckdb_config("/tmp/vtb_test.duckdb").resolved_path() == "/tmp/vtb_test.duckdb"
    with pytest.raises(ImproperConfigurationError, match="DuckDBQueueBackend requires"):
        _resolve_duckdb_config("postgres://localhost/db")

    with monkeypatch.context() as missing_ctx:
        missing_ctx.setitem(sys.modules, "vertebra.db.adapters.duckdb._native", None)
        reset_dependency_cache("vertebra.db.adapters.duckdb._native")
        try:
            with pytest.raises(MissingDependencyError) as exc_info:
                DuckDBQueueBackend(QueueConfig(backend_url="duckdb:///:memory:"))
            assert exc_info.value.package == "vertebra-core[duckdb]"
            assert exc_info.value.install_package == "vertebra-core[duckdb]"
        finally:
            reset_dependency_cache("vertebra.db.adapters.duckdb._native")

    reset_dependency_cache("vertebra.db.adapters.duckdb._native")
    with pytest.raises(ImproperConfigurationError):
        DuckDBQueueBackend(QueueConfig(backend_url="postgres://localhost/db"))

    cfg = DuckDBConfig(database=":memory:", threads=1)
    async_driver = AsyncDuckDBDriver(cfg)
    sync_driver = SyncDuckDBDriver(cfg, _client=async_driver._require_client().to_sync())
    try:
        via_drivers = DuckDBQueueBackend(
            QueueConfig(backend_url="duckdb:///:memory:"),
            duckdb_config=cfg,
            driver=async_driver,
            sync_driver=sync_driver,
        )
        assert via_drivers.duckdb_config is cfg
        assert isinstance(via_drivers.store, AsyncDuckDBQueueStore)
        assert isinstance(via_drivers.sync_store, SyncDuckDBQueueStore)
        assert via_drivers.store._driver is async_driver
        assert via_drivers.sync_store._driver is sync_driver

        await via_drivers.enqueue(TaskEnvelope(task_id="drv-1", task_name="t.drv", lane="io"))
        await via_drivers.close()
        assert async_driver.closed is False
        assert sync_driver.closed is False
        assert await via_drivers.store.get_entry("drv-1") is not None

        async_store = AsyncDuckDBQueueStore(async_driver)
        sync_store = SyncDuckDBQueueStore(sync_driver)
        via_settings = build_backend(
            QueueBackendSettings(kind=cast("Any", "duckdb"), store=async_store, sync_store=sync_store)
        )
        assert isinstance(via_settings, DuckDBQueueBackend)
        assert via_settings.store is async_store
        assert via_settings.sync_store is sync_store
        await via_settings.close()
        assert async_driver.closed is False
    finally:
        await async_driver.close()
        sync_driver._closed = True
        sync_driver._bind_client(None)


@pytest.mark.parametrize(
    "ddl", [mssql_queue_mod.MSSQL_QUEUE_DDL, mysql_queue_mod.MYSQL_QUEUE_DDL], ids=["mssql", "mysql"]
)
@pytest.mark.parametrize(
    "col",
    [
        "job_id",
        "queue",
        "max_attempts",
        "scheduled_at_ms",
        "lease_until_ms",
        "worker_id",
        "headers",
        "metadata",
        "cancel_requested",
        "created_at_ms",
        "vertebra_queue_unique_keys",
    ],
)
def test_sql_backends_ddl_contains_required_column(ddl: str, col: str) -> None:
    """Verify MSSQL and MySQL DDL exports include every required queue store column and table."""
    assert col in ddl


async def test_sql_backends_ddl_parity_owned_drivers_and_zero_delay_nack() -> None:
    """Verify MSSQL/MySQL DDL exports match store schema, caller drivers stay open on close, and delay=0.0 is preserved."""
    assert "_SqlQueueBackendBase" not in sql_queue_mod.__all__
    assert "UPDLOCK, READPAST, ROWLOCK" in mssql_queue_mod.CLAIM_MSSQL_JOBS_SQL
    assert "lease_until_ms" in mssql_queue_mod.CLAIM_MSSQL_JOBS_SQL
    assert "FOR UPDATE SKIP LOCKED" in mysql_queue_mod.CLAIM_MYSQL_JOBS_SQL
    assert "lease_until_ms" in mysql_queue_mod.CLAIM_MYSQL_JOBS_SQL

    mongo_cfg = MongoDBConfig(url="mongodb://localhost:27017/app", database="app")
    mongo_async = AsyncMongoDBDriver(mongo_cfg)
    mongo_sync = SyncMongoDBDriver(mongo_cfg)
    mongo_backend = MongoDBQueueBackend(
        QueueConfig(backend_url="mongodb://localhost:27017/app"),
        driver=mongo_async,
        sync_driver=mongo_sync,
    )
    await mongo_backend.close()
    assert mongo_async.closed is False and mongo_sync.closed is False
    await mongo_async.close()
    mongo_sync.close()

    mssql_cfg = MSSQLConfig.from_url("mssql://sa:pw@localhost/db")
    mssql_async = AsyncMSSQLDriver(mssql_cfg)
    mssql_sync = SyncMSSQLDriver(mssql_cfg)
    mssql_backend = MSSQLQueueBackend(
        QueueConfig(backend_url="mssql://sa:pw@localhost/db"),
        driver=mssql_async,
        sync_driver=mssql_sync,
    )
    await mssql_backend.close()
    assert mssql_async.closed is False and mssql_sync.closed is False

    mysql_cfg = MySQLConfig.from_url("mysql://user:pw@localhost/db")
    mysql_async = AsyncMySQLDriver(mysql_cfg)
    mysql_sync = SyncMySQLDriver(mysql_cfg)
    mysql_backend = MySQLQueueBackend(
        QueueConfig(backend_url="mysql://user:pw@localhost/db"),
        driver=mysql_async,
        sync_driver=mysql_sync,
    )
    await mysql_backend.close()
    assert mysql_async.closed is False and mysql_sync.closed is False

    recorded_delays: list[float | None] = []

    class _ZeroDelayStore(StatefulAsyncQueueStore):
        async def nack(
            self,
            job_id: str,
            *,
            attempt: int,
            error: str,
            retry_delay_s: float | None = None,
            worker_id: str | None = None,
        ) -> bool:
            recorded_delays.append(retry_delay_s)
            return await super().nack(
                job_id, attempt=attempt, error=error, retry_delay_s=retry_delay_s, worker_id=worker_id
            )

    zero_backend = MySQLQueueBackend(
        QueueConfig(backend_url="mysql://user:pw@localhost/db"), store=cast("Any", _ZeroDelayStore())
    )
    await zero_backend.enqueue(TaskEnvelope(task_id="zero-nack-1", task_name="t.zero", lane="io", max_retries=3))
    claimed = await zero_backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1
    await zero_backend.nack(claimed[0], error="retry-now", delay_seconds=0.0)
    assert recorded_delays == [0.0]


@pytest.mark.parametrize(
    ("backend_cls", "url"),
    [
        pytest.param(PostgreSQLQueueBackend, "postgresql://localhost:5432/vtb", id="postgres"),
        pytest.param(MySQLQueueBackend, "mysql://user:pw@localhost/db", id="mysql"),
        pytest.param(MSSQLQueueBackend, "mssql://sa:pw@localhost/db", id="mssql"),
        pytest.param(OracleQueueBackend, "oracle://localhost:1521/FREEPDB1", id="oracle"),
        pytest.param(SpannerQueueBackend, "spanner://projects/p/instances/i/databases/d", id="spanner"),
        pytest.param(MongoDBQueueBackend, "mongodb://localhost:27017/app", id="mongodb"),
        pytest.param(SQLiteQueueBackend, "sqlite:///:memory:", id="sqlite"),
        pytest.param(DuckDBQueueBackend, "duckdb:///:memory:", id="duckdb"),
    ],
)
async def test_sql_nosql_backends_preserve_caller_owned_stores_on_close(
    backend_cls: type[Any],
    url: str,
) -> None:
    """Calling close() on any SQL/NoSQL queue backend never closes caller-injected stores."""
    closed_calls: list[str] = []

    class _SpyAsyncStore(StatefulAsyncQueueStore):
        async def aclose(self) -> None:
            closed_calls.append("async")

    class _SpySyncStore:
        def close(self) -> None:
            closed_calls.append("sync")

    async_store = _SpyAsyncStore()
    sync_store = _SpySyncStore()
    backend = backend_cls(
        QueueConfig(backend_url=url), store=cast("Any", async_store), sync_store=cast("Any", sync_store)
    )
    assert backend.store is async_store
    assert backend.sync_store is sync_store

    await backend.close()
    assert closed_calls == []


@pytest.mark.parametrize(
    ("backend_mod", "backend_cls", "async_drv_name", "sync_drv_name", "native_module", "url"),
    [
        pytest.param(
            postgres_queue_mod,
            PostgreSQLQueueBackend,
            "AsyncPostgreSQLDriver",
            "SyncPostgreSQLDriver",
            "vertebra.db.adapters.postgres._native",
            "postgresql://localhost:5432/vtb",
            id="postgres",
        ),
        pytest.param(
            mysql_queue_mod,
            MySQLQueueBackend,
            "AsyncMySQLDriver",
            "SyncMySQLDriver",
            "vertebra.db.adapters.mysql._native",
            "mysql://user:pw@localhost/db",
            id="mysql",
        ),
        pytest.param(
            mssql_queue_mod,
            MSSQLQueueBackend,
            "AsyncMSSQLDriver",
            "SyncMSSQLDriver",
            "vertebra.db.adapters.mssql._native",
            "mssql://sa:pw@localhost/db",
            id="mssql",
        ),
        pytest.param(
            oracle_queue_mod,
            OracleQueueBackend,
            "AsyncOracleDriver",
            "SyncOracleDriver",
            "vertebra.db.adapters.oracle._native",
            "oracle://localhost:1521/FREEPDB1",
            id="oracle",
        ),
        pytest.param(
            spanner_queue_mod,
            SpannerQueueBackend,
            "AsyncSpannerDriver",
            "SyncSpannerDriver",
            "vertebra.db.adapters.spanner._native",
            "spanner://projects/p/instances/i/databases/d",
            id="spanner",
        ),
        pytest.param(
            mongodb_queue_mod,
            MongoDBQueueBackend,
            "AsyncMongoDBDriver",
            "SyncMongoDBDriver",
            "vertebra.db.adapters.mongodb._native",
            "mongodb://localhost:27017/app",
            id="mongodb",
        ),
    ],
)
async def test_remote_queue_backends_defer_sync_driver_and_close_owned_pools(
    monkeypatch: pytest.MonkeyPatch,
    backend_mod: types.ModuleType,
    backend_cls: type[Any],
    async_drv_name: str,
    sync_drv_name: str,
    native_module: str,
    url: str,
) -> None:
    """Remote queue backends defer Sync*Driver creation until first sync access and close owned pools idempotently."""
    monkeypatch.setitem(sys.modules, native_module, types.ModuleType(native_module))
    reset_dependency_cache(native_module)

    async_created: list[Any] = []
    sync_created: list[Any] = []
    closed_events: list[str] = []

    class _FakeAsyncDriver:
        def __init__(self, cfg: Any) -> None:
            self.config = cfg
            self.dialect = getattr(cfg, "dialect", "googlesql")
            async_created.append(self)

        async def close(self) -> None:
            closed_events.append("async")

        async def aclose(self) -> None:
            closed_events.append("async")

    class _FakeSyncDriver:
        def __init__(self, cfg: Any) -> None:
            self.config = cfg
            self.dialect = getattr(cfg, "dialect", "googlesql")
            sync_created.append(self)

        def close(self) -> None:
            closed_events.append("sync")

    monkeypatch.setattr(backend_mod, async_drv_name, _FakeAsyncDriver)
    monkeypatch.setattr(backend_mod, sync_drv_name, _FakeSyncDriver)

    try:
        async_only = backend_cls(QueueConfig(backend_url=url))
        assert len(async_created) == 1 and len(sync_created) == 0
        assert async_only.store is not None
        await async_only.close()
        assert len(sync_created) == 0 and closed_events == ["async"]
        await async_only.close()
        assert closed_events == ["async"]

        closed_events.clear()
        both = backend_cls(QueueConfig(backend_url=url))
        assert len(async_created) == 2 and len(sync_created) == 0
        first_sync = both.sync_store
        assert first_sync is not None and first_sync is both.sync_store
        assert len(sync_created) == 1
        await both.close()
        assert closed_events == ["async", "sync"]
        await both.close()
        assert closed_events == ["async", "sync"]
    finally:
        reset_dependency_cache(native_module)


@pytest.mark.parametrize("backend_cls", [SQLiteQueueBackend, DuckDBQueueBackend], ids=["sqlite", "duckdb"])
async def test_embedded_queue_backends_concurrent_schema_ready_and_failure_recovery(
    backend_cls: type[Any],
) -> None:
    """Concurrent enqueue() calls run ensure_schema() once and recover cleanly if the first attempt fails."""
    ensure_calls = 0
    fail_once = True
    ensure_started = asyncio.Event()
    ensure_release = asyncio.Event()

    class _SlowSchemaAsyncStore(StatefulAsyncQueueStore):
        async def ensure_schema(self) -> None:
            nonlocal ensure_calls, fail_once
            ensure_calls += 1
            if fail_once:
                fail_once = False
                msg = "transient ddl failure"
                raise RuntimeError(msg)
            ensure_started.set()
            await ensure_release.wait()

    backend = backend_cls(store=cast("Any", _SlowSchemaAsyncStore()), auto_create_schema=True)
    with pytest.raises(RuntimeError, match="transient ddl failure"):
        await backend.enqueue(TaskEnvelope(task_id="fail-1", task_name="t.fail", lane="io"))
    assert ensure_calls == 1

    envelopes = [TaskEnvelope(task_id=f"conc-{idx}", task_name="t.conc", lane="io") for idx in range(16)]
    tasks = [asyncio.create_task(backend.enqueue(env)) for env in envelopes]
    await asyncio.wait_for(ensure_started.wait(), timeout=2.0)
    ensure_release.set()
    await asyncio.gather(*tasks)
    assert ensure_calls == 2

    await backend.enqueue(TaskEnvelope(task_id="after-ready", task_name="t.after", lane="io"))
    assert ensure_calls == 2

    sync_ensure_calls = 0

    class _SlowSchemaSyncStore:
        def ensure_schema(self) -> None:
            nonlocal sync_ensure_calls
            sync_ensure_calls += 1

        def enqueue(self, entry: QueueEntry) -> str:
            return entry.job_id

    sync_backend = backend_cls(sync_store=cast("Any", _SlowSchemaSyncStore()), auto_create_schema=True)

    def _enqueue_one(idx: int) -> str:
        return str(
            sync_backend.enqueue_sync(TaskEnvelope(task_id=f"sync-{idx}", task_name="t.sync", lane="io")).task_id
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(_enqueue_one, range(16)))
    assert len(results) == 16 and sync_ensure_calls == 1


async def test_sql_base_helpers_and_fallback_branches() -> None:
    """sql.py helpers and _SqlQueueBackendBase cover corrupt decode, fallback heartbeat/cancel/purge/retry."""
    env = _make_envelope(task_id="sql-1", idempotency_key="k1", queue="orders", metadata={"a": 1})
    entry = envelope_to_queue_entry(env)
    assert entry.headers["idempotency_key"] == "k1" and entry.headers["queue"] == "orders"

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

    assert (
        await _DummySqlBackend(store=_MinimalFallbackSqlStore(heartbeat_return=None)).heartbeat(["a"])
    ).missed_job_ids == frozenset({"a"})
    assert (
        await _DummySqlBackend(store=_MinimalFallbackSqlStore(heartbeat_return=0)).heartbeat(["a"])
    ).missed_job_ids == frozenset({"a"})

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
    assert await backend.replay_dlq("dlq-1") is not None and store.released_unique == ["idem-dlq"]
    assert await backend.replay_dlq("absent") is None

    assert await backend.get_task("sql-1") is not None
    assert await backend.get_task("absent") is None
    recs, total = await backend.list_tasks(queue="orders", task_name="demo.work", key="k1")
    assert total == 1 and isinstance(recs[0], TaskRecord)
    assert (await backend.get_statistics(queue="orders"))["total"] == 1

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
    assert "sq-1" in (await sq_backend.heartbeat(claimed[0], lease_seconds=5.0)).touched_job_ids
    assert await sq_backend.ack(claimed[0], result={"answer": 42}) is True
    res = await sq_backend.aget_result("sq-1")
    assert res is not None and res.result == {"answer": 42}
    await sq_backend.astore_result(TaskResultRecord(task_id="sq-1", status="completed", result=b"opaque"))

    await sq_backend.enqueue(_make_envelope(task_id="sq-2", lane="io", max_retries=1))
    c2 = await sq_backend.dequeue(["io"], batch_size=1)
    dlq = await sq_backend.nack(c2[0], error="bad payload", send_to_dlq=True)
    assert dlq is not None and len(await sq_backend.list_dlq()) == 1
    assert await sq_backend.replay_dlq(dlq.dlq_id) is not None
    assert await sq_backend.retry_task("missing") is None
    assert await sq_backend.cancel_task("sq-2") is True
    assert await sq_backend.cancel_task("missing", include_running=True) is False
    assert await sq_backend.reap_stale() == 0
    assert await sq_backend.promote_scheduled(now=time.time()) == 0
    assert await sq_backend.purge_terminal(older_than_seconds=0.0, limit=10) >= 0

    assert await sq_backend.acquire_lease("sq-cron", "w1", 10.0, slot="s1") is not None
    assert await sq_backend.renew_lease("sq-cron", "w1", 20.0, slot="s2") is not None
    assert await sq_backend.release_lease("sq-cron", "w1") is True
    assert sq_backend.reserve_identity_sync("sq-id", "t1") is True
    assert await sq_backend.has_identity("sq-id") is True
    assert await sq_backend.reset_identity("sq-id", expected_task_id="t1") is True

    ev_sync = sq_backend.append_event_sync("sq-1", "started", {"step": 1})
    ev_async = await sq_backend.append_event("sq-1", "finished", b"done")
    assert ev_sync["event_type"] == "started" and ev_async["event_type"] == "finished"
    assert len(await sq_backend.list_events("sq-1")) == 2
    await sq_backend.close()

    sync_sq_drv = SyncSQLiteDriver(SQLiteConfig(path=":memory:"))
    assert SQLiteQueueBackend(driver=sync_sq_drv).sqlite_config == sync_sq_drv.config
    assert SQLiteQueueBackend(store=SyncSQLiteQueueStore(sync_sq_drv)).sync_store is not None
    sync_sq_drv.close()

    async_sq_drv = AsyncSQLiteDriver(SQLiteConfig(path=":memory:"))
    assert SQLiteQueueBackend(store=AsyncSQLiteQueueStore(async_sq_drv)).store is not None
    await async_sq_drv.close()

    with pytest.raises(ImproperConfigurationError, match="DuckDBQueueBackend requires"):
        DuckDBQueueBackend("postgres://localhost/db")

    ddb_backend = DuckDBQueueBackend.from_settings(
        QueueConfig(backend_url="duckdb:///:memory:", visibility_timeout_seconds=1.0),
        duckdb_config=DuckDBConfig(path=":memory:", database=":memory:", threads=1),
    )
    assert ddb_backend.dsn == "duckdb:///:memory:"
    await ddb_backend.ensure_schema()

    assert ddb_backend.enqueue_sync(_make_envelope(task_id="ddb-1", lane="io", max_retries=2)).task_id == "ddb-1"
    dc1 = await ddb_backend.dequeue(["io"], batch_size=1)
    assert len(dc1) == 1
    assert await ddb_backend.nack(dc1[0], error=ValueError("retry"), delay_seconds=0.0) is None
    assert await ddb_backend.promote_scheduled(now=time.time() + 5.0) >= 0
    dc2 = await ddb_backend.dequeue(["io"], batch_size=1)
    assert len(dc2) == 1
    assert await ddb_backend.nack(dc2[0], error="dead", send_to_dlq=True) is not None
    assert await ddb_backend.reap_stale() == 0
    assert await ddb_backend.acquire_lease("ddb-lease", "w1", 10.0) is not None
    assert await ddb_backend.release_lease("ddb-lease", "w1") is True
    await ddb_backend.close()

    sync_ddb = SyncDuckDBDriver(DuckDBConfig(path=":memory:", database=":memory:", threads=1))
    assert DuckDBQueueBackend(driver=sync_ddb).duckdb_config == sync_ddb.config
    assert DuckDBQueueBackend(store=SyncDuckDBQueueStore(sync_ddb)).sync_store is not None
    sync_ddb.close()

    async_ddb = AsyncDuckDBDriver(DuckDBConfig(path=":memory:", database=":memory:", threads=1))
    assert DuckDBQueueBackend(store=AsyncDuckDBQueueStore(async_ddb)).store is not None
    await async_ddb.close()


def test_redis_and_valkey_queue_backend_requires_native_and_host(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """RedisQueueBackend and ValkeyQueueBackend require their native modules and valid host URLs."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.redis._native", None)
    reset_dependency_cache("vertebra.db.adapters.redis._native")
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            RedisQueueBackend(QueueConfig(backend_url="redis://localhost:6379/0"))
        assert exc_info.value.package == "vertebra-core[redis]"
        assert exc_info.value.install_package == "vertebra-core[redis]"
    finally:
        monkeypatch.delitem(sys.modules, "vertebra.db.adapters.redis._native", raising=False)
        reset_dependency_cache("vertebra.db.adapters.redis._native")

    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.valkey._native", None)
    reset_dependency_cache("vertebra.db.adapters.valkey._native")
    try:
        with pytest.raises(MissingDependencyError) as svc_exc:
            QueueService(QueueConfig(backend_url="valkey://localhost:6379/0"))
        assert svc_exc.value.package == "vertebra-core[valkey]"

        fake = FakeRedisStreamClient()
        assert isinstance(fake, AsyncRESPStreamClient)
        assert ValkeyQueueBackend(client=fake).client is fake
    finally:
        monkeypatch.delitem(sys.modules, "vertebra.db.adapters.valkey._native", raising=False)
        reset_dependency_cache("vertebra.db.adapters.valkey._native")

    with pytest.raises(ImproperConfigurationError, match="has no host"):
        ValkeyQueueBackend(QueueConfig(backend_url="valkey:///0"))
    fake = FakeRedisStreamClient()
    assert RedisQueueBackend(client=fake).client is fake
    with pytest.raises(ImproperConfigurationError, match="has no host"):
        RedisQueueBackend(QueueConfig(backend_url="redis:///0"))


@pytest.mark.parametrize(
    ("backend_cls", "url", "valid", "expected_err"),
    [
        pytest.param(RedisQueueBackend, "redis://127.0.0.1:6379/0", True, None, id="redis-tcp"),
        pytest.param(RedisQueueBackend, "rediss://127.0.0.1:6380/0", True, None, id="redis-tls"),
        pytest.param(RedisQueueBackend, "unix:///tmp/redis.sock", True, None, id="redis-unix"),
        pytest.param(RedisQueueBackend, "memory://", False, "does not support memory://", id="redis-memory"),
        pytest.param(
            RedisQueueBackend,
            "valkey://localhost:6379/0",
            False,
            "valkey:// URLs are not supported by RedisQueueBackend",
            id="redis-rejects-valkey",
        ),
        pytest.param(
            RedisQueueBackend,
            "valkeys://localhost:6380/0",
            False,
            "valkey:// URLs are not supported by RedisQueueBackend",
            id="redis-rejects-valkeys",
        ),
        pytest.param(ValkeyQueueBackend, "valkey://127.0.0.1:6379/0", True, None, id="valkey-tcp"),
        pytest.param(ValkeyQueueBackend, "valkeys://127.0.0.1:6380/0", True, None, id="valkey-tls"),
        pytest.param(ValkeyQueueBackend, "unix:///tmp/valkey.sock", True, None, id="valkey-unix"),
        pytest.param(ValkeyQueueBackend, "memory://", False, "does not support memory://", id="valkey-memory"),
        pytest.param(
            ValkeyQueueBackend,
            "redis://localhost:6379/0",
            False,
            "redis:// URLs are not supported by ValkeyQueueBackend",
            id="valkey-rejects-redis",
        ),
        pytest.param(
            ValkeyQueueBackend,
            "rediss://localhost:6380/0",
            False,
            "redis:// URLs are not supported by ValkeyQueueBackend",
            id="valkey-rejects-rediss",
        ),
    ],
)
def test_redis_and_valkey_queue_backend_url_schemes(
    backend_cls: type[Any],
    url: str,
    valid: bool,
    expected_err: str | None,
) -> None:
    """Redis and Valkey queue backends accept native + unix schemes and reject memory:// and cross-scheme URLs."""
    if valid:
        backend = backend_cls(QueueConfig(backend_url=url), client=FakeRedisStreamClient())
        assert isinstance(backend, backend_cls)
        assert backend._config.backend_url == url
    else:
        with pytest.raises(ImproperConfigurationError, match=expected_err or ""):
            backend_cls(QueueConfig(backend_url=url))


def test_valkey_queue_backend_isolation(monkeypatch: pytest.MonkeyPatch) -> None:
    """ValkeyQueueBackend and AsyncRESPStreamClient are isolated from framework.queues.redis."""
    assert ValkeyQueueBackend is DirectValkeyQueueBackend
    assert BackendsValkeyQueueBackend is DirectValkeyQueueBackend
    assert AsyncRESPStreamClient is DirectValkeyStreamClient

    fake = FakeRedisStreamClient()
    assert isinstance(fake, DirectValkeyStreamClient)
    monkeypatch.setattr(DirectValkeyQueueBackend, "_build_client", staticmethod(lambda cfg: fake))
    backend = QueueService._build_backend(QueueConfig(backend_url="valkey://localhost:6379/0", stream_prefix="test"))
    assert isinstance(backend, DirectValkeyQueueBackend)
    assert backend.client is fake


@pytest.mark.parametrize(
    ("backend_cls", "backend_url", "lua_src"),
    [
        (RedisQueueBackend, "redis://127.0.0.1:6379/0", redis_queue_mod.PROMOTE_SCHEDULED_LUA),
        (ValkeyQueueBackend, "valkey://127.0.0.1:6379/0", valkey_queue_mod.PROMOTE_SCHEDULED_LUA),
    ],
    ids=["redis", "valkey"],
)
async def test_redis_and_valkey_lua_promote_array_like_envelope(
    backend_cls: type[Any],
    backend_url: str,
    lua_src: str,
) -> None:
    """Redis and Valkey promotion Lua scripts extract array_like TaskEnvelope fields and promote scheduled retries."""
    env = TaskEnvelope(
        task_id="arr-1",
        task_name="dispatch_webhook",
        lane="agent",
        scheduled_at=10.0,
        max_retries=3,
    )
    decoded = decode_json(encode_json_bytes(env))
    assert isinstance(decoded, list)
    assert decoded[1] == "dispatch_webhook" and decoded[2] == "agent"
    assert "data.lane or data[3]" in lua_src
    assert "data.task_name or data[2]" in lua_src
    assert "if ok and data and lane then" in lua_src

    client = FakeRedisStreamClient()
    backend = backend_cls(QueueConfig(backend_url=backend_url), client=client)
    await backend.enqueue(msgspec.structs.replace(env, scheduled_at=None))
    claimed = await backend.dequeue(["agent"], batch_size=1)
    assert len(claimed) == 1
    assert await backend.nack(claimed[0], error="retry me", delay_seconds=5.0) is None
    assert len(client._zsets["vtb:queue:scheduled"]) == 1
    assert await backend.promote_scheduled(now=time.time() + 10.0) == 1
    reclaimed = await backend.dequeue(["agent"], batch_size=1)
    assert len(reclaimed) == 1 and reclaimed[0].attempt == 2
    await backend.close()


async def test_redis_queue_backend_dlq_replay_via_shared_resp_module() -> None:
    """Verify RedisQueueBackend inherits RESPStreamQueueBackend and supports DLQ + replay."""
    assert issubclass(RedisQueueBackend, resp_queue_mod.RESPStreamQueueBackend)
    backend = RedisQueueBackend(QueueConfig(backend_url="redis://127.0.0.1:6379/0"), client=FakeRedisStreamClient())
    await backend.enqueue(TaskEnvelope(task_id="r-dlq-1", task_name="send", lane="io", max_retries=1))
    claimed = await backend.dequeue(["io"], batch_size=1)
    dlq = await backend.nack(claimed[0], error="boom", send_to_dlq=True)
    assert dlq is not None
    entries = await backend.list_dlq()
    assert len(entries) == 1 and entries[0].dlq_id == dlq.dlq_id
    replayed = await backend.replay_dlq(dlq.dlq_id)
    assert replayed is not None and replayed.task_id == "r-dlq-1"
    assert await backend.list_dlq() == []
    await backend.close()


def test_sync_redis_queue_store_full_lifecycle() -> None:
    """Verify SyncRedisQueueStore exports and full SyncQueueStore lifecycle over RESP test double."""
    assert SyncRedisQueueStore is DirectSyncRedisQueueStore
    assert issubclass(SyncRedisQueueStore, resp_queue_mod.RESPQueueStoreBase)
    fake_driver = InMemoryRESPQueueStoreDriver()
    store = SyncRedisQueueStore(cast("Any", fake_driver), key_prefix="test:redis")
    assert isinstance(store, SyncQueueStore)
    store.ensure_schema()

    assert store.reserve_identity("idem-r1", job_id="job-r1", task_name="bill") is None
    contender = store.reserve_identity("idem-r1", job_id="job-r2", task_name="other")
    assert isinstance(contender, QueueReservation) and contender.job_id == "job-r1"
    assert store.reset_identity("idem-r1", expected_job_id="wrong") is False
    assert store.get_reservation("idem-r1") == contender

    store.enqueue_many(
        [
            QueueEntry(
                job_id="j-done",
                queue="alpha",
                task_name="t1",
                payload=b'{"x":1}',
                completed_at_ms=100,
                headers={"key": "k-done"},
            ),
            QueueEntry(job_id="j-overdue", queue="beta", task_name="t2", payload=b"{}", expires_at_ms=500),
            QueueEntry(
                job_id="j-work",
                queue="beta",
                task_name="t3",
                payload=b"hello",
                max_attempts=2,
                headers={"key": "k-work"},
            ),
        ]
    )
    assert [e.job_id for e in store.list_entries(queue=None)] == ["j-done", "j-overdue", "j-work"]
    by_key = store.get_entry_by_key("k-work", queue="beta")
    assert by_key is not None and by_key.job_id == "j-work"
    assert store.expire_overdue(now_ms=600) == 1
    assert store.claim(["alpha"], limit=1, worker_id="w-0")[0].job_id == "j-done"
    assert store.ack("j-done", attempt=1) is True
    assert store.cleanup_terminal(before_ms=200) == 1
    assert store.get_entry("j-done") is None
    assert store.get_reservation("idem-r1") == contender

    claimed = store.claim(["beta"], limit=1, worker_id="w-1", lease_seconds=10.0)
    assert len(claimed) == 1 and claimed[0].job_id == "j-work"
    assert store.assign_worker("j-work", worker_id="w-2", attempt=1) is True
    assert store.touch_heartbeats(["j-work"], heartbeat_at_ms=999) == 1
    touched = store.get_entry("j-work")
    assert touched is not None and touched.heartbeat_at_ms == 999
    assert store.null_heartbeats(["j-work"]) == 1
    nulled = store.get_entry("j-work")
    assert nulled is not None and nulled.heartbeat_at_ms is None
    assert store.nack("j-work", attempt=1, error="retry", retry_delay_s=5.0) is True
    assert store.next_due_delay(["beta"]) is not None
    assert store.interrupt_task("j-work", error="cancelled") is True
    assert store.reset_identity("idem-r1", expected_job_id="job-r1") is True
    assert store.reserve_unique_key("uniq-1", ttl_seconds=10.0) is True
    assert store.reserve_unique_key("uniq-1", ttl_seconds=10.0) is False
    assert store.release_unique_key("uniq-1") is True
    assert store.acquire_lease("cron-1", owner_id="owner-a", ttl_seconds=10.0) is True
    assert store.acquire_lease("cron-1", owner_id="owner-b", ttl_seconds=10.0) is False
    assert store.release_lease("cron-1", owner_id="owner-a") is True
    store.close()
    assert fake_driver.closed is True


async def test_async_redis_queue_store_full_lifecycle() -> None:
    """Verify AsyncRedisQueueStore exports and full AsyncQueueStore lifecycle over RESP test double."""
    assert AsyncRedisQueueStore is DirectAsyncRedisQueueStore
    assert issubclass(AsyncRedisQueueStore, resp_queue_mod.RESPQueueStoreBase)
    fake_driver = InMemoryAsyncRESPQueueStoreDriver()
    store = AsyncRedisQueueStore(cast("Any", fake_driver), key_prefix="test:aredis")
    assert isinstance(store, AsyncQueueStore)
    await store.ensure_schema()

    assert await store.reserve_identity("idem-ar1", job_id="job-ar1", task_name="bill") is None
    contender = await store.reserve_identity("idem-ar1", job_id="job-ar2", task_name="other")
    assert isinstance(contender, QueueReservation) and contender.job_id == "job-ar1"

    await store.enqueue(QueueEntry(job_id="aj-done", queue="q1", task_name="t1", payload=b"{}", completed_at_ms=100))
    await store.enqueue(QueueEntry(job_id="aj-overdue", queue="q2", task_name="t2", payload=b"{}", expires_at_ms=500))
    assert [e.job_id for e in await store.list_entries(queue=None)] == ["aj-done", "aj-overdue"]
    assert await store.expire_overdue(now_ms=600) == 1
    claimed = await store.claim(["q1"], limit=1, worker_id="w-1")
    assert len(claimed) == 1 and await store.ack("aj-done", attempt=1) is True
    assert await store.cleanup_terminal(before_ms=200) == 1
    assert await store.get_entry("aj-done") is None
    assert await store.get_reservation("idem-ar1") == contender
    assert await store.reset_identity("idem-ar1", expected_job_id="job-ar1") is True
    await store.aclose()
    assert fake_driver._sync.closed is True


def test_sync_resp_queue_store_fences_ack_nack_and_release_on_worker_id() -> None:
    """Verify SyncRESPQueueStore rejects settlement from a non-owning worker and release keeps the attempt."""
    store = SyncRESPQueueStore(InMemoryRESPQueueStoreDriver())
    assert isinstance(store, SyncQueueReleaseCapable)

    job_id = store.enqueue(QueueEntry(job_id="rj-1", queue="default", task_name="job", payload=b"{}", max_attempts=3))
    claimed = store.claim(["default"], limit=1, worker_id="w-owner", lease_seconds=30.0)
    assert [entry.attempt for entry in claimed] == [1]

    assert store.ack(job_id, attempt=1, worker_id="w-stale") is False
    assert store.nack(job_id, attempt=1, error="stale", retry_delay_s=None, worker_id="w-stale") is False
    assert store.release(job_id, attempt=1, worker_id="w-stale") is False
    assert store.release(job_id, attempt=1, worker_id="w-owner") is True
    reclaimed = store.claim(["default"], limit=1, worker_id="w-next", lease_seconds=30.0)
    assert [entry.attempt for entry in reclaimed] == [1]
    assert store.ack(job_id, attempt=1, worker_id="w-next") is True


async def test_async_resp_queue_store_fences_release_on_worker_id() -> None:
    """Verify AsyncRESPQueueStore rejects release from a non-owning worker and release keeps the attempt."""
    store = AsyncRESPQueueStore(InMemoryAsyncRESPQueueStoreDriver())
    assert isinstance(store, AsyncQueueReleaseCapable)

    job_id = await store.enqueue(
        QueueEntry(job_id="arj-1", queue="default", task_name="job", payload=b"{}", max_attempts=3)
    )
    claimed = await store.claim(["default"], limit=1, worker_id="aw-1", lease_seconds=30.0)
    assert len(claimed) == 1
    assert await store.release(job_id, attempt=1, worker_id="aw-wrong") is False
    assert await store.release(job_id, attempt=1, worker_id="aw-1") is True
    reclaimed = await store.claim(["default"], limit=1, worker_id="aw-2", lease_seconds=30.0)
    assert [entry.attempt for entry in reclaimed] == [1]
    assert await store.ack(job_id, attempt=1, worker_id="aw-2") is True


@pytest.mark.parametrize(
    ("backend_cls", "backend_url"),
    [(RedisQueueBackend, "redis://127.0.0.1:6379/0"), (ValkeyQueueBackend, "valkey://127.0.0.1:6379/0")],
    ids=["redis", "valkey"],
)
async def test_resp_enqueue_logs_warning_on_wakeup_client_error_and_propagates_non_client_errors(
    backend_cls: type[Any],
    backend_url: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Enqueue and enqueue_sync succeed and warn on DatabaseError wakeup failures while propagating other errors."""
    async_client = FakeRedisStreamClient()
    sync_client = _FakeSyncRespClient()
    backend = backend_cls(
        QueueConfig(backend_url=backend_url),
        client=async_client,
        sync_client=sync_client,
        notification_source=_FailingAsyncNotifier(OperationalError("pubsub unavailable")),
        sync_notification_source=_FailingSyncNotifier(ConnectionFailure("socket closed")),
    )

    with caplog.at_level(logging.WARNING, logger=resp_queue_mod.__name__):
        async_env = await backend.enqueue(TaskEnvelope(task_id="w-async", task_name="job", lane="io"))
        sync_env = backend.enqueue_sync(TaskEnvelope(task_id="w-sync", task_name="job", lane="agent"))

    assert async_env.receipt_handle is not None and sync_env.receipt_handle == "1-1"
    assert len(async_client._streams["vtb:queue:lane:io"]) == 1 and len(sync_client.streams) == 1
    warning_messages = [rec.getMessage() for rec in caplog.records if rec.levelno == logging.WARNING]
    assert any("io" in msg and "pubsub unavailable" in msg for msg in warning_messages)
    assert any("agent" in msg and "socket closed" in msg for msg in warning_messages)

    buggy_backend = backend_cls(
        QueueConfig(backend_url=backend_url),
        client=FakeRedisStreamClient(),
        sync_client=_FakeSyncRespClient(),
        notification_source=_FailingAsyncNotifier(TypeError("unexpected bug")),
        sync_notification_source=_FailingSyncNotifier(TypeError("unexpected sync bug")),
    )
    with pytest.raises(TypeError, match="unexpected bug"):
        await buggy_backend.enqueue(TaskEnvelope(task_id="w-bug-a", task_name="job", lane="io"))
    with pytest.raises(TypeError, match="unexpected sync bug"):
        buggy_backend.enqueue_sync(TaskEnvelope(task_id="w-bug-s", task_name="job", lane="io"))


async def test_resp_dequeue_ignores_busygroup_and_propagates_other_xgroup_create_errors() -> None:
    """xgroup_create ignores BUSYGROUP DatabaseError and re-raises every other error."""

    class _XGroupErrorClient(FakeRedisStreamClient):
        def __init__(self, exc: Exception) -> None:
            super().__init__()
            self._exc = exc

        async def xgroup_create(self, stream: str, group: str, id: str = "$", mkstream: bool = False) -> bool:
            del stream, group, id, mkstream
            raise self._exc

    busy_backend = RedisQueueBackend(
        QueueConfig(backend_url="redis://127.0.0.1:6379/0"),
        client=_XGroupErrorClient(ProgrammingError("BUSYGROUP Consumer Group name already exists")),
    )
    await busy_backend.enqueue(TaskEnvelope(task_id="bg-1", task_name="work", lane="io"))
    assert [env.task_id for env in await busy_backend.dequeue(["io"], batch_size=1)] == ["bg-1"]

    with pytest.raises(ProgrammingError, match="WRONGTYPE"):
        await RedisQueueBackend(
            QueueConfig(backend_url="redis://127.0.0.1:6379/0"),
            client=_XGroupErrorClient(
                ProgrammingError("WRONGTYPE Operation against a key holding the wrong kind of value")
            ),
        ).dequeue(["io"], batch_size=1)

    with pytest.raises(OperationalError, match="READONLY"):
        await ValkeyQueueBackend(
            QueueConfig(backend_url="valkey://127.0.0.1:6379/0"),
            client=_XGroupErrorClient(OperationalError("READONLY You can't write against a read only replica.")),
        ).dequeue(["io"], batch_size=1)

    with pytest.raises(RuntimeError, match="BUSYGROUP spoofed"):
        await RedisQueueBackend(
            QueueConfig(backend_url="redis://127.0.0.1:6379/0"),
            client=_XGroupErrorClient(RuntimeError("BUSYGROUP spoofed")),
        ).dequeue(["io"], batch_size=1)


@pytest.mark.parametrize(
    ("adapter_cls", "sync_adapter_cls"),
    [
        (redis_queue_mod._AsyncRedisStreamAdapter, redis_queue_mod._SyncRedisStreamAdapter),
        (valkey_queue_mod._AsyncValkeyStreamAdapter, valkey_queue_mod._SyncValkeyStreamAdapter),
    ],
    ids=["redis", "valkey"],
)
async def test_resp_stream_adapters_share_identical_members_and_valkey_aclose_awaits_directly(
    adapter_cls: type[Any],
    sync_adapter_cls: type[Any],
) -> None:
    """Redis and Valkey stream adapters delegate shared RESP operations and close their underlying clients."""

    class _FakeAsyncRESPClient:
        def __init__(self) -> None:
            self.kv: dict[str, bytes] = {}
            self.closed = False

        async def xgroup_create(self, stream: str, group: str, id: str = "$", mkstream: bool = False) -> bool:
            del stream, group, id, mkstream
            return True

        async def xadd(
            self,
            stream: str,
            fields: Any,
            id: str = "*",
            maxlen: int | None = None,
            approximate: bool = True,
        ) -> bytes:
            del stream, fields, id, maxlen, approximate
            return b"1-0"

        async def xack(self, stream: str, group: str, ids: list[str]) -> int:
            del stream, group
            return len(ids)

        async def xautoclaim(
            self,
            stream: str,
            group: str,
            consumer: str,
            min_idle_time: int,
            start_id: str = "0-0",
            count: int | None = None,
        ) -> tuple[bytes, list[tuple[bytes, list[tuple[bytes, bytes]]]], list[bytes]]:
            del stream, group, consumer, min_idle_time, start_id, count
            return b"0-0", [(b"1-0", [(b"payload", b"{}")])], [b"0-9"]

        async def xdel(self, stream: str, ids: list[str]) -> int:
            del stream
            return len(ids)

        async def set(self, key: str, value: str, nx: bool = False, px: int | None = None) -> bool:
            del nx, px
            self.kv[key] = value.encode("utf-8")
            return True

        async def get(self, key: str) -> bytes | None:
            return self.kv.get(key)

        def close(self) -> None:
            self.closed = True

        async def aclose(self) -> None:
            self.closed = True

    class _FakeSyncRESPClient:
        def __init__(self) -> None:
            self.kv: dict[str, bytes] = {}
            self.published: list[tuple[str, Any]] = []
            self.closed = False

        def xadd(
            self,
            stream: str,
            fields: Any,
            id: str = "*",
            maxlen: int | None = None,
            approximate: bool = True,
        ) -> bytes:
            del stream, fields, id, maxlen, approximate
            return b"2-0"

        def zadd(self, key: str, mapping: Any) -> int:
            del key, mapping
            return 1

        def set(self, key: str, value: str, nx: bool = False, px: int | None = None) -> bool:
            del nx, px
            self.kv[key] = value.encode("utf-8")
            return True

        def get(self, key: str) -> bytes | None:
            return self.kv.get(key)

        def publish(self, channel: str, message: Any) -> int:
            self.published.append((channel, message))
            return 1

        def close(self) -> None:
            self.closed = True

    raw_async = _FakeAsyncRESPClient()
    adapter = adapter_cls(raw_async)
    assert await adapter.xgroup_create("lane:io", "workers", id="0", mkstream=True) is True
    assert await adapter.xadd("lane:io", {"payload": "{}"}) == "1-0"
    assert await adapter.xack("lane:io", "workers", "1-0") == 1
    next_id, entries, deleted = await adapter.xautoclaim("lane:io", "workers", "w-1", 1000)
    assert next_id == "0-0" and entries == [("1-0", {"payload": b"{}"})] and deleted == ["0-9"]
    assert await adapter.xdel("lane:io", "1-0") == 1
    assert await adapter.set("lease:1", "w-1", nx=True, px=5000) is True
    assert await adapter.get("lease:1") == "w-1"
    await adapter.aclose()
    assert raw_async.closed is True

    raw_sync = _FakeSyncRESPClient()
    sync_adapter = sync_adapter_cls(raw_sync)
    assert sync_adapter.xadd("lane:io", {"payload": "{}"}) == "2-0"
    assert sync_adapter.zadd("scheduled", {"job-1": 10.0}) == 1
    assert sync_adapter.set("lease:2", "w-2", nx=True, px=1000) is True
    assert sync_adapter.get("lease:2") == "w-2"
    assert sync_adapter.publish("wakeup", "io") == 1
    assert raw_sync.published == [("wakeup", "io")]
    sync_adapter.close()
    assert raw_sync.closed is True


@pytest.mark.parametrize("payload_kind", ["str", "bytes"])
async def test_resp_queue_single_pass_typed_decode_for_str_and_bytes(
    payload_kind: Literal["str", "bytes"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """RESPStreamQueueBackend decodes str and bytes payloads without msgspec.convert."""

    class _SyncKVReader:
        def __init__(self, kv: dict[str, tuple[Any, float | None]]) -> None:
            self._kv = kv

        def get(self, key: str) -> str | bytes | None:
            item = self._kv.get(key)
            return None if item is None else item[0]

        def close(self) -> None:
            return

    client = FakeRedisStreamClient()
    backend = RedisQueueBackend(
        QueueConfig(backend_url="redis://127.0.0.1:6379/0"),
        client=client,
        sync_client=cast("Any", _SyncKVReader(client._kv)),
    )
    monkeypatch.setattr(msgspec, "convert", _forbid_convert)

    envelope = TaskEnvelope(
        task_id="resp-single-1",
        task_name="billing.sync",
        lane="io",
        args=(7,),
        kwargs={"mode": "fast"},
        attempt=2,
        max_retries=3,
    )
    decoded_env = backend._decode_envelope(
        {"payload": _to_payload_variant(encode_json_bytes(envelope), payload_kind)},
        "1700000000-0",
    )
    assert isinstance(decoded_env, TaskEnvelope)
    assert decoded_env.task_id == "resp-single-1" and decoded_env.receipt_handle == "1700000000-0"

    with pytest.raises(ValueError, match="Missing payload"):
        backend._decode_envelope({"payload": b"" if payload_kind == "bytes" else ""}, "1700000000-1")

    result_record = TaskResultRecord(
        task_id="resp-single-1", status="completed", result={"sum": 99}, completed_at=1234.5
    )
    client._kv[f"{backend._prefix}:result:resp-single-1"] = (
        _to_payload_variant(encode_json_bytes(result_record), payload_kind),
        None,
    )
    assert backend.get_result("resp-single-1") == result_record
    assert await backend.aget_result("resp-single-1") == result_record

    dlq_entry = DeadLetterEntry(
        dlq_id="dlq-single-1",
        envelope=envelope,
        error_type="TimeoutError",
        error_message="upstream timeout",
        failed_at=100.0,
    )
    dlq_payload = _to_payload_variant(encode_json_bytes(dlq_entry), payload_kind)
    dlq_key = f"{backend._prefix}:dlq"
    client._streams[dlq_key].append(("1-0", {"dlq_id": "dlq-single-1", "payload": dlq_payload}))
    listed = await backend.list_dlq()
    assert len(listed) == 1 and listed[0].dlq_id == "dlq-single-1" and listed[0].envelope == envelope

    replayed = await backend.replay_dlq("dlq-single-1")
    assert isinstance(replayed, TaskEnvelope) and replayed.attempt == 1
    assert await backend.list_dlq() == []

    client._streams[dlq_key].append(("2-0", {"dlq_id": "dlq-single-2", "payload": dlq_payload}))
    assert await backend.purge_terminal(older_than_seconds=60.0) == 1
    assert await backend.list_dlq() == []
    await backend.close()


@pytest.mark.parametrize("backend_kind", ["redis", "valkey", "shm"], ids=["redis", "valkey", "shm"])
async def test_resp_and_shm_request_cancel_and_heartbeat_result(
    backend_kind: Literal["redis", "valkey", "shm"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """RESP and SHM backends support request_cancel, QueueHeartbeatResult, and flag cleanup on settlement."""
    now = [time.time()]
    monkeypatch.setattr(time, "time", lambda: now[0])
    ring_name: str | None = None
    if backend_kind == "redis":
        backend: Any = RedisQueueBackend(
            QueueConfig(backend_url="redis://127.0.0.1:6379/0", stream_prefix=f"vtb:q:{uuid.uuid4().hex[:6]}"),
            client=FakeRedisStreamClient(),
        )
    elif backend_kind == "valkey":
        backend = ValkeyQueueBackend(
            QueueConfig(backend_url="valkey://127.0.0.1:6379/0", stream_prefix=f"vtb:q:{uuid.uuid4().hex[:6]}"),
            client=FakeRedisStreamClient(),
        )
    else:
        ring_name = f"vtb-test-shm-cancel-{uuid.uuid4().hex[:8]}"
        backend = SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="shm-cancel-worker"))

    try:
        assert await backend.request_cancel("nonexistent-task") is False
        cancel_env = TaskEnvelope(
            task_id=f"cancel-{uuid.uuid4().hex[:8]}", task_name="work.cancel", lane="io", max_retries=3
        )
        keep_env = TaskEnvelope(task_id=f"keep-{uuid.uuid4().hex[:8]}", task_name="work.keep", lane="io", max_retries=3)
        await backend.enqueue(cancel_env)
        await backend.enqueue(keep_env)
        if backend_kind == "shm":
            assert await backend.request_cancel(cancel_env.task_id) is False

        claimed = await backend.dequeue(["io"], batch_size=2)
        by_id = {env.task_id: env for env in claimed}
        assert set(by_id) == {cancel_env.task_id, keep_env.task_id}

        assert await backend.heartbeat(by_id[cancel_env.task_id]) == QueueHeartbeatResult(
            touched_job_ids=frozenset({cancel_env.task_id})
        )
        assert await backend.request_cancel(cancel_env.task_id) is True
        assert await backend.heartbeat(by_id[cancel_env.task_id]) == QueueHeartbeatResult(
            touched_job_ids=frozenset({cancel_env.task_id}),
            cancel_requested_job_ids=frozenset({cancel_env.task_id}),
        )
        assert await backend.heartbeat([cancel_env.task_id, keep_env.task_id, "missing-task"]) == QueueHeartbeatResult(
            touched_job_ids=frozenset({cancel_env.task_id, keep_env.task_id}),
            missed_job_ids=frozenset({"missing-task"}),
            cancel_requested_job_ids=frozenset({cancel_env.task_id}),
        )

        now[0] += 0.01
        assert await backend.release(by_id[cancel_env.task_id]) is True
        reclaimed_after_release = await backend.dequeue(["io"], batch_size=1)
        assert [env.task_id for env in reclaimed_after_release] == [cancel_env.task_id]
        assert await backend.heartbeat(reclaimed_after_release[0]) == QueueHeartbeatResult(
            touched_job_ids=frozenset({cancel_env.task_id})
        )

        assert await backend.request_cancel(cancel_env.task_id) is True
        now[0] += 0.01
        assert await backend.nack(reclaimed_after_release[0], error="retryable", delay_seconds=0.0) is None
        reclaimed_after_nack = await backend.dequeue(["io"], batch_size=1)
        assert [env.task_id for env in reclaimed_after_nack] == [cancel_env.task_id]
        assert await backend.heartbeat(reclaimed_after_nack[0]) == QueueHeartbeatResult(
            touched_job_ids=frozenset({cancel_env.task_id})
        )

        assert await backend.request_cancel(cancel_env.task_id) is True
        assert await backend.ack(reclaimed_after_nack[0]) is True
        assert await backend.request_cancel(cancel_env.task_id) is False
        assert await backend.heartbeat(reclaimed_after_nack[0]) == QueueHeartbeatResult(
            missed_job_ids=frozenset({cancel_env.task_id})
        )

        if backend_kind == "shm":
            assert await backend.cancel_task(keep_env.task_id, include_running=False) is False
        assert await backend.cancel_task(keep_env.task_id, include_running=True) is True
        cancelled_rec = await backend.get_task(keep_env.task_id)
        assert cancelled_rec is not None and cancelled_rec.status == "cancelled"
        if backend_kind in ("redis", "valkey"):
            cancelled_hb = await backend.heartbeat(by_id[keep_env.task_id])
            assert keep_env.task_id in cancelled_hb.cancel_requested_job_ids
    finally:
        await backend.close()
        if ring_name is not None:
            SharedQueue.unlink(ring_name)


async def test_resp_backend_request_cancel_forwards_to_resp_queue_store() -> None:
    """RESPStreamQueueBackend forwards request_cancel and heartbeat to a bound RESPQueueStoreBase."""
    store = AsyncRESPQueueStore(InMemoryAsyncRESPQueueStoreDriver())
    await store.enqueue(QueueEntry(job_id="resp-store-cancel-1", queue="io", task_name="work.store", payload=b"{}"))
    assert len(await store.claim(["io"], limit=1, worker_id="w-store", lease_seconds=30.0)) == 1

    backend = RedisQueueBackend(QueueBackendSettings(kind="redis", store=store), client=FakeRedisStreamClient())
    backend._claim_id = "w-store"
    try:
        assert await backend.request_cancel("resp-store-cancel-1") is True
        assert await backend.heartbeat(["resp-store-cancel-1", "resp-store-missing"]) == QueueHeartbeatResult(
            touched_job_ids=frozenset({"resp-store-cancel-1"}),
            missed_job_ids=frozenset({"resp-store-missing"}),
            cancel_requested_job_ids=frozenset({"resp-store-cancel-1"}),
        )
    finally:
        await backend.close()
        await store.aclose()


async def test_resp_stream_heartbeat_xclaims_pel_validates_lease_and_avoids_xrange_scan() -> None:
    """RESPStreamQueueBackend.heartbeat resets PEL idle via XCLAIM, validates lease_seconds, and avoids xrange scans."""
    inner = FakeRedisStreamClient()

    class _CountingClient:
        def __init__(self, wrapped: FakeRedisStreamClient) -> None:
            self._wrapped = wrapped
            self.xrange_calls = 0

        def __getattr__(self, name: str) -> Any:
            return getattr(self._wrapped, name)

        async def xrange(
            self, stream: str, min: str = "-", max: str = "+", count: int | None = None
        ) -> list[tuple[str, dict[str, Any]]]:
            self.xrange_calls += 1
            return await self._wrapped.xrange(stream, min=min, max=max, count=count)

        async def xclaim(
            self,
            stream: str,
            group: str,
            consumer: str,
            min_idle_time: int,
            *ids: str,
            justid: bool = False,
        ) -> list[Any]:
            return await self._wrapped.xclaim(stream, group, consumer, min_idle_time, *ids, justid=justid)

    client = _CountingClient(inner)
    backend = RedisQueueBackend(
        QueueConfig(backend_url="redis://localhost:6379/0", visibility_timeout_seconds=0.05, consumer_name="w-hb"),
        client=cast("Any", client),
    )
    try:
        await backend.enqueue(TaskEnvelope(task_id="resp-hb-xclaim", task_name="work.hb", lane="io", max_retries=2))
        claimed = await backend.dequeue(["io"], batch_size=1)
        pel_key = f"{backend._prefix}:lane:io:vertebra-workers"
        entry_id = claimed[0].receipt_handle
        assert entry_id is not None
        consumer, _, fields = inner._pel[pel_key][entry_id]
        inner._pel[pel_key][entry_id] = (consumer, time.time() - 10.0, fields)

        client.xrange_calls = 0
        assert await backend.heartbeat(claimed[0], lease_seconds=5.0) == QueueHeartbeatResult(
            touched_job_ids=frozenset({"resp-hb-xclaim"})
        )
        assert client.xrange_calls == 0
        _, refreshed_ts, _ = inner._pel[pel_key][entry_id]
        assert time.time() - refreshed_ts < 1.0

        with pytest.raises(ImproperConfigurationError, match="lease_seconds"):
            await backend.heartbeat(claimed[0], lease_seconds=0.0)
    finally:
        await backend.close()


async def test_resp_dequeue_caches_groups_throttles_maintenance_and_recovers_from_nogroup() -> None:
    """RESPStreamQueueBackend caches consumer groups, throttles promote/xautoclaim, and recreates groups on NOGROUP."""
    inner = FakeRedisStreamClient()

    class _SpyClient:
        def __init__(self, wrapped: FakeRedisStreamClient) -> None:
            self._wrapped = wrapped
            self.xgroup_create_calls = 0
            self.xautoclaim_calls = 0
            self.eval_calls = 0
            self.evalsha_calls = 0
            self.pipeline_calls = 0
            self.fail_next_xreadgroup_nogroup = False
            self.fail_next_evalsha_noscript = True

        def __getattr__(self, name: str) -> Any:
            return getattr(self._wrapped, name)

        async def xgroup_create(self, stream: str, group: str, id: str = "$", mkstream: bool = False) -> bool:
            self.xgroup_create_calls += 1
            return await self._wrapped.xgroup_create(stream, group, id=id, mkstream=mkstream)

        async def xautoclaim(
            self,
            stream: str,
            group: str,
            consumer: str,
            min_idle_time: int,
            start_id: str = "0-0",
            count: int | None = None,
        ) -> tuple[str, list[tuple[str, dict[str, Any]]], list[str]]:
            self.xautoclaim_calls += 1
            return await self._wrapped.xautoclaim(
                stream, group, consumer, min_idle_time, start_id=start_id, count=count
            )

        async def xreadgroup(
            self,
            group: str,
            consumer: str,
            streams: dict[str, str],
            count: int | None = None,
            block: int | None = None,
        ) -> list[Any]:
            if self.fail_next_xreadgroup_nogroup:
                self.fail_next_xreadgroup_nogroup = False
                msg = "NOGROUP No such key or consumer group"
                raise OperationalError(msg)
            return await self._wrapped.xreadgroup(group, consumer, streams, count=count, block=block)

        async def evalsha(self, sha: str, numkeys: int, *keys_and_args: Any) -> Any:
            del sha
            self.evalsha_calls += 1
            if self.fail_next_evalsha_noscript:
                self.fail_next_evalsha_noscript = False
                msg = "NOSCRIPT No matching script. Please use EVAL."
                raise OperationalError(msg)
            return await self._wrapped.eval(resp_queue_mod.PROMOTE_SCHEDULED_LUA, numkeys, *keys_and_args)

        async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any:
            self.eval_calls += 1
            return await self._wrapped.eval(script, numkeys, *keys_and_args)

        def pipeline(self) -> Any:
            self.pipeline_calls += 1
            outer = self

            class _Pipe:
                def __init__(self) -> None:
                    self.ops: list[tuple[str, tuple[Any, ...]]] = []

                def xdel(self, stream: str, entry_id: str) -> "_Pipe":
                    self.ops.append(("xdel", (stream, entry_id)))
                    return self

                def delete(self, key: str) -> "_Pipe":
                    self.ops.append(("delete", (key,)))
                    return self

                async def execute(self) -> list[int]:
                    results: list[int] = []
                    for op, args in self.ops:
                        if op == "xdel":
                            results.append(await outer._wrapped.xdel(*args))
                        else:
                            outer._wrapped._kv.pop(args[0], None)
                            results.append(1)
                    return results

            return _Pipe()

    spy = _SpyClient(inner)
    backend = RedisQueueBackend(
        QueueConfig(backend_url="redis://127.0.0.1:6379/0", visibility_timeout_seconds=60.0),
        client=cast("Any", spy),
    )
    try:
        for idx in range(5):
            await backend.enqueue(TaskEnvelope(task_id=f"poll-{idx}", task_name="jobs.poll", lane="io"))
        for idx in range(5):
            claimed = await backend.dequeue(["io"], batch_size=1)
            assert [env.task_id for env in claimed] == [f"poll-{idx}"]
            assert await backend.ack(claimed[0]) is True

        assert spy.xgroup_create_calls == 1 and spy.xautoclaim_calls == 1
        assert spy.evalsha_calls == 1 and spy.eval_calls == 1 and spy.pipeline_calls == 5
        assert await backend.promote_scheduled() == 0
        assert spy.evalsha_calls == 2 and spy.eval_calls == 1

        spy.fail_next_xreadgroup_nogroup = True
        await backend.enqueue(TaskEnvelope(task_id="after-flush", task_name="jobs.poll", lane="io"))
        assert [env.task_id for env in await backend.dequeue(["io"], batch_size=1)] == ["after-flush"]
        assert spy.xgroup_create_calls == 2
    finally:
        await backend.close()


async def test_resp_get_task_short_circuits_completed_result_and_uses_cached_entry() -> None:
    """RESPStreamQueueBackend.get_task skips xrange scans on completed results and targets cached entry IDs."""
    inner = FakeRedisStreamClient()

    class _XRangeSpyClient:
        def __init__(self, wrapped: FakeRedisStreamClient) -> None:
            self._wrapped = wrapped
            self.xrange_calls: list[tuple[str, str, str, int | None]] = []

        def __getattr__(self, name: str) -> Any:
            return getattr(self._wrapped, name)

        async def xrange(
            self, stream: str, min: str = "-", max: str = "+", count: int | None = None
        ) -> list[tuple[str, dict[str, Any]]]:
            self.xrange_calls.append((stream, min, max, count))
            return await self._wrapped.xrange(stream, min=min, max=max, count=count)

    spy = _XRangeSpyClient(inner)
    backend = RedisQueueBackend(QueueConfig(backend_url="redis://127.0.0.1:6379/0"), client=cast("Any", spy))
    try:
        await backend.astore_result(
            TaskResultRecord(task_id="done-resp-1", status="completed", result={"value": 7}, completed_at=1000.0)
        )
        completed = await backend.get_task("done-resp-1")
        assert completed is not None and completed.status == "completed" and completed.result == {"value": 7}
        assert spy.xrange_calls == []

        enqueued = await backend.enqueue(TaskEnvelope(task_id="active-resp-1", task_name="jobs.active", lane="io"))
        assert enqueued.receipt_handle is not None
        active = await backend.get_task("active-resp-1")
        assert active is not None and active.status == "ready"
        assert spy.xrange_calls == [(f"{backend._prefix}:lane:io", enqueued.receipt_handle, enqueued.receipt_handle, 1)]
    finally:
        await backend.close()


async def test_resp_redis_stream_queue_backend_edges() -> None:
    """RESPStreamQueueBackend handles scheduled sync enqueue, zero-delay nack, missing handles, and result storage."""
    fake_sync = _FakeSyncRespClient()
    backend = RedisQueueBackend(
        QueueConfig(visibility_timeout_seconds=1.0),
        client=cast("Any", FakeRedisStreamClient()),
        sync_client=cast("Any", fake_sync),
        notification_source=cast("Any", _FailingAsyncNotifier()),
        sync_notification_source=cast("Any", _FailingSyncNotifier()),
    )
    now = time.time()
    assert backend.enqueue_sync(_make_envelope(task_id="resp-sync", lane="io")).receipt_handle is not None
    assert (
        backend.enqueue_sync(_make_envelope(task_id="resp-sched-sync", scheduled_at=now + 60.0)).receipt_handle is None
    )
    assert len(fake_sync.zsets) == 1

    backend.store_result(TaskResultRecord(task_id="resp-sync", status="completed", result={"ok": 1}), ttl_seconds=None)
    assert backend.get_result("resp-sync") is not None
    assert backend.get_result("missing") is None
    await backend.astore_result(TaskResultRecord(task_id="resp-async", status="completed", result=42))
    assert await backend.aget_result("resp-async") is not None
    assert await backend.aget_result("missing") is None

    assert await backend.request_cancel("") is False
    assert await backend.release(_make_envelope(task_id="no-handle")) is False
    assert await backend.ack(_make_envelope(task_id="no-handle")) is False
    with pytest.raises(ImproperConfigurationError, match="lease_seconds must be > 0"):
        await backend.heartbeat(_make_envelope(task_id="resp-sync"), lease_seconds=0.0)

    zero_env = _make_envelope(task_id="resp-zero", lane="io", max_retries=2)
    await backend.enqueue(zero_env)
    claimed_zero = await backend.dequeue(["io"], batch_size=1)
    assert await backend.nack(claimed_zero[0], error="retry-now", delay_seconds=0.0) is None
    assert await backend.promote_scheduled(now=time.time() + 5.0) == 0
    reclaimed_zero = await backend.dequeue(["io"], batch_size=1)
    assert reclaimed_zero[0].attempt == claimed_zero[0].attempt + 1
    assert reclaimed_zero[0].scheduled_at is None
    assert await backend.ack(reclaimed_zero[0]) is True

    await backend.enqueue(_make_envelope(task_id="resp-delay", lane="io", max_retries=2))
    claimed_delay = await backend.dequeue(["io"], batch_size=1)
    assert await backend.nack(claimed_delay[0], error="retry-later", delay_seconds=0.5) is None
    assert await backend.promote_scheduled(now=time.time() + 5.0) == 1
    await backend.close()


async def test_resp_stream_cancel_claimed_fences_xautoclaim_ownership_and_delegates_to_store() -> None:
    """RESPStreamQueueBackend.cancel_claimed verifies PEL consumer ownership and delegates to bound RESP stores."""
    shared_client = FakeRedisStreamClient()
    w1 = RedisQueueBackend(
        QueueConfig(visibility_timeout_seconds=0.0, consumer_name="worker-1"),
        client=cast("Any", shared_client),
    )
    w2 = RedisQueueBackend(
        QueueConfig(visibility_timeout_seconds=0.0, consumer_name="worker-2"),
        client=cast("Any", shared_client),
    )
    await w1.enqueue(_make_envelope(task_id="resp-fence-1", lane="io", max_retries=3))
    claimed1 = (await w1.dequeue(["io"], batch_size=1))[0]
    claimed2 = (await w2.dequeue(["io"], batch_size=1))[0]
    assert claimed1.receipt_handle == claimed2.receipt_handle

    assert await w1.cancel_claimed(claimed1, error="stale-cancel") is False
    assert await w2.aget_result("resp-fence-1") is None
    assert len(await shared_client.xrange(f"{w1._prefix}:lane:io")) == 1

    assert await w2.cancel_claimed(claimed2, error="owner-cancel") is True
    cancelled_res = await w2.aget_result("resp-fence-1")
    assert cancelled_res is not None and cancelled_res.status == "cancelled" and cancelled_res.error == "owner-cancel"
    assert await shared_client.xrange(f"{w1._prefix}:lane:io") == []

    fake_store_driver = InMemoryAsyncRESPQueueStoreDriver()
    store = AsyncRESPQueueStore(cast("Any", fake_store_driver), key_prefix="test:bound-resp")
    cfg = cast("Any", QueueConfig(visibility_timeout_seconds=30.0, consumer_name="worker-store"))
    bound_cfg = cast(
        "Any", type("_BoundCfg", (), {"__getattr__": lambda _s, name: getattr(cfg, name), "store": store})()
    )
    bound_backend = RedisQueueBackend(bound_cfg, client=cast("Any", FakeRedisStreamClient()))
    await store.enqueue(QueueEntry(job_id="bound-1", queue="io", task_name="t", payload=b"{}"))
    store_claimed = (await store.claim(["io"], limit=1, worker_id="other-worker", lease_seconds=30.0))[0]
    bound_env = TaskEnvelope(task_id=store_claimed.job_id, task_name="t", lane="io", attempt=store_claimed.attempt)
    assert await bound_backend.cancel_claimed(bound_env, error="stale") is False

    await store.assign_worker("bound-1", worker_id=bound_backend.claim_id, attempt=1)
    assert await bound_backend.cancel_claimed(bound_env, error="owner") is True
    raw_job = decode_json(fake_store_driver._sync.hashes[store._jobs_key]["bound-1"].encode("utf-8"))
    assert raw_job["status"] == "cancelled" and raw_job["error"] == "owner"


def test_shm_wakeup_overflow_and_drain() -> None:
    ring = Mock(spec=SharedQueue)
    ring.push.side_effect = [1, OverflowError]
    emit_ring_wakeup(ring)
    ring.wake.assert_not_called()
    emit_ring_wakeup(ring)
    assert ring.push.call_args_list == [call(b"\x01"), call(b"\x01")]
    ring.wake.assert_called_once_with(False)
    ring.pop.side_effect = [b"\x01", b"", None]
    drain_ring_wakeups(ring)
    assert ring.pop.call_count == 3


def test_shm_update_retries_against_latest_record_and_stops_at_limit() -> None:
    ring = Mock(spec=SharedQueue)

    def increment(record: bytearray) -> bool:
        record[0] += 1
        return True

    ring.get_record.side_effect = [b"a", b"d", b"f"]
    ring.cas_record.side_effect = [False, True, False]
    assert cas_record_update(ring, "k", decode=bytearray, encode=bytes, mutate=increment) == bytearray(b"e")
    assert ring.cas_record.call_args_list == [call("k", b"a", b"b"), call("k", b"d", b"e")]
    assert cas_record_update(ring, "k", decode=bytearray, encode=bytes, mutate=increment, max_attempts=1) is None
    assert ring.get_record.call_count == 3


@pytest.mark.parametrize("raw", [None, b"other"])
def test_shm_missing_or_rejected_record_never_writes(raw: bytes | None) -> None:
    ring = Mock(spec=SharedQueue)
    ring.get_record.return_value = raw
    assert cas_record_update(ring, "k", decode=bytearray, encode=bytes, mutate=lambda _: False) is None
    assert not cas_delete_fenced_record(ring, "k", matches=lambda value: value == b"owner")
    ring.cas_record.assert_not_called()


@pytest.mark.parametrize("deleted", [False, True])
def test_shm_delete_compares_the_original_record_once(*, deleted: bool) -> None:
    ring = Mock(spec=SharedQueue)
    ring.get_record.return_value = b"owner"
    ring.cas_record.return_value = deleted
    assert cas_delete_fenced_record(ring, "k", matches=lambda value: value == b"owner") is deleted
    ring.cas_record.assert_called_once_with("k", b"owner", None)


@pytest.mark.parametrize(("platform_name", "expected_kind"), [("linux", "shm"), ("darwin", "shm"), ("win32", "shm")])
def test_queue_backend_settings_default_kind_by_platform(
    monkeypatch: pytest.MonkeyPatch,
    platform_name: str,
    expected_kind: str,
) -> None:
    """QueueBackendSettings defaults to shm across Linux, macOS, and Windows."""
    monkeypatch.setattr(sys, "platform", platform_name)
    assert QueueBackendSettings().kind == expected_kind
    service = QueueService()
    try:
        assert isinstance(service.backend, SharedQueueBackend)
    finally:
        if isinstance(service.backend, SharedQueueBackend):
            service.backend.ring.close()
            service.backend.unlink()


@pytest.mark.parametrize(
    "backend_url",
    ["memory://", "postgres://fake", "oracle://fake", "redis://127.0.0.1:6379/0", "valkey://127.0.0.1:6379/0"],
)
@pytest.mark.parametrize(
    "metadata",
    [None, {"tenant": "acme", "trace": {"id": 42}, "tags": ["billing", "urgent"]}],
    ids=["omitted", "populated"],
)
async def test_queue_backends_roundtrip_job_metadata(
    backend_url: str,
    metadata: dict[str, Any] | None,
) -> None:
    """Job metadata survives enqueue, get_task, list_tasks, dequeue, DLQ, and replay across backends."""
    backend = create_backend_by_url(backend_url, QueueConfig(backend_url=backend_url))
    expected_metadata = dict(metadata) if metadata is not None else {}
    envelope_kwargs: dict[str, Any] = {
        "task_id": f"meta-job-{uuid.uuid4().hex[:8]}",
        "task_name": "billing.reconcile",
        "lane": "io",
        "args": ("acct-1",),
        "max_retries": 2,
    }
    if metadata is not None:
        envelope_kwargs["metadata"] = metadata
    envelope = TaskEnvelope(**envelope_kwargs)

    try:
        assert (await backend.enqueue(envelope)).metadata == expected_metadata
        before_claim = await backend.get_task(envelope.task_id)
        assert isinstance(before_claim, TaskRecord) and before_claim.metadata == expected_metadata
        assert before_claim.envelope is not None and before_claim.envelope.metadata == expected_metadata

        listed_items, listed_total = await backend.list_tasks(task_name="billing.reconcile")
        assert listed_total == 1 and listed_items[0].metadata == expected_metadata
        assert listed_items[0].envelope is not None and listed_items[0].envelope.metadata == expected_metadata

        claimed = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1 and claimed[0].metadata == expected_metadata
        during_claim = await backend.get_task(envelope.task_id)
        assert isinstance(during_claim, TaskRecord) and during_claim.metadata == expected_metadata

        dlq_entry = await backend.nack(claimed[0], error="downstream failure", send_to_dlq=True)
        assert dlq_entry is not None and dlq_entry.envelope.metadata == expected_metadata
        dlq_record = await backend.get_task(envelope.task_id)
        assert isinstance(dlq_record, TaskRecord) and dlq_record.metadata == expected_metadata

        dlq_items, dlq_total = await backend.list_tasks(status="dead_letter")
        assert dlq_total == 1 and dlq_items[0].status == "dead_letter"
        assert dlq_items[0].metadata == expected_metadata

        replayed = await backend.replay_dlq(dlq_entry.dlq_id)
        assert replayed is not None and replayed.metadata == expected_metadata
        reclaimed = await backend.dequeue(["io"], batch_size=1)
        assert len(reclaimed) == 1 and reclaimed[0].metadata == expected_metadata
        assert await backend.ack(reclaimed[0])
    finally:
        await backend.close()


async def test_memory_queue_backend_preserves_metadata_across_release_and_retry() -> None:
    """MemoryQueueBackend isolates TaskRecord.metadata copies and preserves metadata on release and retry."""
    backend = MemoryQueueBackend(QueueConfig(consumer_name="mem-meta-worker"))
    source_metadata: dict[str, Any] = {"tenant": "beta", "attempt_tag": "initial"}
    backend.enqueue_sync(
        TaskEnvelope(task_id="mem-meta-1", task_name="jobs.sync", lane="io", max_retries=3, metadata=source_metadata)
    )
    source_metadata["mutated"] = True

    initial_record = await backend.get_task("mem-meta-1")
    assert initial_record is not None and initial_record.metadata == {"tenant": "beta", "attempt_tag": "initial"}
    claimed = await backend.dequeue(["io"], batch_size=1)
    assert await backend.release(claimed[0])
    released_record = await backend.get_task("mem-meta-1")
    assert released_record is not None and released_record.status == "ready"
    assert released_record.metadata == {"tenant": "beta", "attempt_tag": "initial"}

    reclaimed = await backend.dequeue(["io"], batch_size=1)
    assert await backend.nack(reclaimed[0], error="transient") is None
    retry_record = await backend.get_task("mem-meta-1")
    assert retry_record is not None and retry_record.status == "ready" and retry_record.attempt == 2
    assert retry_record.metadata == {"tenant": "beta", "attempt_tag": "initial"}

    final_claim = await backend.dequeue(["io"], batch_size=1)
    assert final_claim[0].metadata == {"tenant": "beta", "attempt_tag": "initial"}
    assert await backend.ack(final_claim[0])


@pytest.mark.parametrize(
    "metadata",
    [None, {}, {"tenant": "acme", "trace": {"id": 42, "nested": ["a", "b"]}}],
    ids=["omitted", "empty", "nested"],
)
async def test_shm_queue_backend_roundtrip_job_metadata(metadata: dict[str, Any] | None) -> None:
    """SharedQueueBackend persists and restores TaskEnvelope/TaskRecord metadata across lifecycle operations."""
    ring_name = f"vtb-test-shm-meta-{uuid.uuid4().hex[:8]}"
    backend = SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="shm-meta-worker"))
    expected_metadata = dict(metadata) if metadata is not None else {}
    envelope_kwargs: dict[str, Any] = {
        "task_id": f"shm-meta-{uuid.uuid4().hex[:8]}",
        "task_name": "billing.reconcile",
        "lane": "io",
        "max_retries": 2,
    }
    if metadata is not None:
        envelope_kwargs["metadata"] = metadata
    envelope = TaskEnvelope(**envelope_kwargs)

    try:
        assert (await backend.enqueue(envelope)).metadata == expected_metadata
        before_claim = await backend.get_task(envelope.task_id)
        assert before_claim is not None and before_claim.metadata == expected_metadata
        assert before_claim.envelope is not None and before_claim.envelope.metadata == expected_metadata

        listed_items, listed_total = await backend.list_tasks(task_name="billing.reconcile")
        assert listed_total == 1 and listed_items[0].metadata == expected_metadata
        assert listed_items[0].envelope is not None and listed_items[0].envelope.metadata == expected_metadata

        claimed = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1 and claimed[0].metadata == expected_metadata
        assert await backend.release(claimed[0]) is True
        released_rec = await backend.get_task(envelope.task_id)
        assert released_rec is not None and released_rec.metadata == expected_metadata

        reclaimed = await backend.dequeue(["io"], batch_size=1)
        assert await backend.nack(reclaimed[0], error="transient") is None
        retried = await backend.dequeue(["io"], batch_size=1)
        assert retried[0].metadata == expected_metadata

        dlq_entry = await backend.nack(retried[0], error="fatal", send_to_dlq=True)
        assert dlq_entry is not None and dlq_entry.envelope.metadata == expected_metadata
        dlq_record = await backend.get_task(envelope.task_id)
        assert dlq_record is not None and dlq_record.metadata == expected_metadata

        replayed = await backend.replay_dlq(dlq_entry.dlq_id)
        assert replayed is not None and replayed.metadata == expected_metadata
        final_claim = await backend.dequeue(["io"], batch_size=1)
        assert final_claim[0].metadata == expected_metadata
        assert await backend.ack(final_claim[0]) is True
    finally:
        await backend.close()
        SharedQueue.unlink(ring_name)


async def test_shared_queue_backend_enqueue_sync_roundtrip() -> None:
    """SharedQueueBackend.enqueue_sync inserts tasks into SHM and deduplicates by idempotency key."""
    ring_name = f"vtb-test-shm-sync-{uuid.uuid4().hex[:8]}"
    backend = SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="shm-sync-worker"))
    first = TaskEnvelope(
        task_id=f"shm-sync-1-{uuid.uuid4().hex[:6]}",
        task_name="billing.sync",
        lane="io",
        idempotency_key="idem-sync-1",
    )
    duplicate = TaskEnvelope(
        task_id=f"shm-sync-2-{uuid.uuid4().hex[:6]}",
        task_name="billing.sync",
        lane="cpu",
        idempotency_key="idem-sync-1",
        priority=9,
        max_retries=7,
    )
    try:
        assert backend.enqueue_sync(first) == first
        dup_returned = backend.enqueue_sync(duplicate)
        assert dup_returned == first
        assert dup_returned.lane == "io" and dup_returned.max_retries == first.max_retries
        claimed = await backend.dequeue(["io"], batch_size=2)
        assert [item.task_id for item in claimed] == [first.task_id]
        assert await backend.ack(claimed[0]) is True
    finally:
        await backend.close()
        SharedQueue.unlink(ring_name)


@pytest.mark.parametrize("inside_loop", [False, True], ids=["outside-loop", "inside-running-loop"])
def test_enqueue_sync_with_options_bridges_async_only_backend(inside_loop: bool) -> None:
    """enqueue_sync_with_options runs async-only backend.enqueue with or without a running loop."""
    backend = _AsyncOnlyQueueBackend()
    service = QueueService(backend=cast("Any", backend))

    @task(name="async_only.work", lane="io")
    async def async_only_work(value: int) -> int:
        return value

    service.register(async_only_work)

    def _run_sync() -> TaskEnvelope:
        return enqueue_sync_with_options(service, "async_only.work", (7,), {}, options={})

    if inside_loop:

        async def _caller() -> TaskEnvelope:
            return _run_sync()

        enqueued = asyncio.run(_caller())
    else:
        enqueued = _run_sync()

    assert len(backend.items) == 1
    assert enqueued == backend.items[0] and enqueued.metadata.get("bridged") is True


@pytest.mark.parametrize("inside_loop", [False, True], ids=["outside-loop", "inside-running-loop"])
def test_enqueue_sync_with_options_rolls_back_reservation_on_async_error(inside_loop: bool) -> None:
    """Async backend enqueue failures propagate cleanly and roll back sync identity reservations."""
    backend = _AsyncOnlyQueueBackend(fail_with=RuntimeError("async backend failure"))
    service = QueueService(backend=cast("Any", backend))

    @task(name="async_only.unique", lane="io", unique_by="task")
    async def async_only_unique() -> None:
        return None

    service.register(async_only_unique)

    def _run_sync() -> TaskEnvelope:
        return enqueue_sync_with_options(service, "async_only.unique", (), {}, options={"key": "order-99"})

    with pytest.raises(RuntimeError, match="async backend failure"):
        if inside_loop:

            async def _caller() -> TaskEnvelope:
                return _run_sync()

            asyncio.run(_caller())
        else:
            _run_sync()

    assert backend.reserved == {}
    assert len(backend.rollbacks) == 1 and backend.rollbacks[0][0].startswith("vtb:u:v1:task:")


def test_enqueue_sync_with_options_uses_sync_store_and_rejects_unbridgeable_backend() -> None:
    """_enqueue_via_store prefers _sync_store.enqueue and raises UnsupportedBackendError when no enqueue exists."""
    recorded: list[Any] = []

    class _SyncStoreOnly:
        def enqueue(self, entry: Any) -> str:
            recorded.append(entry)
            return str(entry.job_id)

    class _PrivateSyncStoreBackend:
        def __init__(self) -> None:
            self._sync_store = _SyncStoreOnly()

    service_sync_store = QueueService(backend=cast("Any", _PrivateSyncStoreBackend()))

    @task(name="sync_store.work", lane="io")
    async def sync_store_work() -> None:
        return None

    service_sync_store.register(sync_store_work)
    enqueued = enqueue_sync_with_options(service_sync_store, "sync_store.work", (), {}, options={})
    assert len(recorded) == 1 and recorded[0].job_id == enqueued.task_id

    service_missing = QueueService(backend=cast("Any", type("_NoEnqueueBackend", (), {})()))
    service_missing.register(sync_store_work)
    with pytest.raises(UnsupportedBackendError, match="does not support synchronous enqueue"):
        enqueue_sync_with_options(service_missing, "sync_store.work", (), {}, options={})


@pytest.mark.parametrize("kind", ["mysql", "mariadb", "mssql", "sqlserver", "duckdb", "mongodb", "mongodb+srv"])
def test_queue_backend_settings_accepts_extended_kinds_and_shm_options(
    kind: Literal["mysql", "mariadb", "mssql", "sqlserver", "duckdb", "mongodb", "mongodb+srv"],
) -> None:
    """QueueBackendSettings validates newly registered backend kinds and optional SHM fields."""
    settings = msgspec.convert({"kind": kind}, type=QueueBackendSettings)
    assert settings.kind == kind and settings.backend_url == f"{kind}://"
    assert settings.capacity is None and settings.slot_bytes is None and settings.spill_dir is None

    shm_settings = QueueBackendSettings(kind="shm", capacity=128, slot_bytes=512, spill_dir="/tmp/vtb-queue-spill")
    assert shm_settings.capacity == 128
    assert shm_settings.slot_bytes == 512
    assert shm_settings.spill_dir == "/tmp/vtb-queue-spill"


@pytest.mark.parametrize("use_spill_dir", [False, True], ids=["shm-overflow", "file-spill"])
def test_shared_queue_custom_bounds_and_oversized_payload_spill(tmp_path: Path, use_spill_dir: bool) -> None:
    """SharedQueue round-trips payloads exceeding slot_bytes via SHM overflow or spill_dir."""
    ring_name = f"vtb-test-shm-spill-{uuid.uuid4().hex[:8]}"
    spill_dir = str(tmp_path / "spill") if use_spill_dir else None
    ring = SharedQueue(ring_name, capacity=8, slot_bytes=256, spill_dir=spill_dir)
    small_payload = b"inline-fast-path"
    large_payload = b"L" * 24_576
    updated_payload = b"U" * 32_768

    try:
        assert ring.capacity == 8 and ring.slot_bytes == 256 and ring.spill_dir == spill_dir
        assert ring.push(small_payload) == 1
        if spill_dir is not None:
            assert not Path(spill_dir).exists()
        assert ring.pop() == small_payload

        assert ring.push(large_payload) == 1
        if spill_dir is not None:
            assert len(list(Path(spill_dir).iterdir())) == 1
        assert ring.pop() == large_payload
        if spill_dir is not None:
            assert list(Path(spill_dir).iterdir()) == []

        assert ring.put_record("task:big", large_payload) is True
        assert ring.get_record("task:big") == large_payload
        assert ring.list_records("task:") == [("task:big", large_payload)]
        assert ring.cas_record("task:big", large_payload, updated_payload) is True
        assert ring.get_record("task:big") == updated_payload
        if spill_dir is not None:
            assert len(list(Path(spill_dir).iterdir())) == 1
        assert ring.cas_record("task:big", updated_payload, None) is True
        assert ring.get_record("task:big") is None
        if spill_dir is not None:
            assert list(Path(spill_dir).iterdir()) == []
    finally:
        ring.close()
        SharedQueue.unlink(ring_name)


@pytest.mark.parametrize(
    ("capacity", "slot_bytes", "spill_dir"),
    [
        (0, 64, None),
        (-1, 64, None),
        (4, 0, None),
        (4, -8, None),
        (4, 32, "/tmp/vtb-spill-invalid"),
    ],
    ids=["zero-cap", "neg-cap", "zero-slot", "neg-slot", "small-spill-slot"],
)
def test_shared_queue_invalid_bounds_raise_value_error(capacity: int, slot_bytes: int, spill_dir: str | None) -> None:
    """SharedQueue rejects non-positive capacity/slot_bytes and undersized spill slots."""
    with pytest.raises(ValueError):
        SharedQueue(
            f"vtb-test-shm-invalid-{uuid.uuid4().hex[:8]}",
            capacity=capacity,
            slot_bytes=slot_bytes,
            spill_dir=spill_dir,
        )


@pytest.mark.parametrize(
    "case", ["url-query", "url-spill-dir", "settings-fields", "settings-over-url", "kwargs-override"]
)
def test_shared_queue_backend_resolves_bounds_and_precedence(tmp_path: Path, case: str) -> None:
    """SharedQueueBackend resolves capacity, slot_bytes, and spill_dir by precedence."""
    ring_name = f"vtb-test-shm-cfg-{uuid.uuid4().hex[:8]}"
    spill_a = str(tmp_path / "spill-a")
    spill_b = str(tmp_path / "spill-b")
    backend: SharedQueueBackend | None = None

    try:
        if case == "url-query":
            built = build_backend(QueueConfig(backend_url=f"shm://{ring_name}?capacity=64&slot_bytes=512"))
            assert isinstance(built, SharedQueueBackend)
            backend = built
            expected_cap, expected_slot, expected_spill = 64, 512, None
        elif case == "url-spill-dir":
            built = build_backend(
                QueueConfig(backend_url=f"shm://{ring_name}?capacity=32&slot_bytes=256&spill_dir={spill_a}")
            )
            assert isinstance(built, SharedQueueBackend)
            backend = built
            expected_cap, expected_slot, expected_spill = 32, 256, spill_a
        elif case == "settings-fields":
            built = build_backend(
                QueueBackendSettings(
                    kind="shm", dsn=f"shm://{ring_name}", capacity=64, slot_bytes=512, spill_dir=spill_a
                )
            )
            assert isinstance(built, SharedQueueBackend)
            backend = built
            expected_cap, expected_slot, expected_spill = 64, 512, spill_a
        elif case == "settings-over-url":
            built = build_backend(
                QueueBackendSettings(
                    kind="shm",
                    dsn=f"shm://{ring_name}?capacity=16&slot_bytes=256&spill_dir={spill_a}",
                    capacity=128,
                )
            )
            assert isinstance(built, SharedQueueBackend)
            backend = built
            expected_cap, expected_slot, expected_spill = 128, 256, spill_a
        else:
            backend = SharedQueueBackend(
                QueueBackendSettings(
                    kind="shm",
                    dsn=f"shm://{ring_name}?capacity=16&slot_bytes=256&spill_dir={spill_a}",
                    capacity=128,
                    slot_bytes=512,
                    spill_dir=spill_a,
                ),
                capacity=256,
                slot_bytes=1024,
                spill_dir=spill_b,
            )
            expected_cap, expected_slot, expected_spill = 256, 1024, spill_b

        assert backend.ring_name == ring_name
        assert backend.capacity == expected_cap
        assert backend.slot_bytes == expected_slot
        assert backend.spill_dir == expected_spill
        assert backend.ring.capacity == expected_cap
        assert backend.ring.slot_bytes == expected_slot
        assert backend.ring.spill_dir == expected_spill
    finally:
        if backend is not None and backend._ring is not None:
            backend._ring.close()
        SharedQueue.unlink(ring_name)


@pytest.mark.parametrize(
    ("query_or_mode", "kwargs"),
    [
        ("?capacity=abc", {}),
        ("?capacity=0", {}),
        ("?capacity=-4", {}),
        ("?slot_bytes=0", {}),
        ("?slot_bytes=bad", {}),
        ("?capacity", {}),
        ("?capacity=8&capacity=16", {}),
        ("?unknown=1", {}),
        ("?spill_dir=", {}),
        ("#frag", {}),
        ("settings-zero-cap", {}),
        ("settings-neg-slot", {}),
        ("kwarg-zero-cap", {"capacity": 0}),
        ("kwarg-neg-slot", {"slot_bytes": -1}),
        ("kwarg-undersized-spill", {"slot_bytes": 32, "spill_dir": "/tmp/vtb-spill-bad"}),
    ],
)
def test_shared_queue_backend_rejects_invalid_bounds_and_queries(query_or_mode: str, kwargs: dict[str, Any]) -> None:
    """SharedQueueBackend raises ValueError for invalid shm:// query strings or non-positive bounds."""
    ring_name = f"vtb-test-shm-bad-{uuid.uuid4().hex[:8]}"
    try:
        with pytest.raises(ValueError):
            if query_or_mode == "settings-zero-cap":
                SharedQueueBackend(QueueBackendSettings(kind="shm", dsn=f"shm://{ring_name}", capacity=0))
            elif query_or_mode == "settings-neg-slot":
                SharedQueueBackend(QueueBackendSettings(kind="shm", dsn=f"shm://{ring_name}", slot_bytes=-8))
            elif query_or_mode.startswith("kwarg-"):
                SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}"), **kwargs)
            else:
                SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}{query_or_mode}"))
    finally:
        SharedQueue.unlink(ring_name)


@pytest.mark.parametrize("mode", ["url-shm-overflow", "settings-file-spill"])
async def test_shared_queue_backend_roundtrips_oversized_payload_with_spill(tmp_path: Path, mode: str) -> None:
    """SharedQueueBackend round-trips payloads exceeding 8192 bytes across enqueue, dequeue, ack, and get_task."""
    ring_name = f"vtb-test-shm-big-{uuid.uuid4().hex[:8]}"
    spill_dir = str(tmp_path / "spill") if mode == "settings-file-spill" else None
    config: QueueConfig | QueueBackendSettings = (
        QueueConfig(backend_url=f"shm://{ring_name}?capacity=16&slot_bytes=256", consumer_name="shm-big-worker")
        if mode == "url-shm-overflow"
        else QueueBackendSettings(
            kind="shm",
            dsn=f"shm://{ring_name}",
            consumer_name="shm-big-worker",
            capacity=16,
            slot_bytes=256,
            spill_dir=spill_dir,
        )
    )
    built = build_backend(config)
    assert isinstance(built, SharedQueueBackend)
    large_blob = "X" * 32_768
    large_result = "R" * 16_384

    try:
        assert built.capacity == 16 and built.slot_bytes == 256 and built.spill_dir == spill_dir
        await built.enqueue(
            TaskEnvelope(
                task_id="shm-oversized-1",
                task_name="jobs.process_blob",
                lane="io",
                kwargs={"blob": large_blob},
                metadata={"payload_bytes": len(large_blob)},
            )
        )
        queued_rec = await built.get_task("shm-oversized-1")
        assert queued_rec is not None and queued_rec.envelope is not None
        assert queued_rec.envelope.kwargs["blob"] == large_blob
        assert queued_rec.metadata["payload_bytes"] == 32_768

        claimed = await built.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1 and claimed[0].kwargs["blob"] == large_blob
        assert claimed[0].receipt_handle is not None
        built.store_result(
            TaskResultRecord(
                task_id="shm-oversized-1", status="completed", result=large_result, completed_at=time.time()
            )
        )
        assert await built.ack(claimed[0]) is True

        completed_rec = await built.get_task("shm-oversized-1")
        assert completed_rec is not None and completed_rec.status == "completed"
        assert completed_rec.result == large_result

        await built.close()
        reopened = built.ring
        assert reopened.capacity == 16 and reopened.slot_bytes == 256 and reopened.spill_dir == spill_dir
    finally:
        await built.close()
        built.unlink()


def _spawn_shared_queue_backend_consumer(ring_name: str, lane: Literal["cpu", "io", "agent"], out_queue: Any) -> None:
    async def _run() -> tuple[str, str, dict[str, Any], bool]:
        backend = SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="spawned-worker"))
        try:
            claimed = await backend.dequeue([lane], batch_size=1)
            assert len(claimed) == 1
            item = claimed[0]
            backend.store_result(
                TaskResultRecord(
                    task_id=item.task_id,
                    status="completed",
                    result={"sum": item.kwargs["a"] + item.kwargs["b"]},
                    completed_at=time.time(),
                )
            )
            acked = await backend.ack(item)
            return item.task_id, item.task_name, dict(item.kwargs), acked
        finally:
            await backend.close()

    out_queue.put(asyncio.run(_run()))


async def test_shared_queue_backend_cross_process_spawn_roundtrip() -> None:
    """Verify SharedQueueBackend enqueue, dequeue, and ack round-trip across spawned processes."""
    ring_name = f"vtb-test-shm-spawn-{uuid.uuid4().hex[:8]}"
    ctx = multiprocessing.get_context("spawn")
    out_queue: Any = ctx.Queue()
    producer = SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="producer"))
    task_id = f"shm-spawn-{uuid.uuid4().hex[:8]}"
    worker = None
    try:
        await producer.enqueue(
            TaskEnvelope(task_id=task_id, task_name="jobs.add", lane="io", kwargs={"a": 19, "b": 23})
        )
        worker = ctx.Process(target=_spawn_shared_queue_backend_consumer, args=(ring_name, "io", out_queue))
        worker.start()
        worker.join(timeout=15)
        assert worker.exitcode == 0

        claimed_id, claimed_name, claimed_kwargs, acked = out_queue.get(timeout=5)
        assert claimed_id == task_id and claimed_name == "jobs.add"
        assert claimed_kwargs == {"a": 19, "b": 23} and acked is True

        completed = await producer.get_task(task_id)
        assert completed is not None and completed.status == "completed" and completed.result == {"sum": 42}
    finally:
        if worker is not None and worker.is_alive():
            worker.terminate()
            worker.join(timeout=5)
        await producer.close()
        SharedQueue.unlink(ring_name)


async def test_shared_queue_backend_single_pass_dequeue_promotes_and_reclaims() -> None:
    """SharedQueueBackend.dequeue scans task: once, reclaims expired first, and promotes due scheduled inline."""
    ring_name = f"vtb-test-shm-1pass-{uuid.uuid4().hex[:8]}"
    backend = SharedQueueBackend(
        QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="w-1pass", visibility_timeout_seconds=30.0)
    )
    try:
        now = time.time()
        ring = backend.ring
        for idx in range(50):
            await backend.enqueue(TaskEnvelope(task_id=f"ready-{idx}", task_name="jobs.ready", lane="io", priority=0))
        for idx in range(5):
            sched_env = TaskEnvelope(
                task_id=f"sched-{idx}", task_name="jobs.sched", lane="io", priority=10, scheduled_at=now - 5.0
            )
            ring.put_record(
                f"task:{sched_env.task_id}",
                encode_json_bytes(backend._envelope_to_dict(sched_env, status="scheduled", seq=idx + 1)),
            )
        for idx in range(2):
            exp_env = TaskEnvelope(
                task_id=f"exp-{idx}", task_name="jobs.exp", lane="io", attempt=1, receipt_handle=f"old-handle-{idx}"
            )
            ring.put_record(
                f"task:{exp_env.task_id}",
                encode_json_bytes(
                    backend._envelope_to_dict(exp_env, status="in_flight", seq=idx + 1, locked_until=now - 10.0)
                ),
            )

        spy = _SpyRing(ring)
        backend._ring = cast("Any", spy)
        claimed = await backend.dequeue(["io"], batch_size=10)
        assert spy.list_calls == ["task:"]
        assert len(claimed) == 10
        assert [env.task_id for env in claimed[:2]] == ["exp-0", "exp-1"]
        assert [env.attempt for env in claimed[:2]] == [2, 2]
        assert {env.task_id for env in claimed[2:7]} == {f"sched-{idx}" for idx in range(5)}
        assert all(env.task_id.startswith("ready-") for env in claimed[7:])
    finally:
        backend._ring = None
        SharedQueue.unlink(ring_name)


async def test_shared_queue_backend_get_task_hits_result_without_dlq_scan_and_preserves_dlq_metadata() -> None:
    """SharedQueueBackend.get_task skips dlq: scans on completed results while preserving full DLQ records."""
    ring_name = f"vtb-test-shm-get-{uuid.uuid4().hex[:8]}"
    backend = SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="w-get"))
    try:
        ring = backend.ring
        for idx in range(100):
            dlq_env = TaskEnvelope(task_id=f"other-dlq-{idx}", task_name="jobs.other", lane="io")
            ring.put_record(
                f"dlq:dlq-{idx}",
                encode_json_bytes(
                    {
                        "dlq_id": f"dlq-{idx}",
                        "envelope": backend._envelope_to_dict(dlq_env, status="dlq", seq=0),
                        "error_type": "RuntimeError",
                        "error_message": f"err-{idx}",
                        "failed_at": time.time(),
                    }
                ),
            )
        backend.store_result(
            TaskResultRecord(task_id="done-1", status="completed", result={"ok": True}, completed_at=1234.5)
        )
        dead_env = TaskEnvelope(task_id="dead-1", task_name="jobs.dead", lane="cpu", metadata={"tenant": "acme"})
        ring.put_record(
            "dlq:dlq-target",
            encode_json_bytes(
                {
                    "dlq_id": "dlq-target",
                    "envelope": backend._envelope_to_dict(dead_env, status="dlq", seq=0),
                    "error_type": "ValueError",
                    "error_message": "bad input",
                    "failed_at": 2345.0,
                }
            ),
        )
        backend.store_result(
            TaskResultRecord(task_id="dead-1", status="dead_letter", error="ValueError: bad input", completed_at=2345.0)
        )

        spy = _SpyRing(ring)
        backend._ring = cast("Any", spy)
        completed_rec = await backend.get_task("done-1")
        assert (
            completed_rec is not None and completed_rec.status == "completed" and completed_rec.result == {"ok": True}
        )
        assert spy.list_calls == []

        dlq_rec = await backend.get_task("dead-1")
        assert dlq_rec is not None and dlq_rec.status == "dead_letter"
        assert dlq_rec.task_name == "jobs.dead" and dlq_rec.lane == "cpu"
        assert dlq_rec.metadata == {"tenant": "acme"} and dlq_rec.envelope is not None
        assert spy.list_calls == ["dlq:"]
    finally:
        backend._ring = None
        SharedQueue.unlink(ring_name)


def test_memory_queue_backend_concurrent_thread_safety() -> None:
    """MemoryQueueBackend handles concurrent 8-thread enqueue, dequeue, heartbeat, ack, and get_task safely."""
    backend = MemoryQueueBackend(QueueConfig(consumer_name="w-mt", visibility_timeout_seconds=30.0))
    threads = 8
    per_thread = 25
    total_tasks = threads * per_thread
    barrier = threading.Barrier(threads)
    acked_ids: list[str] = []
    acked_lock = threading.Lock()

    def _worker(worker_idx: int) -> None:
        loop = asyncio.new_event_loop()
        try:
            barrier.wait(timeout=5.0)
            for item_idx in range(per_thread):
                tid = f"mt-{worker_idx}-{item_idx}"
                backend.enqueue_sync(TaskEnvelope(task_id=tid, task_name="jobs.mt", lane="io"))
                claimed = loop.run_until_complete(backend.dequeue(["io"], batch_size=2))
                for env in claimed:
                    assert env.task_id in loop.run_until_complete(backend.heartbeat(env)).touched_job_ids
                    assert loop.run_until_complete(backend.get_task(env.task_id)) is not None
                    assert loop.run_until_complete(backend.ack(env)) is True
                    with acked_lock:
                        acked_ids.append(env.task_id)
        finally:
            loop.close()

    with ThreadPoolExecutor(max_workers=threads) as pool:
        for fut in [pool.submit(_worker, idx) for idx in range(threads)]:
            fut.result()

    drain_loop = asyncio.new_event_loop()
    try:
        while True:
            remaining = drain_loop.run_until_complete(backend.dequeue(["io"], batch_size=32))
            if not remaining:
                break
            for env in remaining:
                assert drain_loop.run_until_complete(backend.ack(env)) is True
                acked_ids.append(env.task_id)
        stats = drain_loop.run_until_complete(backend.get_statistics())
    finally:
        drain_loop.close()

    assert len(acked_ids) == total_tasks and len(set(acked_ids)) == total_tasks
    assert stats["completed"] == total_tasks and stats["total"] == total_tasks
    assert all(count >= 0 for count in stats.values())


async def test_memory_queue_backend_priority_expiry_heartbeat_cancel_and_filtering() -> None:
    """MemoryQueueBackend orders priorities, expires ready and scheduled envelopes, and filters list_tasks."""
    backend = MemoryQueueBackend(QueueConfig(visibility_timeout_seconds=0.05))
    now = time.time()
    low = _make_envelope(task_id="t-low", priority=1, queue="q1", idempotency_key="idem-1")
    high = _make_envelope(task_id="t-high", priority=10, queue="q1")
    mid = _make_envelope(task_id="t-mid", priority=5, queue="q1")
    assert backend.enqueue_sync(low).task_id == "t-low"
    assert backend.enqueue_sync(_make_envelope(task_id="t-dup", idempotency_key="idem-1")).task_id == "t-low"
    await backend.enqueue(high)
    await backend.enqueue(mid)

    await backend.enqueue(_make_envelope(task_id="t-exp-ready", priority=20, expires_at=now - 5.0, queue="q1"))
    await backend.enqueue(
        _make_envelope(task_id="t-exp-sched", scheduled_at=now + 100.0, expires_at=now - 5.0, queue="q1")
    )
    backend._scheduled.append(
        _make_envelope(task_id="t-due-exp", scheduled_at=now - 1.0, expires_at=now - 0.5, queue="q1")
    )
    await backend.enqueue(_make_envelope(task_id="t-future", scheduled_at=now + 60.0, queue="q2"))

    claimed = await backend.dequeue(["io"], batch_size=3)
    assert [e.task_id for e in claimed] == ["t-high", "t-mid", "t-low"]
    exp_rec = await backend.get_task("t-exp-ready")
    assert exp_rec is not None and exp_rec.status == "expired"

    assert await backend.request_cancel("t-high") is True
    assert await backend.request_cancel("missing-id") is False
    hb_env = await backend.heartbeat(claimed[0], lease_seconds=5.0)
    assert hb_env.touched_job_ids == frozenset({"t-high"})
    assert hb_env.cancel_requested_job_ids == frozenset({"t-high"})
    assert (await backend.heartbeat(_make_envelope(task_id="not-in-flight"))).missed_job_ids == frozenset(
        {"not-in-flight"}
    )
    hb_seq = await backend.heartbeat(["t-high", "", "ghost"])
    assert hb_seq.touched_job_ids == frozenset({"t-high"}) and hb_seq.missed_job_ids == frozenset({"ghost"})

    assert await backend.release(_make_envelope(task_id="no-handle")) is False
    assert await backend.release(claimed[1], delay_seconds=30.0) is True
    assert await backend.release(claimed[2]) is True
    reclaimed_low = await backend.dequeue(["io"], batch_size=1)
    assert reclaimed_low[0].task_id == "t-low"
    assert await backend.nack(reclaimed_low[0], error="fatal", send_to_dlq=True) is not None
    assert await backend.replay_dlq("t-low") is not None

    assert await backend.cancel_task("t-low") is True
    assert await backend.cancel_task("t-future") is True
    assert await backend.cancel_task("t-high", include_running=False) is False
    assert await backend.cancel_task("t-high", include_running=True) is True
    assert await backend.cancel_task("unknown") is False
    assert await backend.retry_task("t-low") is not None
    assert await backend.retry_task("unknown") is None

    await backend.astore_result(TaskResultRecord(task_id="t-high", status="completed", result={"ok": True}))
    res = await backend.aget_result("t-high")
    assert res is not None and res.result == {"ok": True}
    tasks_filtered, total = await backend.list_tasks(
        status="ready", queue="q1", lane="io", task_name="demo.work", key="idem-1"
    )
    assert total == 1 and tasks_filtered[0].task_id == "t-low"
    assert (await backend.get_statistics(queue="q1"))["total"] >= 1
    assert await backend.purge_terminal(limit=2) == 2
    assert await backend.reserve_identity("id-exp", "t-1", ttl_seconds=0.001) is True
    assert await backend.reserve_identity("id-exp", "t-1", ttl_seconds=10.0) is True
    assert await backend.renew_lease("missing-lease", "w2", 10.0) is None
    await backend.close()


async def test_shared_queue_backend_branches(monkeypatch: pytest.MonkeyPatch) -> None:
    """SharedQueueBackend exercises duplicate idempotency, expiry, cancel, heartbeat, DLQ, and retry edges."""
    monkeypatch.setattr(queue_core_mod, "SharedQueue", _FakeSharedQueue)
    backend = queue_core_mod.SharedQueueBackend(
        QueueConfig(backend_url="shm://test-ring?capacity=64&slot_bytes=4096", visibility_timeout_seconds=1.0)
    )
    now = time.time()
    e1 = _make_envelope(task_id="shm-1", lane="io", idempotency_key="shm-idem", priority=5, max_retries=2)
    assert backend.enqueue_sync(e1).task_id == "shm-1"
    dup_returned = backend.enqueue_sync(
        _make_envelope(task_id="shm-dup", lane="cpu", idempotency_key="shm-idem", priority=1, max_retries=9)
    )
    assert dup_returned.task_id == "shm-1" and dup_returned.lane == "io"
    assert dup_returned.priority == 5 and dup_returned.max_retries == 2
    await backend.enqueue(_make_envelope(task_id="shm-sched", lane="io", scheduled_at=now + 60.0))
    await backend.enqueue(_make_envelope(task_id="shm-exp", lane="io", expires_at=now - 5.0))
    assert await backend.expire_overdue(now=now) == 1

    claimed = await backend.dequeue(["io"], batch_size=2)
    assert [env.task_id for env in claimed] == ["shm-1"]
    assert await backend.request_cancel("") is False
    assert await backend.request_cancel("shm-1") is True
    hb_env = await backend.heartbeat(claimed[0], lease_seconds=5.0)
    assert hb_env.touched_job_ids == frozenset({"shm-1"})
    assert hb_env.cancel_requested_job_ids == frozenset({"shm-1"})
    assert (await backend.heartbeat(_make_envelope(task_id="no-handle"))).missed_job_ids == frozenset({"no-handle"})
    hb_seq = await backend.heartbeat(["shm-1", "missing"])
    assert hb_seq.touched_job_ids == frozenset({"shm-1"}) and hb_seq.missed_job_ids == frozenset({"missing"})

    assert await backend.release(_make_envelope(task_id="no-handle")) is False
    assert await backend.release(claimed[0], delay_seconds=0.0) is True
    reclaimed = await backend.dequeue(["io"], batch_size=1)
    assert await backend.nack(reclaimed[0], error="retry", delay_seconds=0.0) is None
    reclaimed_2 = await backend.dequeue(["io"], batch_size=1)
    assert await backend.nack(reclaimed_2[0], error=RuntimeError("fatal"), send_to_dlq=True) is not None
    assert await backend.retry_task("shm-1") is not None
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
    assert (await backend.get_statistics())["total"] >= 1
    assert await backend.purge_terminal(limit=5) >= 1
    await backend.close()


async def test_memory_and_shared_reclaim_enforces_expiry_and_max_retries_and_evicts_idempotency() -> None:
    """MemoryQueueBackend and SharedQueueBackend DLQ/expire overdue in-flight tasks and evict memory idempotency."""
    now = time.time()
    mem = MemoryQueueBackend(QueueConfig(visibility_timeout_seconds=0.01))
    await mem.enqueue(
        TaskEnvelope(
            task_id="mem-exp-inflight",
            task_name="work",
            lane="io",
            expires_at=now - 1.0,
            idempotency_key="idem-exp",
        )
    )
    mem._lanes["io"].clear()
    expired_env = TaskEnvelope(
        task_id="mem-exp-inflight",
        task_name="work",
        lane="io",
        expires_at=now - 1.0,
        idempotency_key="idem-exp",
        receipt_handle="h-exp",
    )
    mem._in_flight["h-exp"] = (expired_env, now - 0.5)
    await mem.enqueue(
        TaskEnvelope(
            task_id="mem-exhaust",
            task_name="work",
            lane="io",
            attempt=2,
            max_retries=2,
            idempotency_key="idem-exhaust",
        )
    )
    claimed_ex = await mem.dequeue(["io"], batch_size=1)
    assert [env.task_id for env in claimed_ex] == ["mem-exhaust"]
    assert claimed_ex[0].receipt_handle is not None
    mem._in_flight[claimed_ex[0].receipt_handle] = (claimed_ex[0], now - 0.5)
    assert await mem.dequeue(["io"], batch_size=2) == []
    assert (await mem.get_task("mem-exp-inflight")) is not None
    exp_task = await mem.get_task("mem-exp-inflight")
    assert exp_task is not None and exp_task.status == "expired"
    assert "idem-exp" not in mem._idempotency_keys
    assert "idem-exp" not in mem._idempotency_envelopes
    dlq_entries = await mem.list_dlq()
    assert len(dlq_entries) == 1 and dlq_entries[0].envelope.task_id == "mem-exhaust"
    assert dlq_entries[0].error_type == "VisibilityTimeoutExpired"

    await mem.enqueue(TaskEnvelope(task_id="mem-done", task_name="work", lane="io", idempotency_key="idem-done"))
    done_claimed = await mem.dequeue(["io"], batch_size=1)
    assert await mem.ack(done_claimed[0]) is True
    assert "idem-done" not in mem._idempotency_keys
    assert "idem-done" not in mem._idempotency_envelopes
    await mem.close()

    ring_name = f"vtb-test-shm-dlq-{uuid.uuid4().hex[:8]}"
    shm = SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}", visibility_timeout_seconds=1.0))
    try:
        shm.ring.put_record(
            "task:shm-exp-inflight",
            encode_json_bytes(
                shm._envelope_to_dict(
                    TaskEnvelope(
                        task_id="shm-exp-inflight",
                        task_name="work",
                        lane="io",
                        expires_at=now - 1.0,
                        receipt_handle="sh-1",
                    ),
                    status="in_flight",
                    seq=1,
                    locked_until=now - 0.5,
                )
            ),
        )
        shm.ring.put_record(
            "task:shm-exhaust",
            encode_json_bytes(
                shm._envelope_to_dict(
                    TaskEnvelope(
                        task_id="shm-exhaust",
                        task_name="work",
                        lane="io",
                        attempt=3,
                        max_retries=3,
                        receipt_handle="sh-2",
                    ),
                    status="in_flight",
                    seq=2,
                    locked_until=now - 0.5,
                )
            ),
        )
        assert await shm.dequeue(["io"], batch_size=2) == []
        assert shm.ring.get_record("task:shm-exp-inflight") is None
        shm_dlq = await shm.list_dlq()
        assert len(shm_dlq) == 1 and shm_dlq[0].envelope.task_id == "shm-exhaust"
        assert shm_dlq[0].error_type == "VisibilityTimeoutExpired"
    finally:
        shm._ring = None
        SharedQueue.unlink(ring_name)


async def test_resp_append_before_ack_rollback_ttl_clamp_quarantine_and_chunked_scan() -> None:
    """RESPStreamQueueBackend appends before ack/del, rolls back stale claims, clamps TTLs, and paginates scans."""

    class _TrackingRespClient(FakeRedisStreamClient):
        def __init__(self) -> None:
            super().__init__()
            self.ops: list[str] = []
            self.px_values: list[int | None] = []
            self.xrange_counts: list[int | None] = []

        async def xadd(
            self,
            stream: str,
            fields: Any,
            id: str = "*",
            maxlen: int | None = None,
            approximate: bool = True,
        ) -> str:
            self.ops.append(f"xadd:{stream}")
            return await super().xadd(stream, fields, id=id, maxlen=maxlen, approximate=approximate)

        async def zadd(self, key: str, mapping: Any) -> int:
            self.ops.append(f"zadd:{key}")
            return await super().zadd(key, mapping)

        async def xack(self, stream: str, group: str, *ids: str) -> int:
            self.ops.append(f"xack:{stream}")
            return await super().xack(stream, group, *ids)

        async def xdel(self, stream: str, *ids: str) -> int:
            self.ops.append(f"xdel:{stream}")
            return await super().xdel(stream, *ids)

        async def set(self, key: str, value: str, nx: bool = False, px: int | None = None) -> bool:
            self.px_values.append(px)
            return await super().set(key, value, nx=nx, px=px)

        async def xrange(
            self,
            stream: str,
            min: str = "-",
            max: str = "+",
            count: int | None = None,
        ) -> list[tuple[str, dict[str, Any]]]:
            self.xrange_counts.append(count)
            return await super().xrange(stream, min=min, max=max, count=count)

        async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any:
            if "XACK" in script and "XADD" in script:
                self.ops.append(f"lua_ack_xadd:{keys_and_args[1]}")
            elif "XACK" in script and "ZADD" in script:
                self.ops.append(f"lua_ack_zadd:{keys_and_args[1]}")
            return await super().eval(script, numkeys, *keys_and_args)

    client = _TrackingRespClient()
    backend = RedisQueueBackend(QueueConfig(backend_url="redis://127.0.0.1:6379/0"), client=client)

    await backend.astore_result(TaskResultRecord(task_id="ttl-1", status="completed"), ttl_seconds=0.0)
    await backend.reserve_identity("id-ttl", "ttl-1", ttl_seconds=0.0)
    await backend.acquire_lease("lease-ttl", "owner-1", ttl_seconds=0.0)
    assert client.px_values[:3] == [1, 1, 1]

    await backend.enqueue(_make_envelope(task_id="ord-1", lane="io", max_retries=2))
    claimed = await backend.dequeue(["io"], batch_size=1)
    client.ops.clear()
    assert await backend.release(claimed[0]) is True
    assert "lua_ack_xadd:vtb:queue:lane:io" in client.ops
    assert client.ops.index("lua_ack_xadd:vtb:queue:lane:io") < client.ops.index("xadd:vtb:queue:lane:io")
    assert client.ops.index("xack:vtb:queue:lane:io") < client.ops.index("xadd:vtb:queue:lane:io")

    reclaimed = await backend.dequeue(["io"], batch_size=1)
    client.ops.clear()
    assert await backend.nack(reclaimed[0], error="boom", send_to_dlq=True) is not None
    assert "lua_ack_xadd:vtb:queue:dlq" in client.ops
    assert client.ops.index("xack:vtb:queue:lane:io") < client.ops.index("xadd:vtb:queue:dlq")

    dlq_entries = await backend.list_dlq()
    client.ops.clear()
    assert await backend.replay_dlq(dlq_entries[0].dlq_id) is not None
    assert client.ops.index("xadd:vtb:queue:lane:io") < client.ops.index("xdel:vtb:queue:dlq")

    stale = msgspec.structs.replace(reclaimed[0], receipt_handle="stale-id")
    client.ops.clear()
    assert await backend.release(stale, delay_seconds=5.0) is False
    assert "lua_ack_zadd:vtb:queue:scheduled" in client.ops
    assert "zadd:vtb:queue:scheduled" not in client.ops
    assert client._zsets["vtb:queue:scheduled"] == {}

    assert ":scheduled:quarantine" in resp_queue_mod.PROMOTE_SCHEDULED_LUA
    assert "type(lane) ~= 'string' or lane == ''" in resp_queue_mod.PROMOTE_SCHEDULED_LUA

    for idx in range(520):
        await client.xadd(
            "vtb:queue:lane:cpu",
            {"payload": encode_json_bytes(_make_envelope(task_id=f"c-{idx}", lane="cpu")).decode("utf-8")},
        )
    client.xrange_counts.clear()
    tasks, total = await backend.list_tasks(lane="cpu", status="ready", limit=10)
    assert total == 520 and len(tasks) == 10
    assert all(count is not None and count <= resp_queue_mod._XRANGE_SCAN_CHUNK for count in client.xrange_counts)
    assert len(client.xrange_counts) >= 2
    await backend.close()


async def test_memory_queue_backend_expires_overdue_ready_lane_tasks() -> None:
    """MemoryQueueBackend._expire_overdue_sync expires overdue unclaimed ready tasks waiting in lanes."""
    now = time.time()
    backend = MemoryQueueBackend()
    overdue_env = _make_envelope(task_id="lane-expired-1", lane="io", idempotency_key="idem-lane-exp")
    overdue_env = msgspec.structs.replace(overdue_env, expires_at=now - 10.0)
    live_env = _make_envelope(task_id="lane-live-1", lane="io")
    live_env = msgspec.structs.replace(live_env, expires_at=now + 60.0)

    await backend.enqueue(overdue_env)
    await backend.enqueue(live_env)

    claimed = await backend.dequeue(["io"], batch_size=2)
    assert [env.task_id for env in claimed] == ["lane-live-1"]
    expired_rec = await backend.get_task("lane-expired-1")
    assert expired_rec is not None
    assert expired_rec.status == "expired"
    assert "idem-lane-exp" not in backend._idempotency_keys
    await backend.close()
