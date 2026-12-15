"""Unit tests for queue backend configuration, stores, Lua promotion, and channel wiring."""

import asyncio
import contextlib
import logging
import sys
import time
import types
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, cast
from unittest.mock import Mock, call

import msgspec
import pytest

import vertebra.framework.queues.backends.redis as redis_queue_mod
import vertebra.framework.queues.backends.resp as resp_queue_mod
import vertebra.framework.queues.backends.sql as sql_queue_mod
import vertebra.framework.queues.backends.valkey as valkey_queue_mod
import vertebra.framework.realtime.channels as channels_mod
from tests.unit.framework._queue_doubles import (
    FakeRedisStreamClient,
    InMemoryAsyncNotificationSource,
    InMemoryAsyncRESPQueueStoreDriver,
    InMemoryRESPQueueStoreDriver,
    StatefulAsyncQueueStore,
)
from vertebra._vertebra import ConnectionFailure, OperationalError, ProgrammingError, SharedQueue
from vertebra.db.adapters.oracle.queue import AsyncOracleQueueStore, SyncOracleQueueStore
from vertebra.db.adapters.postgres import PostgreSQLConfig
from vertebra.db.adapters.postgres.queue import AsyncPostgresQueueStore, SyncPostgresQueueStore
from vertebra.db.adapters.redis import AsyncRedisQueueStore, SyncRedisQueueStore
from vertebra.db.adapters.redis.queue import (
    AsyncRedisQueueStore as DirectAsyncRedisQueueStore,
)
from vertebra.db.adapters.redis.queue import (
    SyncRedisQueueStore as DirectSyncRedisQueueStore,
)
from vertebra.db.driver import AsyncQueueStore, QueueEntry, QueueReservation, SyncQueueStore
from vertebra.db.driver._resp_queue import AsyncRESPQueueStore, SyncRESPQueueStore
from vertebra.db.driver.capabilities import AsyncQueueReleaseCapable, SyncQueueReleaseCapable
from vertebra.extensions.litestar.queues.backend import StoreQueueBackend, StoreQueueBackendConfig
from vertebra.extensions.litestar.queues.shm_backend import SharedQueueBackendConfig
from vertebra.framework.queues import (
    AsyncRESPStreamClient,
    DeadLetterEntry,
    MemoryQueueBackend,
    OracleQueueBackend,
    PostgreSQLQueueBackend,
    QueueBackendSettings,
    QueueConfig,
    QueueService,
    RedisQueueBackend,
    SharedQueueBackend,
    SpannerQueueBackend,
    TaskEnvelope,
    TaskResultRecord,
    ValkeyQueueBackend,
    task,
)
from vertebra.framework.queues.backends.core import (
    ValkeyQueueBackend as BackendsValkeyQueueBackend,
)
from vertebra.framework.queues.backends.shm import (
    cas_delete_fenced_record,
    cas_record_update,
    drain_ring_wakeups,
    emit_ring_wakeup,
)
from vertebra.framework.queues.backends.valkey import (
    AsyncRESPStreamClient as DirectValkeyStreamClient,
)
from vertebra.framework.queues.backends.valkey import (
    ValkeyQueueBackend as DirectValkeyQueueBackend,
)
from vertebra.typing import (
    ImproperConfigurationError,
    MissingDependencyError,
    reset_dependency_cache,
)
from vertebra.utils.serializers import decode_json, encode_json_bytes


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
    updated = cas_record_update(ring, "k", decode=bytearray, encode=bytes, mutate=increment)
    assert updated == bytearray(b"e")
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


@pytest.mark.anyio
async def test_oracle_queue_backend_requires_native_oracle_and_store(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OracleQueueBackend raises MissingDependencyError when vertebra._oracle is absent and validates DSN without a store."""
    monkeypatch.setitem(sys.modules, "vertebra._oracle", None)
    reset_dependency_cache("vertebra._oracle")
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            OracleQueueBackend(QueueConfig(backend_url="oracle://localhost:1521/FREEPDB1"))
        assert exc_info.value.package == "vertebra-core[oracle]"
        assert exc_info.value.install_package == "vertebra-core[oracle]"

        with pytest.raises(MissingDependencyError) as svc_exc:
            QueueService(QueueConfig(backend_url="oracle://localhost:1521/FREEPDB1"))
        assert svc_exc.value.package == "vertebra-core[oracle]"

        cfg = QueueConfig(backend_url="oracle://localhost:1521/FREEPDB1")
        backend = OracleQueueBackend(cfg, store=cast("Any", StatefulAsyncQueueStore()))
        service = QueueService(cfg, backend=backend)

        def oracle_ping(val: int) -> int:
            return val + 1

        service.register(task(name="oracle_ping", lane="io")(oracle_ping))
        await service.enqueue("oracle_ping", 41)
        assert await service.drain_once(("io",)) == [42]
        await service.close()

        monkeypatch.setitem(sys.modules, "vertebra._oracle", types.ModuleType("vertebra._oracle"))
        reset_dependency_cache("vertebra._oracle")
        with pytest.raises(ImproperConfigurationError, match="is unsupported"):
            OracleQueueBackend(QueueConfig())
        with pytest.raises(ImproperConfigurationError, match="configured Oracle DSN, driver, or store") as cfg_exc:
            OracleQueueBackend(QueueConfig(backend_url="oracle://"))
        assert "executor" not in str(cfg_exc.value).lower()
    finally:
        reset_dependency_cache("vertebra._oracle")


@pytest.mark.anyio
async def test_postgres_queue_backend_requires_native_postgres_and_store(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PostgreSQLQueueBackend raises MissingDependencyError when vertebra._postgres is absent and validates DSN without a store."""
    monkeypatch.setitem(sys.modules, "vertebra._postgres", None)
    reset_dependency_cache("vertebra._postgres")
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            PostgreSQLQueueBackend(QueueConfig(backend_url="postgresql://localhost:5432/vtb"))
        assert exc_info.value.package == "vertebra-core[postgres]"
        assert "vertebra-core[postgres]" in exc_info.value.hint

        with pytest.raises(MissingDependencyError) as svc_exc:
            QueueService(QueueConfig(backend_url="postgres://localhost:5432/vtb"))
        assert svc_exc.value.package == "vertebra-core[postgres]"

        pg_config = PostgreSQLConfig(
            dsn="postgresql://pooler:6432/db",
            direct_dsn="postgresql://primary:5432/db",
        )
        qcfg = QueueConfig(backend_url="postgresql://pooler:6432/db")
        backend = PostgreSQLQueueBackend(qcfg, postgres_config=pg_config, store=cast("Any", StatefulAsyncQueueStore()))
        assert backend.direct_dsn == "postgresql://primary:5432/db"
        service = QueueService(qcfg, backend=backend)

        def pg_ping(val: int) -> int:
            return val * 2

        service.register(task(name="pg_ping", lane="io")(pg_ping))
        await service.enqueue("pg_ping", 21)
        assert await service.drain_once(("io",)) == [42]
        await service.close()

        monkeypatch.setitem(sys.modules, "vertebra._postgres", types.ModuleType("vertebra._postgres"))
        reset_dependency_cache("vertebra._postgres")
        with pytest.raises(ImproperConfigurationError, match="do not support memory:// DSNs"):
            PostgreSQLQueueBackend(QueueConfig())
        with pytest.raises(ImproperConfigurationError, match="configured PostgreSQL DSN, driver, or store") as cfg_exc:
            PostgreSQLQueueBackend(QueueConfig(backend_url="postgresql://"))
        assert "executor" not in str(cfg_exc.value).lower()
    finally:
        reset_dependency_cache("vertebra._postgres")


def test_redis_queue_backend_requires_redis_and_host(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """RedisQueueBackend requires vertebra._redis and a valid URL, while ValkeyQueueBackend requires vertebra._valkey."""
    monkeypatch.setitem(sys.modules, "vertebra._redis", None)
    reset_dependency_cache("vertebra._redis")
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            RedisQueueBackend(QueueConfig(backend_url="redis://localhost:6379/0"))
        assert exc_info.value.package == "vertebra-core[redis]"
        assert exc_info.value.install_package == "vertebra-core[redis]"
    finally:
        monkeypatch.delitem(sys.modules, "vertebra._redis", raising=False)
        reset_dependency_cache("vertebra._redis")

    monkeypatch.setitem(sys.modules, "vertebra._valkey", None)
    reset_dependency_cache("vertebra._valkey")
    try:
        with pytest.raises(MissingDependencyError) as svc_exc:
            QueueService(QueueConfig(backend_url="valkey://localhost:6379/0"))
        assert svc_exc.value.package == "vertebra-core[valkey]"

        fake = FakeRedisStreamClient()
        assert isinstance(fake, AsyncRESPStreamClient)
        injected = ValkeyQueueBackend(client=fake)
        assert injected.client is fake
    finally:
        monkeypatch.delitem(sys.modules, "vertebra._valkey", raising=False)
        reset_dependency_cache("vertebra._valkey")

    with pytest.raises(ImproperConfigurationError, match="has no host"):
        ValkeyQueueBackend(QueueConfig(backend_url="valkey:///0"))

    fake = FakeRedisStreamClient()
    injected_redis = RedisQueueBackend(client=fake)
    assert injected_redis.client is fake

    with pytest.raises(ImproperConfigurationError, match="has no host"):
        RedisQueueBackend(QueueConfig(backend_url="redis:///0"))


@pytest.mark.parametrize(
    ("url", "valid", "expected_err"),
    [
        ("redis://127.0.0.1:6379/0", True, None),
        ("rediss://127.0.0.1:6380/0", True, None),
        ("unix:///tmp/redis.sock", True, None),
        ("memory://", False, "does not support memory://"),
        ("valkey://localhost:6379/0", False, "valkey:// URLs are not supported by RedisQueueBackend"),
        ("valkeys://localhost:6380/0", False, "valkey:// URLs are not supported by RedisQueueBackend"),
    ],
)
def test_redis_queue_backend_url_schemes(url: str, valid: bool, expected_err: str | None) -> None:
    """RedisQueueBackend accepts redis://, rediss://, and unix:// while rejecting memory:// and valkey://."""
    if valid:
        backend = RedisQueueBackend(QueueConfig(backend_url=url), client=FakeRedisStreamClient())
        assert backend is not None
    else:
        with pytest.raises(ImproperConfigurationError, match=expected_err or ""):
            RedisQueueBackend(QueueConfig(backend_url=url))


@pytest.mark.parametrize(
    ("url", "valid", "expected_err"),
    [
        ("valkey://127.0.0.1:6379/0", True, None),
        ("valkeys://127.0.0.1:6380/0", True, None),
        ("unix:///tmp/valkey.sock", True, None),
        ("memory://", False, "does not support memory://"),
        ("redis://localhost:6379/0", False, "redis:// URLs are not supported by ValkeyQueueBackend"),
        ("rediss://localhost:6380/0", False, "redis:// URLs are not supported by ValkeyQueueBackend"),
    ],
)
def test_valkey_queue_backend_url_schemes(url: str, valid: bool, expected_err: str | None) -> None:
    """ValkeyQueueBackend accepts valkey://, valkeys://, and unix:// while rejecting memory:// and redis://."""
    if valid:
        backend = ValkeyQueueBackend(QueueConfig(backend_url=url), client=FakeRedisStreamClient())
        assert backend is not None
    else:
        with pytest.raises(ImproperConfigurationError, match=expected_err or ""):
            ValkeyQueueBackend(QueueConfig(backend_url=url))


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


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("backend_cls", "backend_url", "lua_src"),
    [
        (RedisQueueBackend, "redis://127.0.0.1:6379/0", redis_queue_mod._PROMOTE_SCHEDULED_LUA),
        (ValkeyQueueBackend, "valkey://127.0.0.1:6379/0", valkey_queue_mod._PROMOTE_SCHEDULED_LUA),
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
    raw = encode_json_bytes(env)
    decoded = decode_json(raw)
    assert isinstance(decoded, list)
    assert decoded[1] == "dispatch_webhook"
    assert decoded[2] == "agent"

    assert "data.lane or data[3]" in lua_src
    assert "data.task_name or data[2]" in lua_src
    assert "if ok and data and lane then" in lua_src

    client = FakeRedisStreamClient()
    backend = backend_cls(QueueConfig(backend_url=backend_url), client=client)
    await backend.enqueue(msgspec.structs.replace(env, scheduled_at=None))
    claimed = await backend.dequeue(["agent"], batch_size=1)
    assert len(claimed) == 1
    dlq_res = await backend.nack(claimed[0], error="retry me", delay_seconds=5.0)
    assert dlq_res is None
    assert len(client._zsets["vtb:queue:scheduled"]) == 1
    promoted = await backend.promote_scheduled(now=time.time() + 10.0)
    assert promoted == 1
    reclaimed = await backend.dequeue(["agent"], batch_size=1)
    assert len(reclaimed) == 1
    assert reclaimed[0].attempt == 2
    await backend.close()


@pytest.mark.anyio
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

    ora_drv_any: Any = _RecordingOracleDriver()
    ora_sync_sql_store = SyncOracleQueueStore(ora_drv_any, table_name="custom_ora_jobs")
    assert ora_sync_sql_store.reap_stale() == 1
    assert "attempt >= max_attempts THEN 'dead_letter'" in executed_oracle_sql[0]
    assert "ELSE attempt + 1" in executed_oracle_sql[0]
    popped_ora = ora_sync_sql_store.pop_dead_letter("ora-dlq-1")
    assert popped_ora is not None
    assert popped_ora.job_id == "ora-dlq-1"
    assert any("DELETE FROM custom_ora_jobs" in s for s in executed_oracle_sql)

    store = StatefulAsyncQueueStore()
    await store.enqueue(
        QueueEntry(
            job_id="zombie-job",
            queue="io",
            task_name="work",
            payload=b"{}",
            attempt=1,
            max_attempts=2,
        )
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


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("backend_kind", "backend_cls"),
    [
        ("postgres", PostgreSQLQueueBackend),
        ("oracle", OracleQueueBackend),
    ],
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
    resolved_store: Any = native_backend.store
    assert resolved_store is backing_store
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


@pytest.mark.anyio
@pytest.mark.parametrize(("payload", "expected"), [(b'{"sum":42}', {"sum": 42}), (b"\xff\x00", b"\xff\x00")])
async def test_store_queue_result_preserves_binary_payloads(payload: bytes, expected: object) -> None:
    store = StatefulAsyncQueueStore()
    task_id = uuid.uuid4()
    await store.enqueue(QueueEntry(job_id=str(task_id), queue="default", task_name="work", payload=b"", result=payload))
    record = await StoreQueueBackend(store=store).get_task(task_id)
    assert record is not None
    assert record.result == expected


@pytest.mark.anyio
async def test_litestar_targeted_claim_requires_safe_release(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delattr(StatefulAsyncQueueStore, "claim_job")
    monkeypatch.delattr(StatefulAsyncQueueStore, "release")
    backend = StoreQueueBackend(store=StatefulAsyncQueueStore())
    first = await backend.enqueue("first", max_retries=0)
    target = await backend.enqueue("second")

    with pytest.raises(ImproperConfigurationError, match="claim_job.*release"):
        await backend.claim_task(target.id)

    claimed = await backend.claim_many(limit=2)
    assert [(item.id, item.retry_count) for item in claimed] == [(first.id, 0), (target.id, 0)]


@pytest.mark.anyio
async def test_litestar_batch_claim_releases_a_retried_target(monkeypatch: pytest.MonkeyPatch) -> None:
    """A retry between lookup and batch claim must not change the caller's attempt."""
    store = StatefulAsyncQueueStore()
    backend = StoreQueueBackend(store=store)
    task = await backend.enqueue("work", max_retries=3)
    claim_job = store.claim_job
    claim = store.claim
    monkeypatch.delattr(StatefulAsyncQueueStore, "claim_job")

    async def claim_after_retry(**kwargs: Any) -> list[QueueEntry]:
        first = await claim_job(str(task.id), worker_id="competitor")
        assert first is not None
        assert await store.nack(first.job_id, attempt=first.attempt, error="retry", retry_delay_s=0.0)
        return await claim(**kwargs)

    monkeypatch.setattr(store, "claim", claim_after_retry)
    assert await backend.claim_task(task.id, expected_retry_count=0) is None
    available = await claim(queues=("default",), worker_id="next")
    assert [(entry.job_id, entry.attempt) for entry in available] == [(str(task.id), 2)]


@pytest.mark.anyio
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

    rec_pending = await backend.enqueue("pending_job")
    rec_sched = await backend.enqueue("sched_job", scheduled_at=datetime.now(UTC) + timedelta(minutes=10))
    rec_cancel = await backend.enqueue("cancel_job")
    assert await backend.cancel_task(rec_cancel.id) is True

    stats = await backend.get_statistics(queue="default")
    assert stats.pending == 1
    assert stats.scheduled == 1
    assert stats.running == 0
    assert stats.completed == 1
    assert stats.failed == 1
    assert stats.cancelled == 1
    _ = (rec_pending, rec_sched)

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


def test_create_channels_backend_postgres_and_oracle_wiring(monkeypatch: pytest.MonkeyPatch) -> None:
    """create_channels_backend passes dsn=url to PostgreSQLConfig and OracleConfig with canonical driver names."""
    recorded: list[tuple[str, Any, Any]] = []

    class _FakePgConfig:
        def __init__(self, *, dsn: str = "", **kwargs: Any) -> None:
            self.dsn = dsn
            self.kwargs = kwargs

    class _FakeOraConfig:
        def __init__(self, *, dsn: str = "", **kwargs: Any) -> None:
            self.dsn = dsn
            self.kwargs = kwargs

    class _FakePgMod:
        PostgreSQLConfig = _FakePgConfig
        AsyncPostgreSQLDriver = staticmethod(lambda cfg: ("pg_async_drv", cfg))
        SyncPostgreSQLDriver = staticmethod(lambda cfg: ("pg_sync_drv", cfg))
        AsyncPostgresNotificationSource = staticmethod(lambda drv: ("pg_async_src", drv))
        SyncPostgresNotificationSource = staticmethod(lambda drv: ("pg_sync_src", drv))

    class _FakeOraMod:
        OracleConfig = _FakeOraConfig
        AsyncOracleDriver = staticmethod(lambda cfg: ("ora_async_drv", cfg))
        SyncOracleDriver = staticmethod(lambda cfg: ("ora_sync_drv", cfg))
        AsyncOracleNotificationSource = staticmethod(lambda drv: ("ora_async_src", drv))
        SyncOracleNotificationSource = staticmethod(lambda drv: ("ora_sync_src", drv))

    def _fake_import_optional(name: str) -> Any:
        if name == "vertebra.db.adapters.postgres":
            return _FakePgMod
        if name == "vertebra.db.adapters.oracle":
            return _FakeOraMod
        return None

    monkeypatch.setattr(channels_mod, "import_optional", _fake_import_optional)

    pg_bus = channels_mod.create_channels_backend("postgresql", url="postgresql://localhost:5432/vtb")
    pg_async_src: Any = pg_bus.notification_source
    pg_sync_src: Any = pg_bus.sync_notification_source
    recorded.append(("pg", pg_async_src, pg_sync_src))
    assert pg_async_src[0] == "pg_async_src"
    assert pg_async_src[1][0] == "pg_async_drv"
    assert pg_async_src[1][1].dsn == "postgresql://localhost:5432/vtb"
    assert pg_sync_src[1][0] == "pg_sync_drv"

    ora_bus = channels_mod.create_channels_backend("oracle", url="oracle://localhost:1521/FREEPDB1")
    ora_async_src: Any = ora_bus.notification_source
    ora_sync_src: Any = ora_bus.sync_notification_source
    recorded.append(("ora", ora_async_src, ora_sync_src))
    assert ora_async_src[0] == "ora_async_src"
    assert ora_async_src[1][0] == "ora_async_drv"
    assert ora_async_src[1][1].dsn == "oracle://localhost:1521/FREEPDB1"
    assert ora_sync_src[1][0] == "ora_sync_drv"
    assert len(recorded) == 2


@pytest.mark.anyio
async def test_async_queue_store_extended_protocol_and_reservations() -> None:
    """Verify QueueEntry defaults, QueueReservation, and extended AsyncQueueStore protocol methods."""
    store = StatefulAsyncQueueStore()
    assert isinstance(store, AsyncQueueStore)

    minimal_entry = QueueEntry(
        job_id="job-min",
        queue="default",
        task_name="send_email",
        payload=b"{}",
    )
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
        QueueEntry(
            job_id="job-overdue",
            queue="q-beta",
            task_name="t3",
            payload=b"{}",
            expires_at_ms=500,
        )
    )

    by_key = await store.get_entry_by_key("lookup-key-2")
    assert by_key is not None
    assert by_key.job_id == "job-active"
    assert await store.get_entry_by_key("lookup-key-2", queue="q-alpha") is None

    all_entries = await store.list_entries(queue=None, limit=10)
    assert [e.job_id for e in all_entries] == ["job-old-done", "job-active", "job-overdue"]
    limited_entries = await store.list_entries(queue=None, limit=2)
    assert len(limited_entries) == 2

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


@pytest.mark.anyio
async def test_redis_queue_backend_dlq_replay_via_shared_resp_module() -> None:
    """Verify RedisQueueBackend inherits RESPStreamQueueBackend and supports DLQ + replay."""
    assert issubclass(RedisQueueBackend, resp_queue_mod.RESPStreamQueueBackend)
    client = FakeRedisStreamClient()
    backend = RedisQueueBackend(QueueConfig(backend_url="redis://127.0.0.1:6379/0"), client=client)
    env = TaskEnvelope(task_id="r-dlq-1", task_name="send", lane="io", max_retries=1)
    await backend.enqueue(env)
    claimed = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1
    dlq = await backend.nack(claimed[0], error="boom", send_to_dlq=True)
    assert dlq is not None
    entries = await backend.list_dlq()
    assert len(entries) == 1
    assert entries[0].dlq_id == dlq.dlq_id
    replayed = await backend.replay_dlq(dlq.dlq_id)
    assert replayed is not None
    assert replayed.task_id == "r-dlq-1"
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
    assert isinstance(contender, QueueReservation)
    assert contender.job_id == "job-r1"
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
            QueueEntry(
                job_id="j-overdue",
                queue="beta",
                task_name="t2",
                payload=b"{}",
                expires_at_ms=500,
            ),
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
    assert by_key is not None
    assert by_key.job_id == "j-work"
    assert store.expire_overdue(now_ms=600) == 1
    assert store.claim(["alpha"], limit=1, worker_id="w-0")[0].job_id == "j-done"
    assert store.ack("j-done", attempt=1) is True
    assert store.cleanup_terminal(before_ms=200) == 1
    assert store.get_entry("j-done") is None
    assert store.get_reservation("idem-r1") == contender

    claimed = store.claim(["beta"], limit=1, worker_id="w-1", lease_seconds=10.0)
    assert len(claimed) == 1
    assert claimed[0].job_id == "j-work"
    assert store.assign_worker("j-work", worker_id="w-2", attempt=1) is True
    assert store.touch_heartbeats(["j-work"], heartbeat_at_ms=999) == 1
    touched = store.get_entry("j-work")
    assert touched is not None
    assert touched.heartbeat_at_ms == 999
    assert store.null_heartbeats(["j-work"]) == 1
    nulled = store.get_entry("j-work")
    assert nulled is not None
    assert nulled.heartbeat_at_ms is None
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


@pytest.mark.anyio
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
    assert isinstance(contender, QueueReservation)
    assert contender.job_id == "job-ar1"

    await store.enqueue(
        QueueEntry(
            job_id="aj-done",
            queue="q1",
            task_name="t1",
            payload=b"{}",
            completed_at_ms=100,
        )
    )
    await store.enqueue(
        QueueEntry(
            job_id="aj-overdue",
            queue="q2",
            task_name="t2",
            payload=b"{}",
            expires_at_ms=500,
        )
    )
    assert [e.job_id for e in await store.list_entries(queue=None)] == ["aj-done", "aj-overdue"]
    assert await store.expire_overdue(now_ms=600) == 1
    claimed = await store.claim(["q1"], limit=1, worker_id="w-1")
    assert len(claimed) == 1
    assert await store.ack("aj-done", attempt=1) is True
    assert await store.cleanup_terminal(before_ms=200) == 1
    assert await store.get_entry("aj-done") is None
    assert await store.get_reservation("idem-ar1") == contender
    assert await store.reset_identity("idem-ar1", expected_job_id="job-ar1") is True
    await store.aclose()
    assert fake_driver._sync.closed is True


@pytest.mark.parametrize(
    ("platform_name", "expected_kind"),
    [
        ("linux", "shm"),
        ("darwin", "shm"),
        ("win32", "memory"),
    ],
)
def test_queue_backend_settings_default_kind_by_platform(
    monkeypatch: pytest.MonkeyPatch,
    platform_name: str,
    expected_kind: str,
) -> None:
    """QueueBackendSettings defaults to memory on Windows and shm on POSIX platforms."""
    monkeypatch.setattr(sys, "platform", platform_name)
    settings = QueueBackendSettings()
    assert settings.kind == expected_kind
    if platform_name == "win32":
        service = QueueService()
        assert isinstance(service.backend, MemoryQueueBackend)


class _DeadLetterReportingQueueStore(StatefulAsyncQueueStore):
    """Stateful queue store that also reports dead-letter rows through ``nack_with_dlq``."""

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


def _postgres_store_consumer_pair() -> tuple[Any, Any]:
    store = cast("Any", StatefulAsyncQueueStore())
    return (
        PostgreSQLQueueBackend(QueueConfig(backend_url="postgres://fake", consumer_name="w-1"), store=store),
        PostgreSQLQueueBackend(QueueConfig(backend_url="postgres://fake", consumer_name="w-2"), store=store),
    )


def _oracle_store_consumer_pair() -> tuple[Any, Any]:
    store = cast("Any", StatefulAsyncQueueStore())
    return (
        OracleQueueBackend(QueueConfig(backend_url="oracle://fake", consumer_name="w-1"), store=store),
        OracleQueueBackend(QueueConfig(backend_url="oracle://fake", consumer_name="w-2"), store=store),
    )


def _spanner_store_consumer_pair() -> tuple[Any, Any]:
    store = cast("Any", _DeadLetterReportingQueueStore())
    return (
        SpannerQueueBackend(QueueConfig(backend_url="spanner://fake", consumer_name="w-1"), store=store),
        SpannerQueueBackend(QueueConfig(backend_url="spanner://fake", consumer_name="w-2"), store=store),
    )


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


@pytest.mark.anyio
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


@pytest.mark.anyio
async def test_memory_queue_backend_release_keeps_attempt_and_stale_settlement_skips_dlq() -> None:
    """Verify MemoryQueueBackend releases without burning an attempt and ignores settlement of a lost claim."""
    backend = MemoryQueueBackend(QueueConfig(consumer_name="w-1"))
    await backend.enqueue(TaskEnvelope(task_id="m-1", task_name="work", lane="io", max_retries=1))
    claimed = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1

    assert await backend.release(claimed[0]) is True
    assert await backend.nack(claimed[0], error="stale", send_to_dlq=True) is None
    assert await backend.list_dlq() == []

    reclaimed = await backend.dequeue(["io"], batch_size=1)
    assert [envelope.attempt for envelope in reclaimed] == [1]
    assert await backend.ack(reclaimed[0]) is True
    assert await backend.ack(reclaimed[0]) is False
    assert await backend.nack(reclaimed[0], error="late", send_to_dlq=True) is None
    assert await backend.list_dlq() == []


@pytest.mark.anyio
async def test_shm_queue_backend_release_keeps_attempt_and_stale_settlement_skips_dlq() -> None:
    """Verify SharedQueueBackend releases without burning an attempt and ignores settlement of a lost claim."""
    backend = SharedQueueBackend(
        QueueConfig(backend_url=f"shm://vtb-test-q-{uuid.uuid4().hex[:8]}", consumer_name="w-1")
    )
    try:
        await backend.enqueue(TaskEnvelope(task_id="shm-1", task_name="work", lane="io", max_retries=1))
        claimed = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1

        assert await backend.release(claimed[0]) is True
        reclaimed = await backend.dequeue(["io"], batch_size=1)
        assert [envelope.attempt for envelope in reclaimed] == [1]
        assert await backend.ack(reclaimed[0]) is True
        assert await backend.ack(reclaimed[0]) is False
        assert await backend.nack(reclaimed[0], error="stale", send_to_dlq=True) is None
        assert await backend.list_dlq() == []
        await backend.on_drain()
    finally:
        await backend.close()


@pytest.mark.anyio
async def test_redis_queue_backend_repeated_ack_and_stale_nack_skip_dlq() -> None:
    """Verify RedisQueueBackend reports a repeated ack as False and a stale nack never reaches the DLQ."""
    backend = RedisQueueBackend(
        QueueConfig(backend_url="redis://localhost", consumer_name="w-1"), client=FakeRedisStreamClient()
    )
    await backend.enqueue(TaskEnvelope(task_id="r-1", task_name="work", lane="io", max_retries=1))
    claimed = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1

    assert await backend.ack(claimed[0]) is True
    assert await backend.ack(claimed[0]) is False
    assert await backend.nack(claimed[0], error="stale", send_to_dlq=True) is None
    assert await backend.list_dlq() == []
    await backend.on_drain()


@pytest.mark.anyio
@pytest.mark.parametrize(
    "consumer_pair_factory",
    [
        pytest.param(_postgres_store_consumer_pair, id="postgres-store"),
        pytest.param(_oracle_store_consumer_pair, id="oracle-store"),
        pytest.param(_spanner_store_consumer_pair, id="spanner-store"),
    ],
)
async def test_sql_queue_backends_fence_other_consumers_and_release_keeps_attempt(
    consumer_pair_factory: Callable[[], tuple[Any, Any]],
) -> None:
    """Verify a second consumer cannot settle a claim it does not own and a released task is redelivered intact."""
    owner, other = consumer_pair_factory()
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


def _default_postgres_store_pair() -> tuple[Any, Any]:
    store = cast("Any", StatefulAsyncQueueStore())
    return (
        PostgreSQLQueueBackend(QueueConfig(backend_url="postgres://fake"), store=store),
        PostgreSQLQueueBackend(QueueConfig(backend_url="postgres://fake"), store=store),
    )


def _default_oracle_store_pair() -> tuple[Any, Any]:
    store = cast("Any", StatefulAsyncQueueStore())
    return (
        OracleQueueBackend(QueueConfig(backend_url="oracle://fake"), store=store),
        OracleQueueBackend(QueueConfig(backend_url="oracle://fake"), store=store),
    )


def _default_spanner_store_pair() -> tuple[Any, Any]:
    store = cast("Any", _DeadLetterReportingQueueStore())
    return (
        SpannerQueueBackend(QueueConfig(backend_url="spanner://fake"), store=store),
        SpannerQueueBackend(QueueConfig(backend_url="spanner://fake"), store=store),
    )


@pytest.mark.anyio
@pytest.mark.parametrize(
    "pair_factory",
    [
        pytest.param(_default_postgres_store_pair, id="postgres-store"),
        pytest.param(_default_oracle_store_pair, id="oracle-store"),
        pytest.param(_default_spanner_store_pair, id="spanner-store"),
    ],
)
async def test_default_config_backends_get_distinct_claim_ids_and_fence_after_release(
    pair_factory: Callable[[], tuple[Any, Any]],
) -> None:
    """Verify two default-config worker backends still fence each other after release preserves attempt."""
    worker_a, worker_b = pair_factory()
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


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("backend_cls", "backend_url"),
    [
        (RedisQueueBackend, "redis://127.0.0.1:6379/0"),
        (ValkeyQueueBackend, "valkey://127.0.0.1:6379/0"),
    ],
    ids=["redis", "valkey"],
)
async def test_resp_enqueue_logs_warning_on_wakeup_client_error_and_propagates_non_client_errors(
    backend_cls: type[Any],
    backend_url: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Enqueue and enqueue_sync succeed and warn on DatabaseError wakeup failures while propagating other errors."""

    class _FailingAsyncNotifier:
        def __init__(self, exc: Exception) -> None:
            self._exc = exc

        async def publish(self, channel: str, message: str) -> None:
            del channel, message
            raise self._exc

    class _FailingSyncNotifier:
        def __init__(self, exc: Exception) -> None:
            self._exc = exc

        def publish(self, channel: str, message: str) -> None:
            del channel, message
            raise self._exc

    class _MinimalSyncClient:
        def __init__(self) -> None:
            self.added: list[tuple[str, dict[str, Any]]] = []

        def xadd(
            self,
            stream: str,
            fields: dict[str, Any],
            id: str = "*",
            maxlen: int | None = None,
            approximate: bool = True,
        ) -> str:
            del id, maxlen, approximate
            self.added.append((stream, dict(fields)))
            return f"1-{len(self.added)}"

        def zadd(self, key: str, mapping: dict[str, float]) -> int:
            del key, mapping
            return 1

        def set(self, key: str, value: str, nx: bool = False, px: int | None = None) -> bool:
            del key, value, nx, px
            return True

        def get(self, key: str) -> str | None:
            del key
            return None

        def publish(self, channel: str, message: Any) -> int:
            del channel, message
            return 0

        def close(self) -> None:
            return None

    async_client = FakeRedisStreamClient()
    sync_client = _MinimalSyncClient()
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

    assert async_env.receipt_handle is not None
    assert sync_env.receipt_handle == "1-1"
    assert len(async_client._streams["vtb:queue:lane:io"]) == 1
    assert len(sync_client.added) == 1
    warning_messages = [rec.getMessage() for rec in caplog.records if rec.levelno == logging.WARNING]
    assert any("io" in msg and "pubsub unavailable" in msg for msg in warning_messages)
    assert any("agent" in msg and "socket closed" in msg for msg in warning_messages)

    buggy_backend = backend_cls(
        QueueConfig(backend_url=backend_url),
        client=FakeRedisStreamClient(),
        sync_client=_MinimalSyncClient(),
        notification_source=_FailingAsyncNotifier(TypeError("unexpected bug")),
        sync_notification_source=_FailingSyncNotifier(TypeError("unexpected sync bug")),
    )
    with pytest.raises(TypeError, match="unexpected bug"):
        await buggy_backend.enqueue(TaskEnvelope(task_id="w-bug-a", task_name="job", lane="io"))
    with pytest.raises(TypeError, match="unexpected sync bug"):
        buggy_backend.enqueue_sync(TaskEnvelope(task_id="w-bug-s", task_name="job", lane="io"))


@pytest.mark.anyio
async def test_resp_dequeue_ignores_busygroup_and_propagates_other_xgroup_create_errors() -> None:
    """xgroup_create ignores BUSYGROUP DatabaseError and re-raises every other error."""

    class _XGroupErrorClient(FakeRedisStreamClient):
        def __init__(self, exc: Exception) -> None:
            super().__init__()
            self._exc = exc

        async def xgroup_create(self, stream: str, group: str, id: str = "$", mkstream: bool = False) -> bool:
            del stream, group, id, mkstream
            raise self._exc

    busy_client = _XGroupErrorClient(ProgrammingError("BUSYGROUP Consumer Group name already exists"))
    busy_backend = RedisQueueBackend(QueueConfig(backend_url="redis://127.0.0.1:6379/0"), client=busy_client)
    await busy_backend.enqueue(TaskEnvelope(task_id="bg-1", task_name="work", lane="io"))
    claimed = await busy_backend.dequeue(["io"], batch_size=1)
    assert [env.task_id for env in claimed] == ["bg-1"]

    wrongtype_backend = RedisQueueBackend(
        QueueConfig(backend_url="redis://127.0.0.1:6379/0"),
        client=_XGroupErrorClient(
            ProgrammingError("WRONGTYPE Operation against a key holding the wrong kind of value")
        ),
    )
    with pytest.raises(ProgrammingError, match="WRONGTYPE"):
        await wrongtype_backend.dequeue(["io"], batch_size=1)

    readonly_backend = ValkeyQueueBackend(
        QueueConfig(backend_url="valkey://127.0.0.1:6379/0"),
        client=_XGroupErrorClient(OperationalError("READONLY You can't write against a read only replica.")),
    )
    with pytest.raises(OperationalError, match="READONLY"):
        await readonly_backend.dequeue(["io"], batch_size=1)

    non_client_backend = RedisQueueBackend(
        QueueConfig(backend_url="redis://127.0.0.1:6379/0"),
        client=_XGroupErrorClient(RuntimeError("BUSYGROUP spoofed")),
    )
    with pytest.raises(RuntimeError, match="BUSYGROUP spoofed"):
        await non_client_backend.dequeue(["io"], batch_size=1)


@pytest.mark.anyio
async def test_resp_stream_adapters_share_identical_members_and_valkey_aclose_awaits_directly() -> None:
    """Redis and Valkey stream adapters delegate shared RESP operations and close their underlying clients."""

    class _FakeAsyncRESPClient:
        def __init__(self) -> None:
            self.kv: dict[str, bytes] = {}
            self.calls: list[tuple[str, Any]] = []
            self.closed = False

        async def xgroup_create(self, stream: str, group: str, id: str = "$", mkstream: bool = False) -> bool:
            self.calls.append(("xgroup_create", (stream, group, id, mkstream)))
            return True

        async def xadd(
            self,
            stream: str,
            fields: Any,
            id: str = "*",
            maxlen: int | None = None,
            approximate: bool = True,
        ) -> bytes:
            self.calls.append(("xadd", (stream, fields, id, maxlen, approximate)))
            return b"1-0"

        async def xack(self, stream: str, group: str, ids: list[str]) -> int:
            self.calls.append(("xack", (stream, group, ids)))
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
            self.calls.append(("xautoclaim", (stream, group, consumer, min_idle_time, start_id, count)))
            return b"0-0", [(b"1-0", [(b"payload", b"{}")])], [b"0-9"]

        async def xdel(self, stream: str, ids: list[str]) -> int:
            self.calls.append(("xdel", (stream, ids)))
            return len(ids)

        async def set(self, key: str, value: str, nx: bool = False, px: int | None = None) -> bool:
            self.calls.append(("set", (key, value, nx, px)))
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

    for adapter_cls in (redis_queue_mod._AsyncRedisStreamAdapter, valkey_queue_mod._AsyncValkeyStreamAdapter):
        raw_async = _FakeAsyncRESPClient()
        adapter = adapter_cls(raw_async)
        assert await adapter.xgroup_create("lane:io", "workers", id="0", mkstream=True) is True
        assert await adapter.xadd("lane:io", {"payload": "{}"}) == "1-0"
        assert await adapter.xack("lane:io", "workers", "1-0") == 1
        next_id, entries, deleted = await adapter.xautoclaim("lane:io", "workers", "w-1", 1000)
        assert next_id == "0-0"
        assert entries == [("1-0", {"payload": b"{}"})]
        assert deleted == ["0-9"]
        assert await adapter.xdel("lane:io", "1-0") == 1
        assert await adapter.set("lease:1", "w-1", nx=True, px=5000) is True
        assert await adapter.get("lease:1") == "w-1"
        await adapter.aclose()
        assert raw_async.closed is True

    for sync_adapter_cls in (redis_queue_mod._SyncRedisStreamAdapter, valkey_queue_mod._SyncValkeyStreamAdapter):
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


@pytest.mark.anyio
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
    assert plain.task_name == "emails.deliver"
    assert plain.args == (10, "ok")
    assert plain.kwargs == {"priority": "high"}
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


def _to_payload_variant(raw: bytes, kind: Literal["bytes", "bytearray", "memoryview", "str"]) -> Any:
    if kind == "bytes":
        return raw
    if kind == "bytearray":
        return bytearray(raw)
    if kind == "memoryview":
        return memoryview(raw)
    return raw.decode("utf-8")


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
    raw = encode_json_bytes(original)
    payload = _to_payload_variant(raw, payload_kind)

    def _forbid_convert(*args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        msg = "two-pass msgspec.convert must not be called"
        raise AssertionError(msg)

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
    assert from_entry.task_id == "job-buf-1"
    assert from_entry.args == (10, "ok")
    assert from_entry.kwargs == {"priority": "high"}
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


@pytest.mark.anyio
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
    sync_client = _SyncKVReader(client._kv)
    backend = RedisQueueBackend(
        QueueConfig(backend_url="redis://127.0.0.1:6379/0"),
        client=client,
        sync_client=cast("Any", sync_client),
    )

    def _forbid_convert(*args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        msg = "two-pass msgspec.convert must not be called"
        raise AssertionError(msg)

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
    env_payload = _to_payload_variant(encode_json_bytes(envelope), payload_kind)
    decoded_env = backend._decode_envelope({"payload": env_payload}, "1700000000-0")
    assert isinstance(decoded_env, TaskEnvelope)
    assert decoded_env.task_id == "resp-single-1"
    assert decoded_env.args == (7,)
    assert decoded_env.kwargs == {"mode": "fast"}
    assert decoded_env.receipt_handle == "1700000000-0"

    with pytest.raises(ValueError, match="Missing payload"):
        backend._decode_envelope({"payload": b"" if payload_kind == "bytes" else ""}, "1700000000-1")

    result_record = TaskResultRecord(
        task_id="resp-single-1",
        status="completed",
        result={"sum": 99},
        completed_at=1234.5,
    )
    result_payload = _to_payload_variant(encode_json_bytes(result_record), payload_kind)
    client._kv[f"{backend._prefix}:result:resp-single-1"] = (result_payload, None)

    sync_res = backend.get_result("resp-single-1")
    async_res = await backend.aget_result("resp-single-1")
    assert isinstance(sync_res, TaskResultRecord)
    assert isinstance(async_res, TaskResultRecord)
    assert sync_res == result_record
    assert async_res == result_record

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
    assert len(listed) == 1
    assert isinstance(listed[0], DeadLetterEntry)
    assert listed[0].dlq_id == "dlq-single-1"
    assert listed[0].envelope == envelope

    replayed = await backend.replay_dlq("dlq-single-1")
    assert isinstance(replayed, TaskEnvelope)
    assert replayed.task_id == "resp-single-1"
    assert replayed.attempt == 1
    assert await backend.list_dlq() == []

    client._streams[dlq_key].append(("2-0", {"dlq_id": "dlq-single-2", "payload": dlq_payload}))
    purged = await backend.purge_terminal(older_than_seconds=60.0)
    assert purged == 1
    assert await backend.list_dlq() == []

    await backend.close()


@pytest.mark.parametrize("payload_kind", ["bytes", "bytearray", "memoryview", "str"])
@pytest.mark.parametrize("result_kind", ["bytes", "bytearray", "memoryview"])
def test_queue_service_coerce_task_record_single_pass_buffer_and_str(
    payload_kind: Literal["bytes", "bytearray", "memoryview", "str"],
    result_kind: Literal["bytes", "bytearray", "memoryview"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """QueueService._coerce_task_record decodes buffer/str payloads and buffer results in a single pass."""

    def _forbid_convert(*args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        msg = "two-pass msgspec.convert must not be called"
        raise AssertionError(msg)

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
