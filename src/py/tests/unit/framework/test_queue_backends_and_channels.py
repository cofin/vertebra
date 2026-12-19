"""Unit tests for queue backend configuration, stores, Lua promotion, and channel wiring."""

import asyncio
import contextlib
import logging
import multiprocessing
import sys
import time
import types
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, cast
from unittest.mock import Mock, call

import msgspec
import pytest

import vertebra.framework.queues.backends.mssql as mssql_queue_mod
import vertebra.framework.queues.backends.mysql as mysql_queue_mod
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
    create_backend_by_url,
)
from vertebra._vertebra import ConnectionFailure, OperationalError, ProgrammingError, SharedQueue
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
from vertebra.db.adapters.redis.queue import (
    AsyncRedisQueueStore as DirectAsyncRedisQueueStore,
)
from vertebra.db.adapters.redis.queue import (
    SyncRedisQueueStore as DirectSyncRedisQueueStore,
)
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
    TaskEnvelope,
    TaskRecord,
    TaskResultRecord,
    ValkeyQueueBackend,
    task,
)
from vertebra.framework.queues.backends.core import (
    ValkeyQueueBackend as BackendsValkeyQueueBackend,
)
from vertebra.framework.queues.backends.duckdb import DUCKDB_QUEUE_DDL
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
from vertebra.framework.queues.service.enqueue import build_backend, enqueue_sync_with_options
from vertebra.typing import (
    ImproperConfigurationError,
    MissingDependencyError,
    UnsupportedBackendError,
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


@pytest.mark.parametrize("url", ["mysql://user:pw@localhost/db", "mariadb://user:pw@localhost/db"])
def test_mysql_queue_backend_requires_native_module_and_builds_from_url(
    monkeypatch: pytest.MonkeyPatch,
    url: str,
) -> None:
    """MySQLQueueBackend validates vertebra._mysql presence and resolves mysql:// and mariadb:// URLs via build_backend."""
    monkeypatch.setitem(sys.modules, "vertebra._mysql", None)
    reset_dependency_cache("vertebra._mysql")
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            MySQLQueueBackend(QueueConfig(backend_url=url))
        assert exc_info.value.package == "vertebra-core[mysql]"
        assert exc_info.value.install_package == "vertebra-core[mysql]"

        with pytest.raises(MissingDependencyError) as build_exc:
            build_backend(QueueConfig(backend_url=url))
        assert build_exc.value.package == "vertebra-core[mysql]"

        monkeypatch.setitem(sys.modules, "vertebra._mysql", types.ModuleType("vertebra._mysql"))
        reset_dependency_cache("vertebra._mysql")
        backend = build_backend(QueueConfig(backend_url=url))
        assert isinstance(backend, MySQLQueueBackend)
        assert isinstance(backend.store, AsyncMySQLQueueStore)
        assert isinstance(backend.sync_store, SyncMySQLQueueStore)
        assert backend.store._driver.config.dsn == url
        assert backend.sync_store._driver.config.dsn == url
    finally:
        reset_dependency_cache("vertebra._mysql")


@pytest.mark.parametrize(
    "bare_url",
    [
        "",
        "mysql://",
        "mariadb://",
        "mysql+vtb://",
        "cloudsql://",
        "memory://",
        "redis://localhost:6379/0",
        "postgres://user:pw@localhost/db",
        "mssql://user:pw@localhost/db",
        "sqlite:///tmp/queue.db",
    ],
)
def test_mysql_queue_backend_rejects_bare_or_memory_urls(
    monkeypatch: pytest.MonkeyPatch,
    bare_url: str,
) -> None:
    """MySQLQueueBackend rejects empty, bare scheme, non-MySQL, and memory:// DSNs when constructed without drivers or stores."""
    monkeypatch.setitem(sys.modules, "vertebra._mysql", types.ModuleType("vertebra._mysql"))
    reset_dependency_cache("vertebra._mysql")
    try:
        with pytest.raises(ImproperConfigurationError, match="MySQL or MariaDB DSN"):
            MySQLQueueBackend(QueueConfig(backend_url=bare_url))
    finally:
        reset_dependency_cache("vertebra._mysql")


@pytest.mark.parametrize(
    "url",
    [
        "mysql+vtb://user:pw@localhost/db",
        "mysql+pymysql://user:pw@localhost/db",
    ],
)
def test_mysql_queue_backend_accepts_mysql_dialect_scheme_urls(
    monkeypatch: pytest.MonkeyPatch,
    url: str,
) -> None:
    """MySQLQueueBackend accepts explicit MySQL driver-prefixed DSNs."""
    monkeypatch.setitem(sys.modules, "vertebra._mysql", types.ModuleType("vertebra._mysql"))
    reset_dependency_cache("vertebra._mysql")
    try:
        backend = MySQLQueueBackend(QueueConfig(backend_url=url))
        assert isinstance(backend.store, AsyncMySQLQueueStore)
        assert isinstance(backend.sync_store, SyncMySQLQueueStore)
    finally:
        reset_dependency_cache("vertebra._mysql")


@pytest.mark.parametrize("url", ["mysql://user:pw@localhost/db", "mariadb://user:pw@localhost/db"])
def test_mysql_queue_backend_accepts_injected_drivers_and_stores(
    monkeypatch: pytest.MonkeyPatch,
    url: str,
) -> None:
    """MySQLQueueBackend binds injected drivers, stores, and MySQLConfig without requiring vertebra._mysql."""
    monkeypatch.setitem(sys.modules, "vertebra._mysql", None)
    reset_dependency_cache("vertebra._mysql")
    try:
        cfg = MySQLConfig.from_url(url)
        async_driver = AsyncMySQLDriver(cfg)
        sync_driver = SyncMySQLDriver(cfg)
        via_drivers = MySQLQueueBackend(
            QueueConfig(backend_url=url),
            mysql_config=cfg,
            driver=async_driver,
            sync_driver=sync_driver,
        )
        assert via_drivers.mysql_config is cfg
        assert isinstance(via_drivers.store, AsyncMySQLQueueStore)
        assert isinstance(via_drivers.sync_store, SyncMySQLQueueStore)
        assert via_drivers.store._driver is async_driver
        assert via_drivers.sync_store._driver is sync_driver

        store = StatefulAsyncQueueStore()
        sync_marker: Any = object()
        via_stores = MySQLQueueBackend(
            QueueConfig(backend_url=url),
            store=cast("Any", store),
            sync_store=sync_marker,
        )
        assert via_stores.store is cast("Any", store)
        assert via_stores.sync_store is sync_marker

        kind = "mariadb" if url.startswith("mariadb://") else "mysql"
        via_settings = build_backend(QueueBackendSettings(kind=cast("Any", kind), store=store, sync_store=sync_marker))
        assert isinstance(via_settings, MySQLQueueBackend)
        assert via_settings.store is cast("Any", store)
        assert via_settings.sync_store is sync_marker
    finally:
        reset_dependency_cache("vertebra._mysql")


@pytest.mark.anyio
@pytest.mark.parametrize("url", ["mysql://user:pw@localhost/db", "mariadb://user:pw@localhost/db"])
async def test_mysql_queue_backend_lifecycle_operations(url: str) -> None:
    """MySQLQueueBackend supports enqueue, dequeue, ack, nack, and cancel_task over its queue store."""
    store = StatefulAsyncQueueStore()
    cfg = QueueConfig(backend_url=url, consumer_name="mysql-worker-1")
    backend = MySQLQueueBackend(cfg, store=cast("Any", store))

    ack_env = TaskEnvelope(
        task_id="mysql-ack-1",
        task_name="billing.charge",
        lane="io",
        args=(100,),
        max_retries=2,
    )
    await backend.enqueue(ack_env)
    claimed = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1
    assert claimed[0].task_id == "mysql-ack-1"
    assert await backend.ack(claimed[0]) is True
    completed_rec = await backend.get_task("mysql-ack-1")
    assert isinstance(completed_rec, TaskRecord)
    assert completed_rec.status == "completed"

    retry_env = TaskEnvelope(
        task_id="mysql-nack-1",
        task_name="billing.notify",
        lane="io",
        max_retries=2,
    )
    await backend.enqueue(retry_env)
    first_claim = await backend.dequeue(["io"], batch_size=1)
    assert len(first_claim) == 1
    assert await backend.nack(first_claim[0], error="transient", delay_seconds=0.001) is None
    await asyncio.sleep(0.005)
    second_claim = await backend.dequeue(["io"], batch_size=1)
    assert len(second_claim) == 1
    assert second_claim[0].attempt == 2
    dlq_entry = await backend.nack(second_claim[0], error="permanent", send_to_dlq=True)
    assert isinstance(dlq_entry, DeadLetterEntry)
    assert dlq_entry.dlq_id == "mysql-nack-1"

    cancel_env = TaskEnvelope(
        task_id="mysql-cancel-1",
        task_name="billing.cleanup",
        lane="io",
        max_retries=2,
    )
    await backend.enqueue(cancel_env)
    assert await backend.cancel_task("mysql-cancel-1") is True
    assert await store.get_entry_status("mysql-cancel-1") == "cancelled"
    assert await backend.dequeue(["io"], batch_size=1) == []

    service = QueueService(cfg, backend=backend)

    def mysql_ping(val: int) -> int:
        return val + 5

    service.register(task(name="mysql_ping", lane="io")(mysql_ping))
    await service.enqueue("mysql_ping", 37)
    assert await service.drain_once(("io",)) == [42]
    await service.close()


@pytest.mark.parametrize("url", ["mssql://sa:pw@localhost/db", "sqlserver://sa:pw@localhost/db"])
def test_mssql_queue_backend_requires_native_module_and_builds_from_url(
    monkeypatch: pytest.MonkeyPatch,
    url: str,
) -> None:
    """MSSQLQueueBackend validates vertebra._mssql presence and resolves mssql:// and sqlserver:// URLs via build_backend."""
    with monkeypatch.context() as missing_ctx:
        missing_ctx.setitem(sys.modules, "vertebra._mssql", None)
        reset_dependency_cache("vertebra._mssql")
        try:
            with pytest.raises(MissingDependencyError) as exc_info:
                MSSQLQueueBackend(QueueConfig(backend_url=url))
            assert exc_info.value.package == "vertebra-core[mssql]"
            assert exc_info.value.install_package == "vertebra-core[mssql]"

            with pytest.raises(MissingDependencyError) as build_exc:
                build_backend(QueueConfig(backend_url=url))
            assert build_exc.value.package == "vertebra-core[mssql]"
        finally:
            reset_dependency_cache("vertebra._mssql")

    reset_dependency_cache("vertebra._mssql")
    try:
        backend = build_backend(QueueConfig(backend_url=url))
        assert isinstance(backend, MSSQLQueueBackend)
        assert isinstance(backend.store, AsyncMSSQLQueueStore)
        assert isinstance(backend.sync_store, SyncMSSQLQueueStore)
        assert backend.store._driver.config.dsn == url
        assert backend.sync_store._driver.config.dsn == url
    finally:
        reset_dependency_cache("vertebra._mssql")


@pytest.mark.parametrize("bare_url", ["", "mssql://", "sqlserver://", "memory://"])
def test_mssql_queue_backend_rejects_bare_or_memory_urls(
    bare_url: str,
) -> None:
    """MSSQLQueueBackend rejects empty, bare scheme, and memory:// DSNs when constructed without drivers or stores."""
    reset_dependency_cache("vertebra._mssql")
    try:
        with pytest.raises(ImproperConfigurationError):
            MSSQLQueueBackend(QueueConfig(backend_url=bare_url))
    finally:
        reset_dependency_cache("vertebra._mssql")


@pytest.mark.parametrize("url", ["mssql://sa:pw@localhost/db", "sqlserver://sa:pw@localhost/db"])
def test_mssql_queue_backend_accepts_injected_drivers_and_stores(
    monkeypatch: pytest.MonkeyPatch,
    url: str,
) -> None:
    """MSSQLQueueBackend binds injected drivers, stores, and MSSQLConfig without requiring vertebra._mssql."""
    monkeypatch.setitem(sys.modules, "vertebra._mssql", None)
    reset_dependency_cache("vertebra._mssql")
    try:
        cfg = MSSQLConfig.from_url(url)
        async_driver = AsyncMSSQLDriver(cfg, client=cast("Any", object()))
        sync_driver = SyncMSSQLDriver(cfg, client=cast("Any", object()))
        via_drivers = MSSQLQueueBackend(
            QueueConfig(backend_url=url),
            mssql_config=cfg,
            driver=async_driver,
            sync_driver=sync_driver,
        )
        assert via_drivers.mssql_config is cfg
        assert isinstance(via_drivers.store, AsyncMSSQLQueueStore)
        assert isinstance(via_drivers.sync_store, SyncMSSQLQueueStore)
        assert via_drivers.store._driver is async_driver
        assert via_drivers.sync_store._driver is sync_driver

        store = StatefulAsyncQueueStore()
        sync_marker: Any = object()
        via_stores = MSSQLQueueBackend(
            QueueConfig(backend_url=url),
            store=cast("Any", store),
            sync_store=sync_marker,
        )
        assert via_stores.store is cast("Any", store)
        assert via_stores.sync_store is sync_marker

        kind = "sqlserver" if url.startswith("sqlserver://") else "mssql"
        via_settings = build_backend(QueueBackendSettings(kind=cast("Any", kind), store=store, sync_store=sync_marker))
        assert isinstance(via_settings, MSSQLQueueBackend)
        assert via_settings.store is cast("Any", store)
        assert via_settings.sync_store is sync_marker
    finally:
        reset_dependency_cache("vertebra._mssql")


@pytest.mark.anyio
@pytest.mark.parametrize("url", ["mssql://sa:pw@localhost/db", "sqlserver://sa:pw@localhost/db"])
async def test_mssql_queue_backend_lifecycle_operations(url: str) -> None:
    """MSSQLQueueBackend supports enqueue, dequeue, ack, nack, and cancel_task over its queue store."""
    store = StatefulAsyncQueueStore()
    cfg = QueueConfig(backend_url=url, consumer_name="mssql-worker-1")
    backend = MSSQLQueueBackend(cfg, store=cast("Any", store))

    ack_env = TaskEnvelope(
        task_id="mssql-ack-1",
        task_name="billing.charge",
        lane="io",
        args=(100,),
        max_retries=2,
    )
    await backend.enqueue(ack_env)
    claimed = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1
    assert claimed[0].task_id == "mssql-ack-1"
    assert await backend.ack(claimed[0]) is True
    completed_rec = await backend.get_task("mssql-ack-1")
    assert isinstance(completed_rec, TaskRecord)
    assert completed_rec.status == "completed"

    retry_env = TaskEnvelope(
        task_id="mssql-nack-1",
        task_name="billing.notify",
        lane="io",
        max_retries=2,
    )
    await backend.enqueue(retry_env)
    first_claim = await backend.dequeue(["io"], batch_size=1)
    assert len(first_claim) == 1
    assert await backend.nack(first_claim[0], error="transient", delay_seconds=0.001) is None
    await asyncio.sleep(0.005)
    second_claim = await backend.dequeue(["io"], batch_size=1)
    assert len(second_claim) == 1
    assert second_claim[0].attempt == 2
    dlq_entry = await backend.nack(second_claim[0], error="permanent", send_to_dlq=True)
    assert isinstance(dlq_entry, DeadLetterEntry)
    assert dlq_entry.dlq_id == "mssql-nack-1"

    cancel_env = TaskEnvelope(
        task_id="mssql-cancel-1",
        task_name="billing.cleanup",
        lane="io",
        max_retries=2,
    )
    await backend.enqueue(cancel_env)
    assert await backend.cancel_task("mssql-cancel-1") is True
    assert await store.get_entry_status("mssql-cancel-1") == "cancelled"
    assert await backend.dequeue(["io"], batch_size=1) == []

    service = QueueService(cfg, backend=backend)

    def mssql_ping(val: int) -> int:
        return val + 5

    service.register(task(name="mssql_ping", lane="io")(mssql_ping))
    await service.enqueue("mssql_ping", 37)
    assert await service.drain_once(("io",)) == [42]
    await service.close()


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
        ("win32", "shm"),
    ],
)
def test_queue_backend_settings_default_kind_by_platform(
    monkeypatch: pytest.MonkeyPatch,
    platform_name: str,
    expected_kind: str,
) -> None:
    """QueueBackendSettings defaults to shm across Linux, macOS, and Windows."""
    monkeypatch.setattr(sys, "platform", platform_name)
    settings = QueueBackendSettings()
    assert settings.kind == expected_kind
    service = QueueService()
    try:
        assert isinstance(service.backend, SharedQueueBackend)
    finally:
        if isinstance(service.backend, SharedQueueBackend):
            service.backend.ring.close()
            service.backend.unlink()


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


@pytest.mark.anyio
@pytest.mark.parametrize(
    "backend_url",
    [
        "memory://",
        "postgres://fake",
        "oracle://fake",
        "redis://127.0.0.1:6379/0",
        "valkey://127.0.0.1:6379/0",
    ],
)
@pytest.mark.parametrize(
    "metadata",
    [
        None,
        {"tenant": "acme", "trace": {"id": 42}, "tags": ["billing", "urgent"]},
    ],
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
        enqueued = await backend.enqueue(envelope)
        assert enqueued.metadata == expected_metadata

        before_claim = await backend.get_task(envelope.task_id)
        assert isinstance(before_claim, TaskRecord)
        assert before_claim.metadata == expected_metadata
        assert before_claim.envelope is not None
        assert before_claim.envelope.metadata == expected_metadata

        listed_items, listed_total = await backend.list_tasks(task_name="billing.reconcile")
        assert listed_total == 1
        assert listed_items[0].metadata == expected_metadata
        assert listed_items[0].envelope is not None
        assert listed_items[0].envelope.metadata == expected_metadata

        claimed = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1
        assert claimed[0].metadata == expected_metadata

        during_claim = await backend.get_task(envelope.task_id)
        assert isinstance(during_claim, TaskRecord)
        assert during_claim.metadata == expected_metadata

        dlq_entry = await backend.nack(claimed[0], error="downstream failure", send_to_dlq=True)
        assert dlq_entry is not None
        assert dlq_entry.envelope.metadata == expected_metadata

        dlq_record = await backend.get_task(envelope.task_id)
        assert isinstance(dlq_record, TaskRecord)
        assert dlq_record.metadata == expected_metadata

        dlq_items, dlq_total = await backend.list_tasks(status="dead_letter")
        assert dlq_total == 1
        assert dlq_items[0].status == "dead_letter"
        assert dlq_items[0].metadata == expected_metadata

        replayed = await backend.replay_dlq(dlq_entry.dlq_id)
        assert replayed is not None
        assert replayed.metadata == expected_metadata

        reclaimed = await backend.dequeue(["io"], batch_size=1)
        assert len(reclaimed) == 1
        assert reclaimed[0].metadata == expected_metadata
        assert await backend.ack(reclaimed[0])
    finally:
        await backend.close()


@pytest.mark.anyio
async def test_memory_queue_backend_preserves_metadata_across_release_and_retry() -> None:
    """MemoryQueueBackend isolates TaskRecord.metadata copies and preserves metadata on release and retry."""
    backend = MemoryQueueBackend(QueueConfig(consumer_name="mem-meta-worker"))
    source_metadata: dict[str, Any] = {"tenant": "beta", "attempt_tag": "initial"}
    envelope = TaskEnvelope(
        task_id="mem-meta-1",
        task_name="jobs.sync",
        lane="io",
        max_retries=3,
        metadata=source_metadata,
    )
    backend.enqueue_sync(envelope)
    source_metadata["mutated"] = True

    initial_record = await backend.get_task("mem-meta-1")
    assert initial_record is not None
    assert initial_record.metadata == {"tenant": "beta", "attempt_tag": "initial"}

    claimed = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1
    assert await backend.release(claimed[0])

    released_record = await backend.get_task("mem-meta-1")
    assert released_record is not None
    assert released_record.status == "ready"
    assert released_record.metadata == {"tenant": "beta", "attempt_tag": "initial"}

    reclaimed = await backend.dequeue(["io"], batch_size=1)
    assert len(reclaimed) == 1
    assert await backend.nack(reclaimed[0], error="transient") is None

    retry_record = await backend.get_task("mem-meta-1")
    assert retry_record is not None
    assert retry_record.status == "ready"
    assert retry_record.attempt == 2
    assert retry_record.metadata == {"tenant": "beta", "attempt_tag": "initial"}

    final_claim = await backend.dequeue(["io"], batch_size=1)
    assert len(final_claim) == 1
    assert final_claim[0].metadata == {"tenant": "beta", "attempt_tag": "initial"}
    assert await backend.ack(final_claim[0])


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


@pytest.mark.anyio
@pytest.mark.parametrize(
    "metadata",
    [
        None,
        {},
        {"tenant": "acme", "trace": {"id": 42, "nested": ["a", "b"]}},
    ],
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
        enqueued = await backend.enqueue(envelope)
        assert enqueued.metadata == expected_metadata

        before_claim = await backend.get_task(envelope.task_id)
        assert before_claim is not None
        assert before_claim.metadata == expected_metadata
        assert before_claim.envelope is not None
        assert before_claim.envelope.metadata == expected_metadata

        listed_items, listed_total = await backend.list_tasks(task_name="billing.reconcile")
        assert listed_total == 1
        assert listed_items[0].metadata == expected_metadata
        assert listed_items[0].envelope is not None
        assert listed_items[0].envelope.metadata == expected_metadata

        claimed = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1
        assert claimed[0].metadata == expected_metadata

        assert await backend.release(claimed[0]) is True
        released_rec = await backend.get_task(envelope.task_id)
        assert released_rec is not None
        assert released_rec.metadata == expected_metadata

        reclaimed = await backend.dequeue(["io"], batch_size=1)
        assert len(reclaimed) == 1
        assert reclaimed[0].metadata == expected_metadata

        assert await backend.nack(reclaimed[0], error="transient") is None
        retried = await backend.dequeue(["io"], batch_size=1)
        assert len(retried) == 1
        assert retried[0].metadata == expected_metadata

        dlq_entry = await backend.nack(retried[0], error="fatal", send_to_dlq=True)
        assert dlq_entry is not None
        assert dlq_entry.envelope.metadata == expected_metadata

        dlq_record = await backend.get_task(envelope.task_id)
        assert dlq_record is not None
        assert dlq_record.metadata == expected_metadata

        replayed = await backend.replay_dlq(dlq_entry.dlq_id)
        assert replayed is not None
        assert replayed.metadata == expected_metadata

        final_claim = await backend.dequeue(["io"], batch_size=1)
        assert len(final_claim) == 1
        assert final_claim[0].metadata == expected_metadata
        assert await backend.ack(final_claim[0]) is True
    finally:
        await backend.close()
        SharedQueue.unlink(ring_name)


@pytest.mark.anyio
@pytest.mark.parametrize(
    "backend_kind",
    ["redis", "valkey", "shm"],
    ids=["redis", "valkey", "shm"],
)
async def test_resp_and_shm_request_cancel_and_heartbeat_result(
    backend_kind: Literal["redis", "valkey", "shm"],
) -> None:
    """RESP and SHM backends support request_cancel, QueueHeartbeatResult, and flag cleanup on settlement."""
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
            task_id=f"cancel-{uuid.uuid4().hex[:8]}",
            task_name="work.cancel",
            lane="io",
            max_retries=3,
        )
        keep_env = TaskEnvelope(
            task_id=f"keep-{uuid.uuid4().hex[:8]}",
            task_name="work.keep",
            lane="io",
            max_retries=3,
        )
        await backend.enqueue(cancel_env)
        await backend.enqueue(keep_env)
        if backend_kind == "shm":
            assert await backend.request_cancel(cancel_env.task_id) is False

        claimed = await backend.dequeue(["io"], batch_size=2)
        assert {env.task_id for env in claimed} == {cancel_env.task_id, keep_env.task_id}
        by_id = {env.task_id: env for env in claimed}

        initial_hb = await backend.heartbeat(by_id[cancel_env.task_id])
        assert initial_hb == QueueHeartbeatResult(touched_job_ids=frozenset({cancel_env.task_id}))

        assert await backend.request_cancel(cancel_env.task_id) is True

        single_hb = await backend.heartbeat(by_id[cancel_env.task_id])
        assert single_hb == QueueHeartbeatResult(
            touched_job_ids=frozenset({cancel_env.task_id}),
            cancel_requested_job_ids=frozenset({cancel_env.task_id}),
        )

        batch_hb = await backend.heartbeat([cancel_env.task_id, keep_env.task_id, "missing-task"])
        assert batch_hb == QueueHeartbeatResult(
            touched_job_ids=frozenset({cancel_env.task_id, keep_env.task_id}),
            missed_job_ids=frozenset({"missing-task"}),
            cancel_requested_job_ids=frozenset({cancel_env.task_id}),
        )

        await asyncio.sleep(0.002)
        assert await backend.release(by_id[cancel_env.task_id]) is True
        reclaimed_after_release = await backend.dequeue(["io"], batch_size=1)
        assert [env.task_id for env in reclaimed_after_release] == [cancel_env.task_id]
        after_release_hb = await backend.heartbeat(reclaimed_after_release[0])
        assert after_release_hb == QueueHeartbeatResult(touched_job_ids=frozenset({cancel_env.task_id}))

        assert await backend.request_cancel(cancel_env.task_id) is True
        await asyncio.sleep(0.002)
        assert await backend.nack(reclaimed_after_release[0], error="retryable", delay_seconds=0.0) is None
        reclaimed_after_nack = await backend.dequeue(["io"], batch_size=1)
        assert [env.task_id for env in reclaimed_after_nack] == [cancel_env.task_id]
        after_nack_hb = await backend.heartbeat(reclaimed_after_nack[0])
        assert after_nack_hb == QueueHeartbeatResult(touched_job_ids=frozenset({cancel_env.task_id}))

        assert await backend.request_cancel(cancel_env.task_id) is True
        assert await backend.ack(reclaimed_after_nack[0]) is True
        assert await backend.request_cancel(cancel_env.task_id) is False
        after_ack_hb = await backend.heartbeat(reclaimed_after_nack[0])
        assert after_ack_hb == QueueHeartbeatResult(missed_job_ids=frozenset({cancel_env.task_id}))

        if backend_kind == "shm":
            assert await backend.cancel_task(keep_env.task_id, include_running=False) is False
        assert await backend.cancel_task(keep_env.task_id, include_running=True) is True
        cancelled_rec = await backend.get_task(keep_env.task_id)
        assert cancelled_rec is not None
        assert cancelled_rec.status == "cancelled"
        if backend_kind in ("redis", "valkey"):
            cancelled_hb = await backend.heartbeat(by_id[keep_env.task_id])
            assert keep_env.task_id in cancelled_hb.cancel_requested_job_ids
    finally:
        await backend.close()
        if ring_name is not None:
            SharedQueue.unlink(ring_name)


@pytest.mark.anyio
async def test_resp_backend_request_cancel_forwards_to_resp_queue_store() -> None:
    """RESPStreamQueueBackend forwards request_cancel and heartbeat to a bound RESPQueueStoreBase."""
    store = AsyncRESPQueueStore(InMemoryAsyncRESPQueueStoreDriver())
    await store.enqueue(
        QueueEntry(
            job_id="resp-store-cancel-1",
            queue="io",
            task_name="work.store",
            payload=b"{}",
        )
    )
    claimed = await store.claim(["io"], limit=1, worker_id="w-store", lease_seconds=30.0)
    assert len(claimed) == 1

    settings = QueueBackendSettings(kind="redis", store=store)
    backend = RedisQueueBackend(settings, client=FakeRedisStreamClient())
    backend._claim_id = "w-store"
    try:
        assert await backend.request_cancel("resp-store-cancel-1") is True
        hb = await backend.heartbeat(["resp-store-cancel-1", "resp-store-missing"])
        assert hb == QueueHeartbeatResult(
            touched_job_ids=frozenset({"resp-store-cancel-1"}),
            missed_job_ids=frozenset({"resp-store-missing"}),
            cancel_requested_job_ids=frozenset({"resp-store-cancel-1"}),
        )
    finally:
        await backend.close()
        await store.aclose()


@pytest.mark.anyio
@pytest.mark.parametrize("target", ["memory", "file"], ids=["memory", "file"])
async def test_duckdb_queue_backend_end_to_end_lifecycle(
    target: Literal["memory", "file"],
    tmp_path: Path,
) -> None:
    """DuckDBQueueBackend builds from duckdb:// URLs, shares :memory: across sync/async, and runs full lifecycle."""
    assert "CREATE TABLE IF NOT EXISTS vertebra_queue_jobs" in DUCKDB_QUEUE_DDL
    db_file = tmp_path / "q.duckdb"
    url = "duckdb:///:memory:" if target == "memory" else f"duckdb:///{db_file}"
    backend = build_backend(QueueConfig(backend_url=url, consumer_name="duckdb-worker-1"))
    assert isinstance(backend, DuckDBQueueBackend)
    try:
        sync_env = TaskEnvelope(
            task_id="duck-sync-1",
            task_name="jobs.sync",
            lane="io",
            max_retries=2,
            metadata={"tenant": "acme", "nested": {"step": 1}},
        )
        enqueued_sync = backend.enqueue_sync(sync_env)
        assert enqueued_sync.task_id == "duck-sync-1"

        claimed_sync = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed_sync) == 1
        assert claimed_sync[0].task_id == "duck-sync-1"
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


@pytest.mark.anyio
async def test_duckdb_queue_backend_settings_injection_and_native_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DuckDBQueueBackend validates vertebra._duckdb, unpacks QueueBackendSettings, and preserves caller resources."""
    with monkeypatch.context() as missing_ctx:
        missing_ctx.setitem(sys.modules, "vertebra._duckdb", None)
        reset_dependency_cache("vertebra._duckdb")
        try:
            with pytest.raises(MissingDependencyError) as exc_info:
                DuckDBQueueBackend(QueueConfig(backend_url="duckdb:///:memory:"))
            assert exc_info.value.package == "vertebra-core[duckdb]"
            assert exc_info.value.install_package == "vertebra-core[duckdb]"
        finally:
            reset_dependency_cache("vertebra._duckdb")

    reset_dependency_cache("vertebra._duckdb")
    with pytest.raises(ImproperConfigurationError):
        DuckDBQueueBackend(QueueConfig(backend_url="postgres://localhost/db"))

    cfg = DuckDBConfig(database=":memory:")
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
            QueueBackendSettings(
                kind=cast("Any", "duckdb"),
                store=async_store,
                sync_store=sync_store,
            )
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


@pytest.mark.anyio
@pytest.mark.parametrize("url", ["mongodb://localhost:27017/app", "mongodb+srv://cluster.example/app"])
async def test_mongodb_queue_backend_requires_native_module_and_builds_from_url(
    monkeypatch: pytest.MonkeyPatch,
    url: str,
) -> None:
    """MongoDBQueueBackend validates vertebra._mongodb presence and resolves mongodb:// and mongodb+srv:// URLs."""
    with monkeypatch.context() as missing_ctx:
        missing_ctx.setitem(sys.modules, "vertebra._mongodb", None)
        reset_dependency_cache("vertebra._mongodb")
        try:
            with pytest.raises(MissingDependencyError) as exc_info:
                MongoDBQueueBackend(QueueConfig(backend_url=url))
            assert exc_info.value.package == "vertebra-core[mongodb]"
            assert exc_info.value.install_package == "vertebra-core[mongodb]"

            with pytest.raises(MissingDependencyError) as build_exc:
                build_backend(QueueConfig(backend_url=url))
            assert build_exc.value.package == "vertebra-core[mongodb]"
        finally:
            reset_dependency_cache("vertebra._mongodb")

    reset_dependency_cache("vertebra._mongodb")
    backend = build_backend(QueueConfig(backend_url=url))
    try:
        assert isinstance(backend, MongoDBQueueBackend)
        assert isinstance(backend.store, AsyncMongoDBQueueStore)
        assert isinstance(backend.sync_store, SyncMongoDBQueueStore)
        assert backend.store._driver.config.url == url
        assert backend.sync_store._driver.config.url == url
        assert backend.store._driver.config.database == "app"
    finally:
        await backend.close()
        reset_dependency_cache("vertebra._mongodb")


@pytest.mark.parametrize("bare_url", ["", "mongodb://", "mongodb+srv://", "memory://"])
def test_mongodb_queue_backend_rejects_bare_or_memory_urls(bare_url: str) -> None:
    """MongoDBQueueBackend rejects empty, bare scheme, and memory:// DSNs when constructed without drivers or stores."""
    reset_dependency_cache("vertebra._mongodb")
    try:
        with pytest.raises(ImproperConfigurationError):
            MongoDBQueueBackend(QueueConfig(backend_url=bare_url))
    finally:
        reset_dependency_cache("vertebra._mongodb")


@pytest.mark.parametrize("url", ["mongodb://localhost:27017/app", "mongodb+srv://cluster.example/app"])
def test_mongodb_queue_backend_accepts_injected_drivers_and_stores(
    monkeypatch: pytest.MonkeyPatch,
    url: str,
) -> None:
    """MongoDBQueueBackend binds injected drivers, stores, and MongoDBConfig without requiring vertebra._mongodb."""
    with monkeypatch.context() as missing_ctx:
        missing_ctx.setitem(sys.modules, "vertebra._mongodb", None)
        reset_dependency_cache("vertebra._mongodb")
        try:
            cfg = MongoDBConfig.from_url(url)
            async_driver = AsyncMongoDBDriver(cfg)
            sync_driver = SyncMongoDBDriver(cfg)
            via_drivers = MongoDBQueueBackend(
                QueueConfig(backend_url=url),
                mongodb_config=cfg,
                driver=async_driver,
                sync_driver=sync_driver,
            )
            assert via_drivers.mongodb_config is cfg
            assert isinstance(via_drivers.store, AsyncMongoDBQueueStore)
            assert isinstance(via_drivers.sync_store, SyncMongoDBQueueStore)
            assert via_drivers.store._driver is async_driver
            assert via_drivers.sync_store._driver is sync_driver

            store = StatefulAsyncQueueStore()
            sync_marker: Any = object()
            via_stores = MongoDBQueueBackend(
                QueueConfig(backend_url=url),
                store=cast("Any", store),
                sync_store=sync_marker,
            )
            assert via_stores.store is cast("Any", store)
            assert via_stores.sync_store is sync_marker

            via_settings = build_backend(
                QueueBackendSettings(kind=cast("Any", "mongodb"), store=store, sync_store=sync_marker)
            )
            assert isinstance(via_settings, MongoDBQueueBackend)
            assert via_settings.store is cast("Any", store)
            assert via_settings.sync_store is sync_marker
        finally:
            reset_dependency_cache("vertebra._mongodb")


@pytest.mark.anyio
@pytest.mark.parametrize("url", ["mongodb://localhost:27017/app", "mongodb+srv://cluster.example/app"])
async def test_mongodb_queue_backend_lifecycle_operations(url: str) -> None:
    """MongoDBQueueBackend supports enqueue, dequeue, ack, nack, and cancel_task over its queue store."""
    store = StatefulAsyncQueueStore()
    cfg = QueueConfig(backend_url=url, consumer_name="mongodb-worker-1")
    backend = MongoDBQueueBackend(cfg, store=cast("Any", store))

    ack_env = TaskEnvelope(
        task_id="mongodb-ack-1",
        task_name="billing.charge",
        lane="io",
        args=(100,),
        max_retries=2,
    )
    await backend.enqueue(ack_env)
    claimed = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1
    assert claimed[0].task_id == "mongodb-ack-1"
    assert await backend.ack(claimed[0]) is True
    completed_rec = await backend.get_task("mongodb-ack-1")
    assert isinstance(completed_rec, TaskRecord)
    assert completed_rec.status == "completed"

    retry_env = TaskEnvelope(
        task_id="mongodb-nack-1",
        task_name="billing.notify",
        lane="io",
        max_retries=2,
    )
    await backend.enqueue(retry_env)
    first_claim = await backend.dequeue(["io"], batch_size=1)
    assert len(first_claim) == 1
    assert await backend.nack(first_claim[0], error="transient", delay_seconds=0.001) is None
    await asyncio.sleep(0.005)
    second_claim = await backend.dequeue(["io"], batch_size=1)
    assert len(second_claim) == 1
    assert second_claim[0].attempt == 2
    dlq_entry = await backend.nack(second_claim[0], error="permanent", send_to_dlq=True)
    assert isinstance(dlq_entry, DeadLetterEntry)
    assert dlq_entry.dlq_id == "mongodb-nack-1"

    cancel_env = TaskEnvelope(
        task_id="mongodb-cancel-1",
        task_name="billing.cleanup",
        lane="io",
        max_retries=2,
    )
    await backend.enqueue(cancel_env)
    assert await backend.cancel_task("mongodb-cancel-1") is True
    assert await store.get_entry_status("mongodb-cancel-1") == "cancelled"
    assert await backend.dequeue(["io"], batch_size=1) == []

    service = QueueService(cfg, backend=backend)

    def mongodb_ping(val: int) -> int:
        return val + 5

    service.register(task(name="mongodb_ping", lane="io")(mongodb_ping))
    await service.enqueue("mongodb_ping", 37)
    assert await service.drain_once(("io",)) == [42]
    await service.close()


@pytest.mark.anyio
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
        lane="io",
        idempotency_key="idem-sync-1",
    )

    try:
        assert backend.enqueue_sync(first) == first
        assert backend.enqueue_sync(duplicate) == duplicate
        claimed = await backend.dequeue(["io"], batch_size=2)
        assert [item.task_id for item in claimed] == [first.task_id]
        assert await backend.ack(claimed[0]) is True
    finally:
        await backend.close()
        SharedQueue.unlink(ring_name)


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
    assert enqueued == backend.items[0]
    assert enqueued.metadata.get("bridged") is True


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
        return enqueue_sync_with_options(
            service,
            "async_only.unique",
            (),
            {},
            options={"key": "order-99"},
        )

    with pytest.raises(RuntimeError, match="async backend failure"):
        if inside_loop:

            async def _caller() -> TaskEnvelope:
                return _run_sync()

            asyncio.run(_caller())
        else:
            _run_sync()

    assert backend.reserved == {}
    assert len(backend.rollbacks) == 1
    assert backend.rollbacks[0][0].startswith("vtb:u:v1:task:")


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
    assert len(recorded) == 1
    assert recorded[0].job_id == enqueued.task_id

    class _NoEnqueueBackend:
        pass

    service_missing = QueueService(backend=cast("Any", _NoEnqueueBackend()))
    service_missing.register(sync_store_work)
    with pytest.raises(UnsupportedBackendError, match="does not support synchronous enqueue"):
        enqueue_sync_with_options(service_missing, "sync_store.work", (), {}, options={})


@pytest.mark.parametrize(
    "kind",
    [
        "mysql",
        "mariadb",
        "mssql",
        "sqlserver",
        "duckdb",
        "mongodb",
        "mongodb+srv",
    ],
)
def test_queue_backend_settings_accepts_extended_kinds_and_shm_options(
    kind: Literal[
        "mysql",
        "mariadb",
        "mssql",
        "sqlserver",
        "duckdb",
        "mongodb",
        "mongodb+srv",
    ],
) -> None:
    """QueueBackendSettings validates newly registered backend kinds and optional SHM fields."""
    settings = msgspec.convert({"kind": kind}, type=QueueBackendSettings)
    assert settings.kind == kind
    assert settings.backend_url == f"{kind}://"
    assert settings.capacity is None
    assert settings.slot_bytes is None
    assert settings.spill_dir is None

    shm_settings = QueueBackendSettings(
        kind="shm",
        capacity=128,
        slot_bytes=512,
        spill_dir="/tmp/vtb-queue-spill",
    )
    assert shm_settings.capacity == 128
    assert shm_settings.slot_bytes == 512
    assert shm_settings.spill_dir == "/tmp/vtb-queue-spill"


@pytest.mark.parametrize("use_spill_dir", [False, True], ids=["shm-overflow", "file-spill"])
def test_shared_queue_custom_bounds_and_oversized_payload_spill(
    tmp_path: Path,
    use_spill_dir: bool,
) -> None:
    """SharedQueue round-trips payloads exceeding slot_bytes via SHM overflow or spill_dir."""
    ring_name = f"vtb-test-shm-spill-{uuid.uuid4().hex[:8]}"
    spill_dir = str(tmp_path / "spill") if use_spill_dir else None
    ring = SharedQueue(ring_name, capacity=8, slot_bytes=256, spill_dir=spill_dir)
    small_payload = b"inline-fast-path"
    large_payload = b"L" * 24_576
    updated_payload = b"U" * 32_768

    try:
        assert ring.capacity == 8
        assert ring.slot_bytes == 256
        assert ring.spill_dir == spill_dir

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
def test_shared_queue_invalid_bounds_raise_value_error(
    capacity: int,
    slot_bytes: int,
    spill_dir: str | None,
) -> None:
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
def test_shared_queue_backend_resolves_bounds_and_precedence(
    tmp_path: Path,
    case: str,
) -> None:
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
                    kind="shm",
                    dsn=f"shm://{ring_name}",
                    capacity=64,
                    slot_bytes=512,
                    spill_dir=spill_a,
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
def test_shared_queue_backend_rejects_invalid_bounds_and_queries(
    query_or_mode: str,
    kwargs: dict[str, Any],
) -> None:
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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["url-shm-overflow", "settings-file-spill"])
async def test_shared_queue_backend_roundtrips_oversized_payload_with_spill(
    tmp_path: Path,
    mode: str,
) -> None:
    """SharedQueueBackend round-trips payloads exceeding 8192 bytes across enqueue, dequeue, ack, and get_task."""
    ring_name = f"vtb-test-shm-big-{uuid.uuid4().hex[:8]}"
    spill_dir = str(tmp_path / "spill") if mode == "settings-file-spill" else None
    config: QueueConfig | QueueBackendSettings
    if mode == "url-shm-overflow":
        config = QueueConfig(
            backend_url=f"shm://{ring_name}?capacity=16&slot_bytes=256",
            consumer_name="shm-big-worker",
        )
    else:
        config = QueueBackendSettings(
            kind="shm",
            dsn=f"shm://{ring_name}",
            consumer_name="shm-big-worker",
            capacity=16,
            slot_bytes=256,
            spill_dir=spill_dir,
        )

    built = build_backend(config)
    assert isinstance(built, SharedQueueBackend)
    large_blob = "X" * 32_768
    large_result = "R" * 16_384

    try:
        assert built.capacity == 16
        assert built.slot_bytes == 256
        assert built.spill_dir == spill_dir

        envelope = TaskEnvelope(
            task_id="shm-oversized-1",
            task_name="jobs.process_blob",
            lane="io",
            kwargs={"blob": large_blob},
            metadata={"payload_bytes": len(large_blob)},
        )
        await built.enqueue(envelope)

        queued_rec = await built.get_task("shm-oversized-1")
        assert queued_rec is not None
        assert queued_rec.envelope is not None
        assert queued_rec.envelope.kwargs["blob"] == large_blob
        assert queued_rec.metadata["payload_bytes"] == 32_768

        claimed = await built.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1
        assert claimed[0].task_id == "shm-oversized-1"
        assert claimed[0].kwargs["blob"] == large_blob
        assert claimed[0].receipt_handle is not None

        built.store_result(
            TaskResultRecord(
                task_id="shm-oversized-1",
                status="completed",
                result=large_result,
                completed_at=time.time(),
            )
        )
        assert await built.ack(claimed[0]) is True

        completed_rec = await built.get_task("shm-oversized-1")
        assert completed_rec is not None
        assert completed_rec.status == "completed"
        assert completed_rec.result == large_result

        await built.close()
        reopened = built.ring
        assert reopened.capacity == 16
        assert reopened.slot_bytes == 256
        assert reopened.spill_dir == spill_dir
    finally:
        await built.close()
        built.unlink()


def _spawn_shared_queue_backend_consumer(
    ring_name: str,
    lane: Literal["cpu", "io", "agent"],
    out_queue: Any,
) -> None:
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


@pytest.mark.anyio
async def test_shared_queue_backend_cross_process_spawn_roundtrip() -> None:
    """Verify SharedQueueBackend enqueue, dequeue, and ack round-trip across spawned processes."""
    ring_name = f"vtb-test-shm-spawn-{uuid.uuid4().hex[:8]}"
    ctx = multiprocessing.get_context("spawn")
    out_queue: Any = ctx.Queue()
    producer = SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="producer"))
    task_id = f"shm-spawn-{uuid.uuid4().hex[:8]}"
    envelope = TaskEnvelope(
        task_id=task_id,
        task_name="jobs.add",
        lane="io",
        kwargs={"a": 19, "b": 23},
    )
    worker = None
    try:
        await producer.enqueue(envelope)
        worker = ctx.Process(target=_spawn_shared_queue_backend_consumer, args=(ring_name, "io", out_queue))
        worker.start()
        worker.join(timeout=15)
        assert worker.exitcode == 0

        claimed_id, claimed_name, claimed_kwargs, acked = out_queue.get(timeout=5)
        assert claimed_id == task_id
        assert claimed_name == "jobs.add"
        assert claimed_kwargs == {"a": 19, "b": 23}
        assert acked is True

        completed = await producer.get_task(task_id)
        assert completed is not None
        assert completed.status == "completed"
        assert completed.result == {"sum": 42}
    finally:
        if worker is not None and worker.is_alive():
            worker.terminate()
            worker.join(timeout=5)
        await producer.close()
        SharedQueue.unlink(ring_name)


@pytest.mark.anyio
async def test_sql_backends_ddl_parity_owned_drivers_and_zero_delay_nack() -> None:
    """Verify MSSQL/MySQL DDL exports match store schema, caller drivers stay open on close, and delay=0.0 is preserved."""
    assert "_SqlQueueBackendBase" not in sql_queue_mod.__all__

    for ddl in (mssql_queue_mod.MSSQL_QUEUE_DDL, mysql_queue_mod.MYSQL_QUEUE_DDL):
        for col in (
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
        ):
            assert col in ddl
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
    assert mongo_async.closed is False
    assert mongo_sync.closed is False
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
    assert mssql_async.closed is False
    assert mssql_sync.closed is False

    mysql_cfg = MySQLConfig.from_url("mysql://user:pw@localhost/db")
    mysql_async = AsyncMySQLDriver(mysql_cfg)
    mysql_sync = SyncMySQLDriver(mysql_cfg)
    mysql_backend = MySQLQueueBackend(
        QueueConfig(backend_url="mysql://user:pw@localhost/db"),
        driver=mysql_async,
        sync_driver=mysql_sync,
    )
    await mysql_backend.close()
    assert mysql_async.closed is False
    assert mysql_sync.closed is False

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

    zero_store = _ZeroDelayStore()
    zero_backend = MySQLQueueBackend(
        QueueConfig(backend_url="mysql://user:pw@localhost/db"), store=cast("Any", zero_store)
    )
    env = TaskEnvelope(task_id="zero-nack-1", task_name="t.zero", lane="io", max_retries=3)
    await zero_backend.enqueue(env)
    claimed = await zero_backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1
    await zero_backend.nack(claimed[0], error="retry-now", delay_seconds=0.0)
    assert recorded_delays == [0.0]


@pytest.mark.anyio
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
    cfg = QueueConfig(backend_url="redis://localhost:6379/0", visibility_timeout_seconds=0.05, consumer_name="w-hb")
    backend = RedisQueueBackend(cfg, client=cast("Any", client))
    try:
        env = TaskEnvelope(task_id="resp-hb-xclaim", task_name="work.hb", lane="io", max_retries=2)
        await backend.enqueue(env)
        claimed = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1
        stream_key = f"{backend._prefix}:lane:io"
        pel_key = f"{stream_key}:vertebra-workers"
        entry_id = claimed[0].receipt_handle
        assert entry_id is not None
        consumer, _, fields = inner._pel[pel_key][entry_id]
        inner._pel[pel_key][entry_id] = (consumer, time.time() - 10.0, fields)

        client.xrange_calls = 0
        hb = await backend.heartbeat(claimed[0], lease_seconds=5.0)
        assert hb == QueueHeartbeatResult(touched_job_ids=frozenset({"resp-hb-xclaim"}))
        assert client.xrange_calls == 0
        _, refreshed_ts, _ = inner._pel[pel_key][entry_id]
        assert time.time() - refreshed_ts < 1.0

        with pytest.raises(ImproperConfigurationError, match="lease_seconds"):
            await backend.heartbeat(claimed[0], lease_seconds=0.0)
    finally:
        await backend.close()
