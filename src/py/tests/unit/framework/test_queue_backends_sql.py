"""Unit tests for SQL, DuckDB, Oracle, Postgres, MySQL, MSSQL, Spanner, and MongoDB queue backends."""

import asyncio
import concurrent.futures
import contextlib
import sys
import time
import types
import uuid
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, cast

import msgspec
import pytest

import vertebra.framework.queues.backends.mongodb as mongodb_queue_mod
import vertebra.framework.queues.backends.mssql as mssql_queue_mod
import vertebra.framework.queues.backends.mysql as mysql_queue_mod
import vertebra.framework.queues.backends.oracle as oracle_queue_mod
import vertebra.framework.queues.backends.postgres as postgres_queue_mod
import vertebra.framework.queues.backends.spanner as spanner_queue_mod
import vertebra.framework.queues.backends.sql as sql_queue_mod
from tests._support.broker import (
    InMemoryAsyncNotificationSource,
    StatefulAsyncQueueStore,
)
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
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SyncSQLiteDriver
from vertebra.db.adapters.sqlite.config import SQLiteConfig
from vertebra.db.adapters.sqlite.queue import AsyncSQLiteQueueStore, SyncSQLiteQueueStore
from vertebra.db.driver import AsyncQueueStore, QueueEntry, QueueReservation
from vertebra.db.driver.capabilities import QueueHeartbeatResult
from vertebra.extensions.litestar.queues.backend import StoreQueueBackend, StoreQueueBackendConfig
from vertebra.extensions.litestar.queues.shm_backend import SharedQueueBackendConfig
from vertebra.framework.queues import (
    DeadLetterEntry,
    DuckDBQueueBackend,
    MongoDBQueueBackend,
    MSSQLQueueBackend,
    MySQLQueueBackend,
    OracleQueueBackend,
    PostgreSQLQueueBackend,
    QueueBackendSettings,
    QueueConfig,
    QueueService,
    SpannerQueueBackend,
    SQLiteQueueBackend,
    TaskEnvelope,
    TaskRecord,
    TaskResultRecord,
    task,
)
from vertebra.framework.queues.backends.duckdb import DUCKDB_QUEUE_DDL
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
    _resolve_sqlite_config,
    _serialize_result,
)
from vertebra.framework.queues.service.enqueue import build_backend
from vertebra.typing import (
    ImproperConfigurationError,
    MissingDependencyError,
    reset_dependency_cache,
)
from vertebra.utils.serializers import encode_json_bytes


class _StoreBackendSpec(msgspec.Struct, frozen=True):
    """Declarative specification for SQL/document store-backed queue backends."""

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
            "mysql+vtb://",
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


@pytest.mark.parametrize(("payload", "expected"), [(b'{"sum":42}', {"sum": 42}), (b"\xff\x00", b"\xff\x00")])
async def test_store_queue_result_preserves_binary_payloads(payload: bytes, expected: object) -> None:
    store = StatefulAsyncQueueStore()
    task_id = uuid.uuid4()
    await store.enqueue(QueueEntry(job_id=str(task_id), queue="default", task_name="work", payload=b"", result=payload))
    record = await StoreQueueBackend(store=store).get_task(task_id)
    assert record is not None
    assert record.result == expected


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


_SQL_PAIR_SPECS = [
    pytest.param((PostgreSQLQueueBackend, "postgres://fake", False), id="postgres-store"),
    pytest.param((OracleQueueBackend, "oracle://fake", False), id="oracle-store"),
    pytest.param((SpannerQueueBackend, "spanner://fake", True), id="spanner-store"),
]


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


async def test_duckdb_queue_backend_settings_injection_and_native_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DuckDBQueueBackend validates vertebra.db.adapters.duckdb._native, unpacks QueueBackendSettings, and preserves caller resources."""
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


@pytest.mark.parametrize(
    "ddl",
    [mssql_queue_mod.MSSQL_QUEUE_DDL, mysql_queue_mod.MYSQL_QUEUE_DDL],
    ids=["mssql", "mysql"],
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
        assert len(async_created) == 1
        assert len(sync_created) == 0
        assert async_only.store is not None
        await async_only.close()
        assert len(sync_created) == 0
        assert closed_events == ["async"]
        await async_only.close()
        assert closed_events == ["async"]

        closed_events.clear()
        both = backend_cls(QueueConfig(backend_url=url))
        assert len(async_created) == 2
        assert len(sync_created) == 0
        first_sync = both.sync_store
        second_sync = both.sync_store
        assert first_sync is not None
        assert first_sync is second_sync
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
                raise RuntimeError("transient ddl failure")
            ensure_started.set()
            await ensure_release.wait()

    store = _SlowSchemaAsyncStore()
    backend = backend_cls(store=cast("Any", store), auto_create_schema=True)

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
    assert len(results) == 16
    assert sync_ensure_calls == 1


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
        _ = (worker_id, lease_seconds)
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
        _ = (before_ms, limit)
        return 3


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
