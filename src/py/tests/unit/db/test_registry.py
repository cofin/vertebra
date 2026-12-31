"""Unit tests for DatabaseRegistry URL parsing, pool isolation, lazy exports, and shared SHM broker resolution."""

import asyncio
import gc
import importlib
import multiprocessing as mp
import os
import subprocess
import sys
import threading
import weakref
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, cast

import pytest

import vertebra
from tests.unit.shm_test_support import unique_shm_name
from vertebra._vertebra import LeaseBroker
from vertebra.db import (
    AlloyDBConfig,
    AsyncAlloyDBDialer,
    AsyncCloudSQLDialer,
    CloudSQLConfig,
    OperationalError,
    ProgrammingError,
    SyncAlloyDBDialer,
    SyncCloudSQLDialer,
    provide_driver,
)
from vertebra.db import registry as registry_mod
from vertebra.db.adapters.bigquery import BigQueryConfig
from vertebra.db.adapters.databricks import DatabricksConfig
from vertebra.db.adapters.datafusion import DataFusionConfig, DataFusionEngine
from vertebra.db.adapters.db2 import DB2Config
from vertebra.db.adapters.duckdb import DuckDBConfig
from vertebra.db.adapters.mongodb import MongoDBConfig
from vertebra.db.adapters.mssql import AsyncMSSQLDriver, MSSQLConfig, SyncMSSQLDriver
from vertebra.db.adapters.mysql import AsyncMySQLDriver, MySQLConfig, SyncMySQLDriver
from vertebra.db.adapters.oracle import OracleConfig
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.adapters.redis import RedisConfig
from vertebra.db.adapters.spanner import (
    SpannerConfig,
)
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
from vertebra.db.adapters.sybase import SybaseConfig
from vertebra.db.adapters.valkey import AsyncValkeyDriver, SyncValkeyDriver, ValkeyConfig
from vertebra.db.cloud import gcp as gcp_mod
from vertebra.db.registry import BROKER_NAME_ENV, SCHEME_REGISTRY, DatabaseRegistry
from vertebra.extensions.broker import BrokerConfig, BrokerHost
from vertebra.extensions.sqlspec.driver.config import AdapterLifecycleMixin
from vertebra.typing import reset_dependency_cache


@pytest.mark.parametrize(
    ("url", "expected_cls"),
    [
        ("postgresql://localhost:5432/appdb", PostgreSQLConfig),
        ("postgres://localhost:5432/appdb", PostgreSQLConfig),
        ("postgresql+vertebra://localhost:5432/appdb", PostgreSQLConfig),
        ("mysql://localhost:3306/appdb", MySQLConfig),
        ("mariadb://localhost:3306/appdb", MySQLConfig),
        ("sqlite:///tmp.db", SQLiteConfig),
        ("oracle://scott:tiger@localhost:1521/FREEPDB1", OracleConfig),
        ("mssql://sa:secret@localhost:1433/master", MSSQLConfig),
        ("sqlserver://sa:secret@localhost:1433/master", MSSQLConfig),
        ("sybase://sa:secret@localhost:5000/master", SybaseConfig),
        ("sybases://sa:secret@localhost:5000/master", SybaseConfig),
        ("duckdb:///tmp.duckdb", DuckDBConfig),
        ("bigquery://proj/ds", BigQueryConfig),
        ("bq://proj/ds", BigQueryConfig),
        ("bigquery+vertebra://proj/ds", BigQueryConfig),
        ("databricks://tok@adb-1.azuredatabricks.net/main/default?http_path=/sql/1.0/warehouses/wh1", DatabricksConfig),
        ("databricks+vertebra://tok@adb-1.azuredatabricks.net?warehouse_id=wh1", DatabricksConfig),
        ("mongodb://localhost:27017/appdb", MongoDBConfig),
        ("mongodb+srv://cluster0.example.mongodb.net/appdb", MongoDBConfig),
        ("db2://db2inst1:secret@localhost:50000/testdb", DB2Config),
        ("db2s://db2inst1:secret@localhost:50001/testdb", DB2Config),
        ("spanner://projects/p/instances/i/databases/d", SpannerConfig),
        ("spangres://projects/p/instances/i/databases/d", SpannerConfig),
        ("spanner+googlesql://projects/p/instances/i/databases/d", SpannerConfig),
        ("spanner+spangres://projects/p/instances/i/databases/d", SpannerConfig),
        ("spanner+vertebra://projects/p/instances/i/databases/d", SpannerConfig),
        ("spangres+vertebra://projects/p/instances/i/databases/d", SpannerConfig),
        ("redis://localhost:6379/0", RedisConfig),
        ("rediss://localhost:6379/0", RedisConfig),
        ("valkey://localhost:6379/0", ValkeyConfig),
        ("valkeys://localhost:6379/0", ValkeyConfig),
        ("datafusion://in_process?target_partitions=4", DataFusionConfig),
        ("cloudsql://proj:us-central1:inst", CloudSQLConfig),
        ("alloydb:///projects/p/locations/l/clusters/c/instances/i", AlloyDBConfig),
    ],
)
def test_polymorphic_registry_parse_url_roundtrip(url: str, expected_cls: type[Any]) -> None:
    """Verify every supported database, cache, analytics, and dialer URL scheme round-trips via from_url."""
    parsed = DatabaseRegistry.parse_url(url)
    assert isinstance(parsed, expected_cls)
    assert parsed == expected_cls.from_url(url)


def test_registry_parse_url_rejects_memory_scheme() -> None:
    """DatabaseRegistry.parse_url rejects the memory:// scheme."""
    with pytest.raises(ValueError, match="Unsupported database URL scheme: 'memory'"):
        DatabaseRegistry.parse_url("memory://")


def test_registry_parse_url_executes_zero_eager_driver_imports() -> None:
    """Verify importing DatabaseRegistry and calling parse_url imports zero adapter driver modules."""
    sample_urls = (
        "postgresql://localhost:5432/appdb",
        "mysql://localhost:3306/appdb",
        "sqlite:///tmp.db",
        "oracle://scott:tiger@localhost:1521/FREEPDB1",
        "mssql://sa:secret@localhost:1433/master",
        "sybase://sa:secret@localhost:5000/master",
        "duckdb:///tmp.duckdb",
        "bigquery://proj/ds",
        "databricks://tok@adb-1.azuredatabricks.net?http_path=/sql/1.0/warehouses/wh1",
        "mongodb://localhost:27017/appdb",
        "db2://db2inst1:secret@localhost:50000/testdb",
        "spanner://projects/p/instances/i/databases/d",
        "redis://localhost:6379/0",
        "valkey://localhost:6379/0",
        "datafusion://in_process",
        "cloudsql://proj:us-central1:inst",
        "alloydb:///projects/p/locations/l/clusters/c/instances/i",
    )
    saved = {
        name: sys.modules.pop(name)
        for name in list(sys.modules)
        if name == "vertebra.db" or name.startswith("vertebra.db.")
    }
    reset_dependency_cache()
    try:
        reg_mod = importlib.import_module("vertebra.db.registry")
        driver_mods_on_import = [
            name for name in sys.modules if name.startswith("vertebra.db.adapters.") and name.endswith(".driver")
        ]
        assert driver_mods_on_import == []

        parsed_configs = [reg_mod.DatabaseRegistry.parse_url(u) for u in sample_urls]
        driver_mods_after_parse = [
            name for name in sys.modules if name.startswith("vertebra.db.adapters.") and name.endswith(".driver")
        ]
        assert driver_mods_after_parse == []

        sqlite_cfg = parsed_configs[2]
        sync_cls, async_cls = sqlite_cfg.resolve_driver_classes()
        assert sync_cls.__name__ == "SyncSQLiteDriver"
        assert async_cls.__name__ == "AsyncSQLiteDriver"
        assert "vertebra.db.adapters.sqlite.driver" in sys.modules
        assert "vertebra.db.adapters.postgres.driver" not in sys.modules
        assert "vertebra.db.adapters.bigquery.driver" not in sys.modules
        assert "vertebra.db.adapters.databricks.driver" not in sys.modules
        assert "vertebra.db.adapters.mongodb.driver" not in sys.modules
        assert "vertebra.db.adapters.db2.driver" not in sys.modules
    finally:
        for name in list(sys.modules):
            if name == "vertebra.db" or name.startswith("vertebra.db."):
                sys.modules.pop(name, None)
        sys.modules.update(saved)
        if "vertebra.db" in saved:
            vertebra.__dict__["db"] = saved["vertebra.db"]
        reset_dependency_cache()


async def test_pool_key_memory_isolation_and_provide_driver_resolution(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify pool_key returns None for isolated memory DBs and provide_driver resolves drivers."""
    monkeypatch.chdir(tmp_path)
    assert SQLiteConfig(path=":memory:").pool_key() is None
    assert SQLiteConfig(path="file:memdb1?mode=memory").pool_key() is None
    assert SQLiteConfig(path="file:memdb1?mode=memory&cache=shared").pool_key() is not None
    file_db = tmp_path / "shared_pool.db"
    assert SQLiteConfig(path=str(file_db)).pool_key() is not None

    assert DuckDBConfig(database=":memory:").pool_key() is None
    assert DuckDBConfig(path="/tmp/x.duckdb").pool_key() == ("duckdb", str(Path("/tmp/x.duckdb").resolve()), False)

    assert RedisConfig(url="redis://localhost:6379/0").pool_key() == ("redis", "redis://localhost:6379/0")
    assert ValkeyConfig(url="valkey://localhost:6379/0").pool_key() == ("valkey", "valkey://localhost:6379/0")
    assert DataFusionConfig(target_partitions=2).pool_key() is not None
    assert CloudSQLConfig(instance_connection_name="p:r:i").pool_key() == ("cloudsql", "p:r:i")
    assert AlloyDBConfig(instance_uri="/projects/p/locations/l/clusters/c/instances/i").pool_key() == (
        "alloydb",
        "/projects/p/locations/l/clusters/c/instances/i",
    )

    assert DatabaseRegistry.pool_fingerprint("sqlite:///:memory:") is None
    assert DatabaseRegistry.pool_fingerprint("duckdb:///:memory:") is None

    reg = DatabaseRegistry()
    m1: SyncSQLiteDriver | None = None
    m2: SyncSQLiteDriver | None = None
    am1: AsyncSQLiteDriver | None = None
    am2: AsyncSQLiteDriver | None = None
    s1: SyncSQLiteDriver | None = None
    sm1: SyncSQLiteDriver | None = None
    named_sync: SyncSQLiteDriver | None = None
    named_async: AsyncSQLiteDriver | None = None
    vk_sync: SyncValkeyDriver | None = None
    vk_async: AsyncValkeyDriver | None = None
    try:
        m1 = provide_driver("sqlite:///:memory:", sync=True, registry=reg)
        m2 = provide_driver("sqlite:///:memory:", sync=True, registry=reg)
        assert isinstance(m1, SyncSQLiteDriver)
        assert isinstance(m2, SyncSQLiteDriver)
        assert m1 is not m2
        m1.execute("CREATE TABLE iso_check (id INTEGER PRIMARY KEY)")
        with pytest.raises((OperationalError, ProgrammingError)):
            m2.select("SELECT id FROM iso_check")

        am1 = provide_driver("sqlite:///:memory:", sync=False, registry=reg)
        am2 = provide_driver("sqlite:///:memory:", sync=False, registry=reg)
        assert isinstance(am1, AsyncSQLiteDriver)
        assert isinstance(am2, AsyncSQLiteDriver)
        assert am1 is not am2

        s1 = provide_driver(SQLiteConfig(path=str(file_db)), sync=True, registry=reg)
        s2 = provide_driver(SQLiteConfig(path=str(file_db)), sync=True, registry=reg)
        assert s1 is s2

        shared_mem_cfg = SQLiteConfig(path="file:memdb_shared_t06?mode=memory&cache=shared")
        sm1 = provide_driver(shared_mem_cfg, sync=True, registry=reg)
        sm2 = provide_driver(shared_mem_cfg, sync=True, registry=reg)
        assert sm1 is sm2

        reg.register("sqlite_named", SQLiteConfig(path=str(tmp_path / "named.db")))
        named_sync = provide_driver("sqlite_named", sync=True, registry=reg)
        named_async = provide_driver("sqlite_named", sync=False, registry=reg)
        assert isinstance(named_sync, SyncSQLiteDriver)
        assert isinstance(named_async, AsyncSQLiteDriver)
        assert provide_driver("sqlite_named", sync=True, registry=reg) is named_sync
        assert provide_driver("sqlite_named", sync=False, registry=reg) is named_async

        df_cfg = DataFusionConfig(target_partitions=2)
        df_sync = provide_driver(df_cfg, sync=True, registry=reg)
        df_async = provide_driver(df_cfg, sync=False, registry=reg)
        assert isinstance(df_sync, DataFusionEngine)
        assert isinstance(df_async, DataFusionEngine)
        assert provide_driver("datafusion://in_process?target_partitions=2", sync=True, registry=reg) is df_sync

        vk_sync = provide_driver("valkey://localhost:6379/0", sync=True, registry=reg)
        vk_async = provide_driver("valkey://localhost:6379/0", sync=False, registry=reg)
        assert isinstance(vk_sync, SyncValkeyDriver)
        assert isinstance(vk_async, AsyncValkeyDriver)
    finally:
        for sync_drv in (m1, m2, s1, sm1, named_sync, vk_sync):
            if sync_drv is not None:
                sync_drv.close()
        for async_drv in (am1, am2, named_async, vk_async):
            if async_drv is not None:
                await async_drv.close()


def test_registry_get_dialer_sync_async_caching_mssql_wiring_and_provide_driver_type_error() -> None:
    """Verify get_dialer caches sync/async dialers separately, wires PG/MySQL/MSSQL, and provide_driver rejects dialers."""
    reg = DatabaseRegistry()
    csql_cfg = CloudSQLConfig(instance_connection_name="proj:us-central1:inst")
    alloy_cfg = AlloyDBConfig(instance_uri="/projects/p/locations/us-central1/clusters/c/instances/i")

    sync_csql = reg.get_dialer(csql_cfg, sync=True)
    async_csql = reg.get_dialer(csql_cfg, sync=False)
    assert isinstance(sync_csql, SyncCloudSQLDialer)
    assert isinstance(async_csql, AsyncCloudSQLDialer)
    assert reg.get_dialer(csql_cfg, sync=True) is sync_csql
    assert reg.get_dialer(csql_cfg) is async_csql
    assert cast("object", sync_csql) is not cast("object", async_csql)

    sync_alloy = reg.get_dialer(alloy_cfg, sync=True)
    async_alloy = reg.get_dialer(alloy_cfg, sync=False)
    assert isinstance(sync_alloy, SyncAlloyDBDialer)
    assert isinstance(async_alloy, AsyncAlloyDBDialer)
    assert reg.get_dialer(alloy_cfg, sync=True) is sync_alloy
    assert reg.get_dialer(alloy_cfg) is async_alloy
    assert cast("object", sync_alloy) is not cast("object", async_alloy)

    assert reg.get_shared_driver(csql_cfg) is async_csql
    assert reg.get_shared_sync_driver(csql_cfg) is sync_csql
    assert reg.get_shared_driver(alloy_cfg) is async_alloy
    assert reg.get_shared_sync_driver(alloy_cfg) is sync_alloy

    pg_cfg = PostgreSQLConfig(dsn="postgresql://localhost:5432/appdb", cloud_sql_instance="proj:us-central1:inst")
    my_cfg = MySQLConfig(dsn="mysql://localhost:3306/appdb", cloud_sql_instance="proj:us-central1:inst")
    ms_cfg = MSSQLConfig(host="localhost", port=1433, database="master", cloud_sql_instance="proj:us-central1:inst")
    assert (
        MSSQLConfig.from_url(
            "mssql://localhost:1433/master?cloud_sql_instance=proj:us-central1:inst"
        ).cloud_sql_instance
        == "proj:us-central1:inst"
    )
    assert (
        MSSQLConfig.from_url("mssql://localhost:1433/master?cloudsql_instance=proj:us-central1:inst").cloud_sql_instance
        == "proj:us-central1:inst"
    )

    pg_sync = cast("SyncPostgreSQLDriver", reg.get_shared_sync_driver(pg_cfg))
    pg_async = cast("AsyncPostgreSQLDriver", reg.get_shared_driver(pg_cfg))
    my_sync = cast("SyncMySQLDriver", reg.get_shared_sync_driver(my_cfg))
    my_async = cast("AsyncMySQLDriver", reg.get_shared_driver(my_cfg))
    ms_sync = cast("SyncMSSQLDriver", reg.get_shared_sync_driver(ms_cfg))
    ms_async = cast("AsyncMSSQLDriver", reg.get_shared_driver(ms_cfg))

    assert pg_sync.dialer is sync_csql
    assert pg_async.dialer is async_csql
    assert my_sync.dialer is sync_csql
    assert my_async.dialer is async_csql
    assert ms_sync.dialer is sync_csql
    assert ms_async.dialer is async_csql

    reg.register("dialer_only", csql_cfg)
    bad_targets: tuple[Any, ...] = (
        csql_cfg,
        alloy_cfg,
        "cloudsql://proj:us-central1:inst",
        "alloydb:///projects/p/locations/us-central1/clusters/c/instances/i",
        "dialer_only",
    )
    for bad_target in bad_targets:
        with pytest.raises(TypeError, match="get_dialer"):
            provide_driver(bad_target, sync=False, registry=reg)
        with pytest.raises(TypeError, match="get_dialer"):
            provide_driver(bad_target, sync=True, registry=reg)


_ADAPTER_ENGINES: tuple[str, ...] = (
    "postgres",
    "mysql",
    "sqlite",
    "oracle",
    "mssql",
    "sybase",
    "duckdb",
    "bigquery",
    "databricks",
    "mongodb",
    "db2",
    "spanner",
    "redis",
    "valkey",
    "datafusion",
)


_EXPECTED_DB_EXPORTS: frozenset[str] = frozenset(
    {
        "ARROW_SHM_THRESHOLD_ROWS",
        "AlloyDBAuthType",
        "AlloyDBClusterURI",
        "AlloyDBConfig",
        "ArrowCursor",
        "AsyncAWSAuroraDSQLDialer",
        "AsyncAWSRDSDialer",
        "AsyncAlloyDBDialer",
        "AsyncAzureEntraDialer",
        "AsyncChangeSource",
        "AsyncCloudSQLDialer",
        "AsyncDatabaseDriver",
        "AsyncPipeline",
        "AsyncPipelineCapable",
        "AsyncQueueStore",
        "BaseDatabaseConfig",
        "CDCConfig",
        "ChangeEvent",
        "ChangeFeed",
        "CloudSQLConfig",
        "CloudSQLInstanceURI",
        "CommonDriverMixin",
        "ConnectionFailure",
        "DataError",
        "DatabaseError",
        "DatabaseRegistry",
        "DelegatedAsyncDatabaseDriver",
        "EmbeddingPushdown",
        "IntegrityError",
        "InterfaceError",
        "InternalError",
        "NotFoundError",
        "NotSupportedError",
        "NotificationEvent",
        "AsyncNotificationSource",
        "SyncNotificationSource",
        "OperationalError",
        "PoolExhaustedError",
        "ProgrammingError",
        "QueryCancelledError",
        "QueueEntry",
        "SerializationFailure",
        "SyncAWSAuroraDSQLDialer",
        "SyncAWSRDSDialer",
        "SyncAlloyDBDialer",
        "SyncAzureEntraDialer",
        "SyncChangeSource",
        "SyncCloudSQLDialer",
        "SyncDatabaseDriver",
        "SyncPipeline",
        "SyncPipelineCapable",
        "SyncQueueStore",
        "TenantPredicate",
        "TenantScopeConfig",
        "aws_rds_root_ca_pem",
        "dbapi",
        "provide_driver",
    }
)


@pytest.mark.parametrize("engine", _ADAPTER_ENGINES)
def test_adapter_package_imports(engine: str) -> None:
    """Verify each engine lives under vertebra.db.adapters.<engine> and defines __all__."""
    adapter_mod = importlib.import_module(f"vertebra.db.adapters.{engine}")
    assert adapter_mod.__all__


def test_database_registry_url_schemes() -> None:
    """Verify URL scheme parsing across PostgreSQL, MySQL, SQLite, Redis, Valkey, Cloud SQL, and AlloyDB."""
    registry = DatabaseRegistry()
    assert isinstance(registry.register("pg", "postgresql+vertebra://u:p@localhost:5432/db"), PostgreSQLConfig)
    assert isinstance(registry.register("valkey", "valkeys://localhost:6379/0"), ValkeyConfig)
    assert isinstance(DatabaseRegistry.parse_url("cloudsql://proj:us-central1:inst"), CloudSQLConfig)
    assert isinstance(
        DatabaseRegistry.parse_url("alloydb://projects/p/locations/r/clusters/c/instances/i"),
        AlloyDBConfig,
    )
    registry.register("sqlite_mem", "sqlite:///:memory:")
    sync_sqlite = registry.get_sync_driver("sqlite_mem")
    assert isinstance(sync_sqlite, SyncSQLiteDriver)
    sync_sqlite.close()


@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    """Clear the variables broker resolution reads, restoring them after the test."""
    for name in (
        "VERTEBRA_BROKER_SHM_FD",
        "VERTEBRA_BROKER_SHM_SIZE",
        "VERTEBRA_BROKER_POOL_SIZE",
        "VERTEBRA_BROKER_MAX_OVERFLOW",
        BROKER_NAME_ENV,
    ):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


def test_first_process_creates_a_named_segment_and_exports_its_name(clean_env: pytest.MonkeyPatch) -> None:
    """A process with no broker variables creates ``/vtb-pool-<pid>-<random>`` and exports the name."""
    broker = DatabaseRegistry._resolve_default_broker(2, 0)
    try:
        name = os.environ[BROKER_NAME_ENV]
        assert name.startswith(f"/vtb-pool-{os.getpid()}-")
        assert len(name) <= 31
        assert broker.owner_pid == os.getpid()
        assert LeaseBroker.open_named(name).owner_pid == os.getpid()
    finally:
        broker.unlink()


def test_spawned_process_draws_on_the_parent_segment(clean_env: pytest.MonkeyPatch) -> None:
    """A process started from the script inherits the name and takes its lease from the same table."""
    broker = DatabaseRegistry._resolve_default_broker(4, 0)
    try:
        ctx = mp.get_context("spawn")
        results: mp.Queue[tuple[str | None, int, bool]] = ctx.Queue()
        child = ctx.Process(target=_child_takes_a_lease, args=(results,))
        child.start()
        name, child_pid, leased = results.get(timeout=30)
        child.join(timeout=30)
        assert child.exitcode == 0
        assert name == os.environ[BROKER_NAME_ENV]
        assert leased
        assert len(broker.active_leases_for_worker(child_pid)) == 1
    finally:
        broker.unlink()


def test_named_segment_in_the_environment_is_attached(clean_env: pytest.MonkeyPatch) -> None:
    """``VERTEBRA_BROKER_SHM_NAME`` attaches to an existing segment instead of creating one."""
    name = unique_shm_name("pool")
    owner = LeaseBroker.create_named(name, pool_size=1, max_overflow=0)
    try:
        clean_env.setenv(BROKER_NAME_ENV, name)
        attached = DatabaseRegistry._resolve_default_broker(8, 8)
        assert attached.try_acquire(os.getpid()) is not None
        assert owner.try_acquire(os.getpid()) is None
    finally:
        owner.unlink()


def test_size_variables_bound_a_created_segment(clean_env: pytest.MonkeyPatch) -> None:
    """``VERTEBRA_BROKER_POOL_SIZE`` and ``VERTEBRA_BROKER_MAX_OVERFLOW`` size the segment a script creates."""
    clean_env.setenv("VERTEBRA_BROKER_POOL_SIZE", "2")
    clean_env.setenv("VERTEBRA_BROKER_MAX_OVERFLOW", "0")
    broker = DatabaseRegistry._resolve_default_broker(32, 16)
    try:
        grants = [broker.try_acquire(os.getpid()) for _ in range(3)]
        assert [grant is not None for grant in grants] == [True, True, False]
    finally:
        broker.unlink()


def _child_takes_a_lease(results: "mp.Queue[tuple[str | None, int, bool]]") -> None:
    """Resolve the default broker in a spawned process, take one lease, and report the segment name."""
    broker = DatabaseRegistry._resolve_default_broker(4, 0)
    grant = broker.try_acquire(os.getpid())
    results.put((os.environ.get(BROKER_NAME_ENV), os.getpid(), grant is not None))


def test_databricks_adapter_lazy_exports_and_registry_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Databricks adapter exports and registry driver builders resolve lazily without importing ``vertebra.db.adapters.databricks._native``."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.databricks._native", None)
    reset_dependency_cache("vertebra.db.adapters.databricks._native")
    try:
        adapter_mod = importlib.import_module("vertebra.db.adapters.databricks")
        assert adapter_mod.__all__ == (
            "DATABRICKS_DIALECT_TAG",
            "AsyncDatabricksDriver",
            "AsyncDatabricksPipeline",
            "DatabricksConfig",
            "DatabricksCore",
            "DatabricksTokenProvider",
            "SyncDatabricksDriver",
            "SyncDatabricksPipeline",
        )
        assert SCHEME_REGISTRY["databricks"] is DatabricksConfig

        url = "databricks://dapi-tok@adb-42.azuredatabricks.net/main/analytics?http_path=/sql/1.0/warehouses/wh42"
        parsed = DatabaseRegistry.parse_url(url)
        assert isinstance(parsed, DatabricksConfig)
        assert parsed.host == "https://adb-42.azuredatabricks.net"
        assert parsed.http_path == "/sql/1.0/warehouses/wh42"

        sync_cls, async_cls = parsed.resolve_driver_classes()
        assert sync_cls.__name__ == "SyncDatabricksDriver"
        assert async_cls.__name__ == "AsyncDatabricksDriver"

        reg = DatabaseRegistry()
        reg.register("dbx", url)
        sync_drv = reg.get_sync_driver("dbx")
        async_drv = reg.get_driver("dbx")
        assert isinstance(sync_drv, sync_cls)
        assert isinstance(async_drv, async_cls)
    finally:
        reset_dependency_cache("vertebra.db.adapters.databricks._native")


@pytest.mark.parametrize(
    "url",
    [
        "mongodb://localhost:27017/appdb",
        "mongodb+srv://cluster0.example.mongodb.net/appdb",
    ],
    ids=["mongodb", "mongodb+srv"],
)
def test_mongodb_registry_url_dispatch(
    url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """MongoDB adapter exports and registry dispatch resolve both schemes lazily without importing vertebra.db.adapters.mongodb._native."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.mongodb._native", None)
    reset_dependency_cache("vertebra.db.adapters.mongodb._native")
    try:
        adapter_mod = importlib.import_module("vertebra.db.adapters.mongodb")
        assert adapter_mod.__all__ == (
            "AsyncMongoDBChangeStreamSource",
            "AsyncMongoDBDriver",
            "AsyncMongoDBPipeline",
            "AsyncMongoDBQueueStore",
            "MemoryMongoDBCheckpointStore",
            "MongoDBChangeConfig",
            "MongoDBCheckpoint",
            "MongoDBCheckpointStore",
            "MongoDBConfig",
            "SyncMongoDBChangeStreamSource",
            "SyncMongoDBDriver",
            "SyncMongoDBPipeline",
            "SyncMongoDBQueueStore",
            "bson_size",
            "bson_type_name",
            "decode_bson",
            "encode_bson",
            "is_documentdb_host",
            "is_mongodb_auth_error",
            "redact_mongodb_url",
        )
        assert SCHEME_REGISTRY["mongodb"] is MongoDBConfig
        assert SCHEME_REGISTRY["mongodb+srv"] is MongoDBConfig

        parsed = DatabaseRegistry.parse_url(url)
        assert isinstance(parsed, MongoDBConfig)
        assert parsed.dialect_tag == 14
        assert parsed.database == "appdb"

        sync_cls, async_cls = parsed.resolve_driver_classes()
        assert sync_cls.__name__ == "SyncMongoDBDriver"
        assert async_cls.__name__ == "AsyncMongoDBDriver"

        reg = DatabaseRegistry()
        reg.register("mongo", url)
        sync_drv = reg.get_sync_driver("mongo")
        async_drv = reg.get_driver("mongo")
        assert isinstance(sync_drv, sync_cls)
        assert isinstance(async_drv, async_cls)
    finally:
        reset_dependency_cache("vertebra.db.adapters.mongodb._native")


@pytest.mark.parametrize(
    ("url", "expected_tls", "expected_port"),
    [
        ("db2://db2inst1:secret@localhost:50000/testdb", False, 50_000),
        ("db2s://db2inst1:secret@localhost:50001/testdb", True, 50_001),
        ("db2://db2inst1:secret@localhost/testdb?security=SSL", True, 50_001),
    ],
    ids=["db2-plain", "db2s-tls", "db2-security-ssl"],
)
def test_db2_registry_url_dispatch(
    url: str,
    expected_tls: bool,
    expected_port: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DB2 adapter exports and registry dispatch resolve both schemes lazily without importing vertebra.db.adapters.db2._native."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.db2._native", None)
    reset_dependency_cache("vertebra.db.adapters.db2._native")
    try:
        adapter_mod = importlib.import_module("vertebra.db.adapters.db2")
        assert adapter_mod.__all__ == (
            "DB2_DIALECT_TAG",
            "ArrowCursor",
            "AsyncDB2Driver",
            "AsyncDB2Pipeline",
            "AsyncDB2Pool",
            "DB2Config",
            "DB2Core",
            "SyncDB2Driver",
            "SyncDB2Pipeline",
            "SyncDB2Pool",
        )
        assert SCHEME_REGISTRY["db2"] is DB2Config
        assert SCHEME_REGISTRY["db2s"] is DB2Config

        parsed = DatabaseRegistry.parse_url(url)
        assert isinstance(parsed, DB2Config)
        assert parsed.dialect_tag == 15
        assert parsed.database == "testdb"
        assert parsed.effective_tls_enabled is expected_tls
        assert parsed.effective_port == expected_port

        sync_cls, async_cls = parsed.resolve_driver_classes()
        assert sync_cls.__name__ == "SyncDB2Driver"
        assert async_cls.__name__ == "AsyncDB2Driver"

        reg = DatabaseRegistry()
        reg.register("db2", url)
        sync_drv = reg.get_sync_driver("db2")
        async_drv = reg.get_driver("db2")
        assert isinstance(sync_drv, sync_cls)
        assert isinstance(async_drv, async_cls)
    finally:
        reset_dependency_cache("vertebra.db.adapters.db2._native")


def test_sybase_adapter_scheme_dispatch_and_tls_defaults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SCHEME_REGISTRY dispatches sybase:// and sybases:// to SybaseConfig with distinct TLS defaults."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.sybase._native", None)
    reset_dependency_cache("vertebra.db.adapters.sybase._native")
    try:
        assert SCHEME_REGISTRY["sybase"] is SybaseConfig
        assert SCHEME_REGISTRY["sybases"] is SybaseConfig

        plain = DatabaseRegistry.parse_url("sybase://sa:pw@h/db")
        assert isinstance(plain, SybaseConfig)
        assert plain.host == "h"
        assert plain.port == 5000
        assert plain.database == "db"
        assert plain.tls_mode == "disable"

        secure = DatabaseRegistry.parse_url("sybases://sa:pw@h/db")
        assert isinstance(secure, SybaseConfig)
        assert secure.host == "h"
        assert secure.port == 5000
        assert secure.database == "db"
        assert secure.tls_mode == "verify-full"

        sync_cls, async_cls = plain.resolve_driver_classes()
        assert sync_cls.__name__ == "SyncSybaseDriver"
        assert async_cls.__name__ == "AsyncSybaseDriver"

        reg = DatabaseRegistry()
        reg.register("ase", "sybase://sa:pw@h/db")
        assert isinstance(reg.get_sync_driver("ase"), sync_cls)
        assert isinstance(reg.get_driver("ase"), async_cls)
    finally:
        reset_dependency_cache("vertebra.db.adapters.sybase._native")


@pytest.mark.parametrize(
    ("replica_mode", "expected_names"),
    [
        ("mapping", ("ro1", "ro2")),
        ("sequence", ("0", "1")),
        ("empty", ()),
    ],
)
async def test_database_registry_register_pool_routes_through_shared_broker_host(
    tmp_path: Path,
    replica_mode: str,
    expected_names: tuple[str, ...],
) -> None:
    """Verify DatabaseRegistry.register_pool routes primary, named, and round-robin read drivers via BrokerHost."""
    primary_url = f"sqlite:///{tmp_path / 'primary.db'}"
    replicas: dict[str, str] | list[str]
    if replica_mode == "mapping":
        replicas = {
            "ro1": f"sqlite:///{tmp_path / 'ro1.db'}",
            "ro2": f"sqlite:///{tmp_path / 'ro2.db'}",
        }
    elif replica_mode == "sequence":
        replicas = [
            f"sqlite:///{tmp_path / 'seq0.db'}",
            f"sqlite:///{tmp_path / 'seq1.db'}",
        ]
    else:
        replicas = []

    host = BrokerHost(BrokerConfig(pool_size=4, max_overflow=0, acquire_timeout_ms=500))
    host.start()
    registry = DatabaseRegistry(broker=host)
    try:
        registry.register_pool("app", primary_url, replicas=replicas)
        transport = host.transport
        assert registry.broker_host is host
        assert registry.broker is transport

        assert registry.resolve_pool_route("app") == "app"
        assert registry.resolve_pool_route("app", role="primary") == "app"

        sync_primary = registry.get_sync_driver("app", role="primary")
        async_primary = registry.get_driver("app", role="primary")
        assert isinstance(sync_primary, SyncSQLiteDriver)
        assert isinstance(async_primary, AsyncSQLiteDriver)
        assert sync_primary.broker is host.transport
        assert async_primary.broker is host.transport
        assert sync_primary.config.database == str(tmp_path / "primary.db")

        if expected_names:
            first_name, second_name = expected_names
            assert registry.resolve_pool_route("app", replica_name=second_name) == f"app:replica:{second_name}"

            sync_named = registry.get_sync_driver("app", role="read", replica_name=second_name)
            async_named = registry.get_driver("app", replica_name=second_name)
            assert isinstance(sync_named, SyncSQLiteDriver)
            assert isinstance(async_named, AsyncSQLiteDriver)
            assert sync_named is not sync_primary
            assert sync_named.broker is host.transport
            expected_file = "ro2.db" if replica_mode == "mapping" else "seq1.db"
            assert sync_named.config.database == str(tmp_path / expected_file)

            assert registry.resolve_pool_route("app", role="read") == f"app:replica:{first_name}"
            assert registry.resolve_pool_route("app", role="read") == f"app:replica:{second_name}"
            assert registry.resolve_pool_route("app", role="read") == f"app:replica:{first_name}"

            rr_sync = registry.get_sync_driver("app", role="read")
            assert rr_sync is sync_named
            pools = transport.metrics().pools
            assert "app" in pools
            assert f"app:replica:{first_name}" in pools
            assert f"app:replica:{second_name}" in pools
        else:
            assert registry.resolve_pool_route("app", role="read") == "app"
            assert registry.get_sync_driver("app", role="read") is sync_primary
            assert registry.get_driver("app", role="read") is async_primary

        with pytest.raises(KeyError):
            registry.resolve_pool_route("app", role="read", replica_name="missing")
        with pytest.raises(KeyError):
            registry.get_sync_driver("app", role="read", replica_name="missing")
        with pytest.raises(ValueError):
            registry.resolve_pool_route("app", role=cast("Any", "invalid"))

        await registry.aclose()
    finally:
        host.stop(timeout=2.0)


def test_cdc_listen_notify_spill_and_logical_emit() -> None:
    """Verify ChangeFeed >7500-byte spill hydration, replay_since, bounded eviction, and logical emit SQL."""
    from vertebra.db import CDCConfig, ChangeFeed
    from vertebra.db.adapters.postgres.notify import AsyncPostgresNotificationSource

    sql, params = AsyncPostgresNotificationSource.build_emit_message_sql("orders", '{"id":1}')
    assert "pg_logical_emit_message" in sql
    assert params == (True, "orders", b'{"id":1}')

    bridge = ChangeFeed(CDCConfig(max_history_size=2))
    small_wire, small_evt = bridge.publish_event("INSERT", {"id": 1})
    assert small_evt.spilled is False
    assert bridge.hydrate_notification(small_wire).payload == {"id": 1}

    large_payload = {"blob": "x" * 8000}
    large_wire, large_evt = bridge.publish_event("UPDATE", large_payload)
    assert large_evt.spilled is True
    assert len(large_wire) < 200
    hydrated = bridge.hydrate_notification(large_wire)
    assert hydrated.spilled is True
    assert hydrated.payload == large_payload
    assert len(bridge.replay_since(1)) == 1


def test_database_registry_concurrent_get_driver_and_get_dialer_no_deadlock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent get_driver and get_dialer calls enforce single lock order with zero AB-BA deadlock."""
    reg = DatabaseRegistry()
    csql_cfg = CloudSQLConfig(instance_connection_name="proj:us-central1:inst-race")
    pg_cfg = PostgreSQLConfig(
        dsn="postgresql://app@127.0.0.1:5432/db",
        cloud_sql_instance="proj:us-central1:inst-race",
    )
    reg.register("csql_pg", pg_cfg)

    barrier = threading.Barrier(2, timeout=5.0)
    dialer_entered = threading.Event()

    class _TracingAsyncDialer(AsyncCloudSQLDialer):
        def __init__(self, cfg: CloudSQLConfig) -> None:
            dialer_entered.set()
            super().__init__(cfg)

    class _TracingSyncDialer(SyncCloudSQLDialer):
        def __init__(self, cfg: CloudSQLConfig) -> None:
            super().__init__(cfg)

    monkeypatch.setattr(gcp_mod, "AsyncCloudSQLDialer", _TracingAsyncDialer)
    monkeypatch.setattr(gcp_mod, "SyncCloudSQLDialer", _TracingSyncDialer)

    def _call_get_driver() -> tuple[Any, Any]:
        barrier.wait()
        return reg.get_driver("csql_pg"), reg.get_sync_driver("csql_pg")

    def _call_get_dialer() -> tuple[Any, Any]:
        barrier.wait()
        return reg.get_dialer(csql_cfg, sync=False), reg.get_dialer(csql_cfg, sync=True)

    with ThreadPoolExecutor(max_workers=2) as executor:
        fut_driver = executor.submit(_call_get_driver)
        fut_dialer = executor.submit(_call_get_dialer)
        async_drv, sync_drv = fut_driver.result(timeout=5.0)
        async_dlr, sync_dlr = fut_dialer.result(timeout=5.0)

    assert dialer_entered.is_set()
    assert isinstance(async_drv, AsyncPostgreSQLDriver)
    assert isinstance(sync_drv, SyncPostgreSQLDriver)
    assert isinstance(async_dlr, AsyncCloudSQLDialer)
    assert isinstance(sync_dlr, SyncCloudSQLDialer)
    assert async_drv.dialer is async_dlr
    assert sync_drv.dialer is sync_dlr


def test_database_registry_weak_loop_cache_evicts_closed_gc_loops(tmp_path: Path) -> None:
    """Closing and garbage-collecting an event loop evicts its shared driver and lock map entries."""
    reg = DatabaseRegistry()
    cfg = SQLiteConfig(path=str(tmp_path / "loop_gc.db"))

    async def _fetch() -> Any:
        return reg.get_shared_driver(cfg)

    loop1 = asyncio.new_event_loop()
    loop1_ref = weakref.ref(loop1)
    try:
        drv1 = loop1.run_until_complete(_fetch())
        assert loop1.run_until_complete(_fetch()) is drv1
        assert len(reg._shared_async_drivers) == 1
        assert len(reg._loop_key_locks) == 1
        loop1.run_until_complete(drv1.close())
    finally:
        loop1.close()
    del loop1
    gc.collect()
    assert loop1_ref() is None
    assert len(reg._shared_async_drivers) == 0
    assert len(reg._loop_key_locks) == 0

    loop2 = asyncio.new_event_loop()
    try:
        drv2 = loop2.run_until_complete(_fetch())
        assert drv2 is not drv1
        loop2.run_until_complete(drv2.close())
    finally:
        loop2.close()


def test_database_registry_default_broker_eperm_fallback(
    clean_env: pytest.MonkeyPatch,
) -> None:
    """PermissionError in named SHM open/create falls back cleanly to an in-process LeaseBroker."""

    class _EpermLeaseBroker:
        @staticmethod
        def from_env() -> LeaseBroker | None:
            return None

        @staticmethod
        def open_named(_name: str) -> LeaseBroker:
            raise PermissionError(1, "Operation not permitted")

        @staticmethod
        def open_or_create_named(_name: str, _pool_size: int, _max_overflow: int) -> tuple[LeaseBroker, bool]:
            raise PermissionError(1, "Operation not permitted")

        def __call__(self, *, pool_size: int = 32, max_overflow: int = 16) -> LeaseBroker:
            return LeaseBroker(pool_size=pool_size, max_overflow=max_overflow)

    clean_env.setattr(registry_mod, "LeaseBroker", _EpermLeaseBroker())
    broker = DatabaseRegistry._resolve_default_broker(2, 0)
    assert isinstance(broker, LeaseBroker)
    grant = broker.try_acquire(os.getpid())
    assert grant is not None
    broker.release(grant.slot_index, grant.generation)

    clean_env.setenv(BROKER_NAME_ENV, "/vtb-eperm-test")
    broker2 = DatabaseRegistry._resolve_default_broker(2, 0)
    assert isinstance(broker2, LeaseBroker)
    grant2 = broker2.try_acquire(os.getpid())
    assert grant2 is not None
    broker2.release(grant2.slot_index, grant2.generation)


def test_sqlspec_resolve_share_pool_memory_defaults() -> None:
    """In-memory SQLSpec connection targets default share_pool to False unless explicitly enabled."""
    assert AdapterLifecycleMixin._resolve_share_pool(None, {"database": ":memory:"}) is False
    assert AdapterLifecycleMixin._resolve_share_pool(None, {"path": ":memory:"}) is False
    assert AdapterLifecycleMixin._resolve_share_pool(None, {"database": "file::memory:"}) is False
    assert AdapterLifecycleMixin._resolve_share_pool(None, {"url": "file::memory:?cache=shared"}) is False
    assert AdapterLifecycleMixin._resolve_share_pool(None, {"url": "sqlite:///:memory:"}) is False
    assert AdapterLifecycleMixin._resolve_share_pool(None, {"dsn": "duckdb:///:memory:"}) is False

    assert AdapterLifecycleMixin._resolve_share_pool(True, {"database": ":memory:"}) is True
    assert AdapterLifecycleMixin._resolve_share_pool(None, {"database": ":memory:", "share_pool": True}) is True
    assert AdapterLifecycleMixin._resolve_share_pool(None, {"database": "/tmp/app.db"}) is True
    assert AdapterLifecycleMixin._resolve_share_pool(False, {"database": "/tmp/app.db"}) is False


@pytest.mark.parametrize(
    ("engine", "symbol_name", "target_module", "expected_module"),
    [
        ("mssql", "SyncMSSQLDriver", "vertebra.db.adapters.mssql", "vertebra.db.adapters.mssql.driver"),
        ("mssql", "AsyncMSSQLDriver", "vertebra.db.adapters.mssql", "vertebra.db.adapters.mssql.driver"),
        ("mssql", "SyncMSSQLPipeline", "vertebra.db.adapters.mssql", "vertebra.db.adapters.mssql.driver"),
        ("mssql", "AsyncMSSQLPipeline", "vertebra.db.adapters.mssql", "vertebra.db.adapters.mssql.driver"),
        ("duckdb", "SyncDuckDBDriver", "vertebra.db.adapters.duckdb", "vertebra.db.adapters.duckdb.driver"),
        ("duckdb", "AsyncDuckDBDriver", "vertebra.db.adapters.duckdb", "vertebra.db.adapters.duckdb.driver"),
        ("duckdb", "SyncDuckDBPipeline", "vertebra.db.adapters.duckdb", "vertebra.db.adapters.duckdb.driver"),
        ("duckdb", "AsyncDuckDBPipeline", "vertebra.db.adapters.duckdb", "vertebra.db.adapters.duckdb.driver"),
        ("oracle", "SyncOracleDriver", "vertebra.db.adapters.oracle", "vertebra.db.adapters.oracle.driver"),
        ("oracle", "AsyncOracleDriver", "vertebra.db.adapters.oracle", "vertebra.db.adapters.oracle.driver"),
        ("oracle", "SyncOraclePipeline", "vertebra.db.adapters.oracle", "vertebra.db.adapters.oracle.pipeline"),
        ("oracle", "SyncOraclePipeline", "vertebra.db.adapters.oracle.driver", "vertebra.db.adapters.oracle.pipeline"),
        ("oracle", "AsyncOraclePipeline", "vertebra.db.adapters.oracle", "vertebra.db.adapters.oracle.pipeline"),
        ("oracle", "AsyncOraclePipeline", "vertebra.db.adapters.oracle.driver", "vertebra.db.adapters.oracle.pipeline"),
        ("oracle", "SyncOraclePool", "vertebra.db.adapters.oracle", "vertebra.db.adapters.oracle.driver"),
        ("oracle", "AsyncOraclePool", "vertebra.db.adapters.oracle", "vertebra.db.adapters.oracle.driver"),
        ("bigquery", "SyncBigQueryDriver", "vertebra.db.adapters.bigquery", "vertebra.db.adapters.bigquery.driver"),
        ("bigquery", "AsyncBigQueryDriver", "vertebra.db.adapters.bigquery", "vertebra.db.adapters.bigquery.driver"),
        ("bigquery", "BigQueryCore", "vertebra.db.adapters.bigquery", "vertebra.db.adapters.bigquery.core"),
        ("bigquery", "ObjectRef", "vertebra.db.adapters.bigquery", "vertebra.db.adapters.bigquery.object_tables"),
        (
            "bigquery",
            "ObjectTableConfig",
            "vertebra.db.adapters.bigquery",
            "vertebra.db.adapters.bigquery.object_tables",
        ),
        ("spanner", "SyncSpannerDriver", "vertebra.db.adapters.spanner", "vertebra.db.adapters.spanner.driver"),
        ("spanner", "AsyncSpannerDriver", "vertebra.db.adapters.spanner", "vertebra.db.adapters.spanner.driver"),
        ("spanner", "Mutation", "vertebra.db.adapters.spanner", "vertebra.db.adapters.spanner.mutations"),
        ("spanner", "MutationGroup", "vertebra.db.adapters.spanner", "vertebra.db.adapters.spanner.mutations"),
        ("spanner", "StalenessBound", "vertebra.db.adapters.spanner", "vertebra.db.adapters.spanner.mutations"),
        (
            "spanner",
            "SyncSpannerSnapshot",
            "vertebra.db.adapters.spanner",
            "vertebra.db.adapters.spanner.transactions",
        ),
        (
            "spanner",
            "AsyncSpannerSnapshot",
            "vertebra.db.adapters.spanner",
            "vertebra.db.adapters.spanner.transactions",
        ),
        (
            "spanner",
            "SyncSpannerTransaction",
            "vertebra.db.adapters.spanner",
            "vertebra.db.adapters.spanner.transactions",
        ),
        (
            "spanner",
            "AsyncSpannerTransaction",
            "vertebra.db.adapters.spanner",
            "vertebra.db.adapters.spanner.transactions",
        ),
    ],
)
def test_adapter_export_resolution_identity(
    engine: str,
    symbol_name: str,
    target_module: str,
    expected_module: str,
) -> None:
    """Adapter package and re-export modules resolve identically to each symbol's owning submodule."""
    assert engine in expected_module
    mod = importlib.import_module(target_module)
    exp_mod = importlib.import_module(expected_module)
    assert getattr(mod, symbol_name) is getattr(exp_mod, symbol_name)


def test_db_core_modules_defer_optional_heavy_imports() -> None:
    """Importing dbapi._sync, driver._common, and db.registry does not eagerly load sqlite3, gcp, arrow, schema, or otel."""
    script = (
        "import sys; "
        "import vertebra.db.dbapi._sync; "
        "import vertebra.db.driver._common; "
        "import vertebra.db.registry; "
        "forbidden = ('sqlite3', 'vertebra.db.cloud.gcp', 'vertebra.db.arrow', 'vertebra.utils.schema', 'vertebra.telemetry.otel'); "
        "loaded = [m for m in forbidden if m in sys.modules]; "
        "assert not loaded, f'eagerly loaded: {loaded}'"
    )
    completed = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert completed.returncode == 0, completed.stderr
