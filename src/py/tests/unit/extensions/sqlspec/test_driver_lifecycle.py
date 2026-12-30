"""Unit tests for Vertebra SQLSpec adapter configs, shared pools, and session/connection contexts."""

import asyncio
import gc
import sys
import threading
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, ClassVar, Literal, assert_type, cast

import msgspec
import pytest

from tests._support import enter_context, settle
from tests._support.sql import (
    RecordingAsyncNativeDriver,
    RecordingSyncNativeDriver,
    SampleAsyncAdapter,
    SampleSyncAdapter,
    TrackingStream,
)
from vertebra.db import ARROW_SHM_THRESHOLD_ROWS
from vertebra.db.adapters.duckdb import (
    AsyncDuckDBDriver,
    DuckDBConfig,
)
from vertebra.db.adapters.mssql import AsyncMSSQLDriver, SyncMSSQLDriver
from vertebra.db.adapters.mssql.config import MSSQLConfig
from vertebra.db.adapters.mysql import AsyncMySQLDriver, SyncMySQLDriver
from vertebra.db.adapters.mysql.config import MySQLConfig
from vertebra.db.adapters.oracle import (
    OracleConfig,
)
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver
from vertebra.db.adapters.postgres.config import PostgreSQLConfig
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver
from vertebra.db.adapters.sqlite.config import SQLiteConfig
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.sqlspec.adapters import DuckDBAsyncConfig, DuckDBSyncConfig
from vertebra.extensions.sqlspec.adapters.bigquery.config import (
    BigQueryAsyncConnectionContext,
    BigQueryAsyncSessionContext,
    BigQuerySyncConnectionContext,
    BigQuerySyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.databricks.config import (
    DatabricksAsyncSessionContext,
    DatabricksSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.datafusion.config import (
    DataFusionAsyncSessionContext,
    DataFusionSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.db2.config import (
    DB2AsyncSessionContext,
    DB2SyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.duckdb.config import (
    DuckDBAsyncConnectionContext,
    DuckDBAsyncSessionContext,
    DuckDBSyncConnectionContext,
    DuckDBSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.mssql import (
    MSSQLAsyncConfig,
    MSSQLAsyncConnectionContext,
    MSSQLAsyncSessionContext,
    MSSQLSyncConfig,
    MSSQLSyncConnectionContext,
    MSSQLSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.mssql.driver import MSSQLAsyncDriver, MSSQLSyncDriver
from vertebra.extensions.sqlspec.adapters.mysql import (
    MySQLAsyncConfig,
    MySQLAsyncConnectionContext,
    MySQLAsyncSessionContext,
    MySQLSyncConfig,
    MySQLSyncConnectionContext,
    MySQLSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.mysql.driver import MySQLAsyncDriver, MySQLSyncDriver
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncConfig,
    OracleAsyncConnectionContext,
    OracleAsyncSessionContext,
    OracleSyncConfig,
    OracleSyncConnectionContext,
    OracleSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.postgres import (
    PostgresAsyncConfig,
    PostgresAsyncConnectionContext,
    PostgresAsyncSessionContext,
    PostgresSyncConfig,
    PostgresSyncConnectionContext,
    PostgresSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.spanner.config import (
    SpannerAsyncConnectionContext,
    SpannerSyncConnectionContext,
)
from vertebra.extensions.sqlspec.adapters.sqlite import (
    SQLiteAsyncConfig,
    SQLiteAsyncConnectionContext,
    SQLiteAsyncSessionContext,
    SQLiteSyncConfig,
    SQLiteSyncConnectionContext,
    SQLiteSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.sybase.config import (
    SybaseAsyncSessionContext,
    SybaseSyncSessionContext,
)
from vertebra.extensions.sqlspec.driver import AsyncAdapterConfig, InitializedConnections, SyncAdapterConfig
from vertebra.extensions.sqlspec.driver.config import (
    AdapterLifecycleMixin,
    _FallbackCompanionIndex,
    build_companion_index,
)
from vertebra.extensions.sqlspec.driver.contexts import (
    AdapterAsyncConnectionContext,
    AdapterAsyncSessionContext,
    AdapterSyncConnectionContext,
    AdapterSyncSessionContext,
)
from vertebra.typing import (
    ImproperConfigurationError,
    MissingDependencyError,
    module_available,
    reset_dependency_cache,
)


class TxRecordingSyncNative(RecordingSyncNativeDriver):
    """Sync native driver recording commit and rollback counts for SyncAdapterConfig tests."""

    def __init__(self, config: Any = None, *, broker: Any = None) -> None:
        super().__init__(config=config, broker=broker)
        self.rollbacks = 0
        self.commits = 0

    def commit(self) -> None:
        """Increment commit counter and commit."""
        self.commits += 1
        super().commit()

    def rollback(self) -> None:
        """Increment rollback counter and roll back."""
        self.rollbacks += 1
        super().rollback()


class TxRecordingAsyncNative(RecordingAsyncNativeDriver):
    """Async native driver recording commit and rollback counts for AsyncAdapterConfig tests."""

    def __init__(self, config: Any = None, *, broker: Any = None) -> None:
        super().__init__(config=config, broker=broker)
        self.rollbacks = 0
        self.commits = 0

    async def commit(self) -> None:
        """Increment commit counter and commit asynchronously."""
        self.commits += 1
        await super().commit()

    async def rollback(self) -> None:
        """Increment rollback counter and roll back asynchronously."""
        self.rollbacks += 1
        await super().rollback()


class ResettableSyncNative(TxRecordingSyncNative):
    """Sync native double tracking ``reset_session()`` calls."""

    def __init__(self, config: Any = None, *, broker: Any = None) -> None:
        super().__init__(config, broker=broker)
        self.reset_calls = 0

    def reset_session(self) -> None:
        """Record a synchronous session reset."""
        self.reset_calls += 1


class ResettableAsyncNative(TxRecordingAsyncNative):
    """Async native double tracking async ``reset_session()`` calls."""

    def __init__(self, config: Any = None, *, broker: Any = None) -> None:
        super().__init__(config, broker=broker)
        self.reset_calls = 0

    async def reset_session(self) -> None:
        """Record an asynchronous session reset."""
        self.reset_calls += 1


class RollbackOnlySyncConn(TxRecordingSyncNative):
    """Sync native double exposing a non-None ``_client`` for rollback-only cleanup checks."""

    def __init__(self, *, client: Any = None) -> None:
        super().__init__()
        self._client = object() if client is None else client


class RollbackOnlyAsyncConn(TxRecordingAsyncNative):
    """Async native double exposing a non-None ``_client`` for rollback-only cleanup checks."""

    def __init__(self, *, client: Any = None) -> None:
        super().__init__()
        self._client = object() if client is None else client


class ExecuteOnlySyncConn:
    """Minimal sync connection double exposing only ``execute`` for SQL-fallback rollback tests."""

    def __init__(self, *, client: Any = None, closed: bool = False, in_transaction: bool = True) -> None:
        self._client = client
        self.closed = closed
        self.in_transaction = in_transaction
        self.executed: list[str] = []

    def execute(self, sql: str) -> None:
        """Record executed SQL text."""
        self.executed.append(sql)


class ExecuteOnlyAsyncConn:
    """Minimal async connection double exposing only ``execute`` for SQL-fallback rollback tests."""

    def __init__(self, *, client: Any = None, closed: bool = False, in_transaction: bool = True) -> None:
        self._client = client
        self.closed = closed
        self.in_transaction = in_transaction
        self.executed: list[str] = []

    async def execute(self, sql: str) -> None:
        """Record executed SQL text asynchronously."""
        self.executed.append(sql)


async def test_shared_pool_refcounted_close_defers_until_final_release(tmp_path: Any) -> None:
    """Shared-pool adapter close() holds native driver open until final refcount release."""
    sync_native = RecordingSyncNativeDriver()
    SyncAdapterConfig._retain_shared_native_driver(sync_native)
    SyncAdapterConfig._retain_shared_native_driver(sync_native)
    assert SyncAdapterConfig._shared_native_refcount(sync_native) == 2

    adapter_one = SampleSyncAdapter(sync_native, shared_pool=True)
    adapter_two = SampleSyncAdapter(sync_native, shared_pool=True)
    adapter_one.close()
    closed_after_first = sync_native.closed
    assert closed_after_first is False
    assert SyncAdapterConfig._shared_native_refcount(sync_native) == 1

    adapter_two.close()
    assert sync_native.closed is True
    assert SyncAdapterConfig._shared_native_refcount(sync_native) == 0

    cfg = SQLiteConfig(path=str(tmp_path / "shared_pool_test.db"))
    a1, owner1 = AsyncAdapterConfig._acquire_shared_native_driver(
        cfg,
        RecordingAsyncNativeDriver,
        share_pool=True,
        broker=DatabaseRegistry.default_broker(),
        is_async=True,
    )
    a2, owner2 = AsyncAdapterConfig._acquire_shared_native_driver(
        cfg,
        RecordingAsyncNativeDriver,
        share_pool=True,
        broker=DatabaseRegistry.default_broker(),
        is_async=True,
    )
    try:
        assert a1 is a2
        assert owner1 is True
        assert owner2 is True
        assert AsyncAdapterConfig._shared_native_refcount(a1) == 2

        await AsyncAdapterConfig._release_shared_native_driver_async(a1)
        a1_closed_before = a1._closed
        assert a1_closed_before is False
        assert AsyncAdapterConfig._shared_native_refcount(a1) == 1

        await AsyncAdapterConfig._release_shared_native_driver_async(a2)
        assert a1._closed is True
        assert AsyncAdapterConfig._shared_native_refcount(a1) == 0
    finally:
        with DatabaseRegistry.default()._lock:
            DatabaseRegistry.default()._shared_async_drivers.clear()
    assert SyncAdapterConfig._shared_native_refcount(sync_native) == 0


class _CustomBuildSyncConfig(SyncAdapterConfig[dict[str, Any], Any, Any, SampleSyncAdapter]):
    """SyncAdapterConfig subclass exercising build_connection_config hook."""

    dialect: ClassVar[str] = "sqlite"
    is_async: ClassVar[bool] = False
    connection_type: ClassVar[type[Any]] = TxRecordingSyncNative
    _config_cls: ClassVar[type[Any]] = dict
    _driver_cls: ClassVar[type[Any]] = TxRecordingSyncNative
    driver_type: ClassVar[type[Any]] = SampleSyncAdapter

    def build_connection_config(
        self,
        config: dict[str, Any] | str | None,
        connection_config: dict[str, Any] | None,
        kwargs: dict[str, Any],
    ) -> dict[str, Any]:
        merged = dict(connection_config or {})
        merged.update(kwargs)
        if isinstance(config, str):
            merged["resolved_dsn"] = config
        elif isinstance(config, Mapping):
            merged.update(config)
        merged["built_via_hook"] = True
        return merged


class _CustomBuildAsyncConfig(AsyncAdapterConfig[dict[str, Any], Any, Any, SampleAsyncAdapter]):
    """AsyncAdapterConfig subclass exercising build_connection_config and async provide_pool."""

    dialect: ClassVar[str] = "sqlite"
    is_async: ClassVar[bool] = True
    connection_type: ClassVar[type[Any]] = TxRecordingAsyncNative
    _config_cls: ClassVar[type[Any]] = dict
    _driver_cls: ClassVar[type[Any]] = TxRecordingAsyncNative
    driver_type: ClassVar[type[Any]] = SampleAsyncAdapter

    def build_connection_config(
        self,
        config: dict[str, Any] | str | None,
        connection_config: dict[str, Any] | None,
        kwargs: dict[str, Any],
    ) -> dict[str, Any]:
        merged = dict(connection_config or {})
        merged.update(kwargs)
        if isinstance(config, str):
            merged["resolved_dsn"] = config
        elif isinstance(config, Mapping):
            merged.update(config)
        merged["built_via_hook"] = True
        return merged


async def test_adapter_config_build_hook_derive_pool_session_rollback_and_async_pool() -> None:
    """Adapter configs invoke build_connection_config, derive dsn/url pools cleanly, roll back on error, and await provide_pool."""
    sync_cfg = _CustomBuildSyncConfig("sqlite:///custom.db", share_pool=False, pool_tag="primary")
    assert sync_cfg.driver_config["built_via_hook"] is True
    assert sync_cfg.driver_config["resolved_dsn"] == "sqlite:///custom.db"
    assert sync_cfg.driver_config["pool_tag"] == "primary"

    async_cfg = _CustomBuildAsyncConfig("sqlite:///async_custom.db", share_pool=False, pool_tag="replica")
    assert async_cfg.driver_config["built_via_hook"] is True
    assert async_cfg.driver_config["resolved_dsn"] == "sqlite:///async_custom.db"
    assert async_cfg.driver_config["pool_tag"] == "replica"

    sync_pool = sync_cfg.provide_pool()
    assert isinstance(sync_pool, TxRecordingSyncNative)
    async_pool = await async_cfg.provide_pool()
    assert isinstance(async_pool, TxRecordingAsyncNative)

    with pytest.raises(RuntimeError, match="sync boom"), sync_cfg.provide_session() as sync_session:
        sync_session.begin()
        assert sync_session.connection.in_transaction is True
        raise RuntimeError("sync boom")
    assert sync_pool.in_transaction is False
    assert sync_pool.rollbacks == 1

    with pytest.raises(RuntimeError, match="async boom"):
        async with async_cfg.provide_session() as async_session:
            await async_session.begin()
            assert async_session.connection.in_transaction is True
            raise RuntimeError("async boom")
    assert async_pool.in_transaction is False
    assert async_pool.rollbacks == 1

    pg_sync = PostgresSyncConfig(
        url="postgresql://alice:secret@db.internal:5432/analytics",
        share_pool=False,
        max_size=12,
    )
    assert pg_sync.driver_config.max_size == 12
    assert "analytics" in pg_sync.driver_config.dsn
    pg_sync_derived = pg_sync.derive_pool(
        url="postgresql://alice:secret@replica.internal:5432/analytics_ro",
        max_size=24,
    )
    assert pg_sync_derived.driver_config.max_size == 24
    assert "replica.internal" in pg_sync_derived.driver_config.dsn
    assert pg_sync.driver_config.max_size == 12

    pg_async = PostgresAsyncConfig(
        dsn="postgresql://bob:pw@db.internal:5432/core",
        share_pool=False,
    )
    pg_async_derived = pg_async.derive_pool(max_size=16, application_name="worker-2")
    assert pg_async_derived.driver_config.max_size == 16
    assert pg_async_derived.driver_config.application_name == "worker-2"

    ora_sync = OracleSyncConfig(
        url="oracle://scott:tiger@ora.internal:1521/FREEPDB1",
        share_pool=False,
    )
    assert ora_sync.driver_config.host == "ora.internal"
    ora_sync_derived = ora_sync.derive_pool(
        url="oracle://scott:tiger@ora-ro.internal:1521/FREEPDB2",
    )
    assert ora_sync_derived.driver_config.host == "ora-ro.internal"
    assert ora_sync_derived.driver_config.service_name == "FREEPDB2"

    ora_async = OracleAsyncConfig(
        dsn="oracle://scott:tiger@ora.internal:1521/FREEPDB1",
        share_pool=False,
    )
    ora_async_derived = ora_async.derive_pool(module="batch-worker")
    assert ora_async_derived.driver_config.module == "batch-worker"


class _ResetSyncConfig(_CustomBuildSyncConfig):
    connection_type: ClassVar[type[Any]] = ResettableSyncNative
    _driver_cls: ClassVar[type[Any]] = ResettableSyncNative


class _ResetAsyncConfig(_CustomBuildAsyncConfig):
    connection_type: ClassVar[type[Any]] = ResettableAsyncNative
    _driver_cls: ClassVar[type[Any]] = ResettableAsyncNative


async def test_concurrent_provide_session_distinct_drivers_exit_cleanup_and_arg_forwarding() -> None:
    """Simultaneous sessions yield distinct drivers, close streams, reset on release, mark closed, and forward args."""
    sync_cfg = _ResetSyncConfig(
        "sqlite:///concurrent.db",
        share_pool=False,
        driver_features={"reset_session_on_release": True},
    )
    stream_sync = TrackingStream()
    with sync_cfg.provide_session() as d1, sync_cfg.provide_session() as d2:
        assert d1 is not d2
        d1._register_open_stream(stream_sync)
        d1.begin()
        assert d1.connection.in_transaction is True
    sync_conn = sync_cfg.connection_instance
    assert sync_conn is not None
    assert stream_sync.closed_errors == [False]
    assert d1.connection is not sync_conn
    assert d2.connection is not sync_conn
    assert sync_conn.in_transaction is False
    assert sync_conn.rollbacks == 1
    assert sync_conn.reset_calls == 2
    sync_cfg.close()

    async_cfg = _ResetAsyncConfig(
        "sqlite:///concurrent_async.db",
        share_pool=False,
        driver_features={"reset_session_on_release": True},
    )
    stream_async = TrackingStream()
    async with async_cfg.provide_session() as a1, async_cfg.provide_session() as a2:
        assert a1 is not a2
        a1._register_open_stream(stream_async)
        await a1.begin()
        assert a1.connection.in_transaction is True
    async_conn = async_cfg.connection_instance
    assert async_conn is not None
    assert stream_async.closed_errors == [False]
    assert a1.connection is not async_conn
    assert a2.connection is not async_conn
    assert async_conn.in_transaction is False
    assert async_conn.rollbacks == 1
    assert async_conn.reset_calls == 2
    await async_cfg.close()

    recorded: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []

    class _ArgSpySessionContext:
        def __init__(self, config: Any, *args: Any, **kwargs: Any) -> None:
            recorded.append(("session", args, {"config": config, **kwargs}))

        def __enter__(self) -> str:
            return "spy-driver"

        def __exit__(self, *_: Any) -> None:
            return None

    class _ArgSpyConnectionContext:
        def __init__(self, config: Any, *args: Any, **kwargs: Any) -> None:
            recorded.append(("connection", args, {"config": config, **kwargs}))

        def __enter__(self) -> str:
            return "spy-conn"

        def __exit__(self, *_: Any) -> None:
            return None

    class _ArgSpyConfig(_CustomBuildSyncConfig):
        _session_context_class: ClassVar[type[Any]] = _ArgSpySessionContext
        _connection_context_class: ClassVar[type[Any]] = _ArgSpyConnectionContext

    spy_cfg = _ArgSpyConfig("sqlite:///spy.db", share_pool=False)
    with spy_cfg.provide_session("read-only", timeout=15) as session_val:
        assert str(session_val) == "spy-driver"
    with spy_cfg.provide_connection("direct", isolation="SERIALIZABLE") as conn_val:
        assert conn_val == "spy-conn"

    assert recorded[0][0] == "session"
    assert recorded[0][1] == ("read-only",)
    assert recorded[0][2]["timeout"] == 15
    assert recorded[1][0] == "connection"
    assert recorded[1][1] == ("direct",)
    assert recorded[1][2]["isolation"] == "SERIALIZABLE"


async def test_replicas_route_read_sessions_and_connections_sync_and_async(mode: Literal["sync", "async"]) -> None:
    """SyncAdapterConfig and AsyncAdapterConfig configure replicas and route read sessions cleanly."""
    cfg_cls: Any = _CustomBuildSyncConfig if mode == "sync" else _CustomBuildAsyncConfig
    adapter_cls: type[Any] = SampleSyncAdapter if mode == "sync" else SampleAsyncAdapter
    primary_dsn = f"sqlite:///{mode}_primary.db"
    replica_dsn = f"sqlite:///{mode}_replica.db"
    cfg = cfg_cls(primary_dsn, share_pool=False, replicas=[replica_dsn])
    assert cfg.has_replicas is True
    assert cfg.is_replica is False
    replica = cfg.replica_groups["default"].specs[0].config
    assert replica.is_replica is True
    assert replica.driver_config["resolved_dsn"] == replica_dsn

    async with enter_context(mode, cfg.provide_replica_session()) as replica_driver:
        assert isinstance(replica_driver, adapter_cls)
        assert replica_driver.connection.config["resolved_dsn"] == replica_dsn
    async with enter_context(mode, cfg.provide_replica_connection()) as replica_conn:
        assert replica_conn.config["resolved_dsn"] == replica_dsn
    routing = cfg.provide_routing_session()
    await settle(mode, routing.select("SELECT 1"))
    await settle(mode, routing.execute("INSERT INTO items VALUES (1)"))
    assert replica.connection_instance is not None
    assert cfg.connection_instance is not None
    assert replica.connection_instance.calls[-1][0] == "execute"
    assert "SELECT 1" in replica.connection_instance.calls[-1][1]
    assert cfg.connection_instance.calls[-1][0] == "execute"
    assert "INSERT INTO items" in cfg.connection_instance.calls[-1][1]
    await settle(mode, cfg.close_pool())


@pytest.mark.parametrize(
    ("config_cls", "base_url", "replica_url", "native_cls"),
    [
        pytest.param(
            PostgresSyncConfig,
            "postgresql://user@primary.internal:5432/app",
            "postgresql://user@replica.internal:5432/app",
            PostgreSQLConfig,
            id="postgres-sync",
        ),
        pytest.param(
            PostgresAsyncConfig,
            "postgresql://user@primary.internal:5432/app",
            "postgresql://user@replica.internal:5432/app",
            PostgreSQLConfig,
            id="postgres-async",
        ),
        pytest.param(
            MySQLSyncConfig,
            "mysql://root@primary.internal:3306/app",
            "mysql://root@replica.internal:3306/app",
            MySQLConfig,
            id="mysql-sync",
        ),
        pytest.param(
            MySQLAsyncConfig,
            "mysql://root@primary.internal:3306/app",
            "mysql://root@replica.internal:3306/app",
            MySQLConfig,
            id="mysql-async",
        ),
        pytest.param(
            MSSQLSyncConfig,
            "mssql://sa@primary.internal:1433/app",
            "mssql://sa@replica.internal:1433/app",
            MSSQLConfig,
            id="mssql-sync",
        ),
        pytest.param(
            MSSQLAsyncConfig,
            "mssql://sa@primary.internal:1433/app",
            "mssql://sa@replica.internal:1433/app",
            MSSQLConfig,
            id="mssql-async",
        ),
    ],
)
def test_sqlspec_adapter_configs_forward_and_preserve_connector_retry_features(
    config_cls: type[Any],
    base_url: str,
    replica_url: str,
    native_cls: type[Any],
) -> None:
    """Verify connector_retry_* driver_features forward to driver_config, validate eagerly, and survive derive_pool."""
    cfg = config_cls(
        base_url,
        share_pool=False,
        cloud_sql_instance="my-proj:us-central1:my-db",
        driver_features={
            "connector_retry_count": 5,
            "connector_retry_delay": 0.25,
            "connector_retry_max_delay": 3.0,
        },
    )
    assert cfg.driver_config.connector_retry_count == 5
    assert cfg.driver_config.connector_retry_delay == 0.25
    assert cfg.driver_config.connector_retry_max_delay == 3.0
    dialer_cfg = cfg.driver_config.to_cloud_dialer_config()
    assert dialer_cfg is not None
    assert dialer_cfg.connector_retry_count == 5
    assert dialer_cfg.connector_retry_delay == 0.25
    assert dialer_cfg.connector_retry_max_delay == 3.0

    derived_same = cfg.derive_pool(url=replica_url)
    assert derived_same.driver_config.connector_retry_count == 5
    assert derived_same.driver_config.connector_retry_delay == 0.25
    assert derived_same.driver_config.connector_retry_max_delay == 3.0

    derived_override = cfg.derive_pool(
        url=replica_url,
        driver_features_overrides={"connector_retry_count": 1, "connector_retry_delay": 0.1},
    )
    assert derived_override.driver_config.connector_retry_count == 1
    assert derived_override.driver_config.connector_retry_delay == 0.1
    assert derived_override.driver_config.connector_retry_max_delay == 3.0

    seed_native = native_cls(
        dsn=base_url,
        connector_retry_count=2,
        connector_retry_delay=0.2,
        connector_retry_max_delay=20.0,
    )
    wrapped = config_cls(
        seed_native,
        share_pool=False,
        driver_features={"connector_retry_delay": 10.0},
    )
    assert wrapped.driver_config.connector_retry_count == 2
    assert wrapped.driver_config.connector_retry_delay == 10.0
    assert wrapped.driver_config.connector_retry_max_delay == 20.0

    conn_seeded = config_cls(
        connection_config={"dsn": base_url, "connector_retry_count": 2},
        share_pool=False,
    )
    overridden = conn_seeded.derive_pool(
        url=replica_url,
        driver_features_overrides={"connector_retry_count": 7},
    )
    assert overridden.driver_config.connector_retry_count == 7


@pytest.mark.parametrize(
    ("config_cls", "base_url"),
    [
        (PostgresSyncConfig, "postgresql://user@localhost:5432/app"),
        (PostgresAsyncConfig, "postgresql://user@localhost:5432/app"),
        (MySQLSyncConfig, "mysql://root@localhost:3306/app"),
        (MySQLAsyncConfig, "mysql://root@localhost:3306/app"),
        (MSSQLSyncConfig, "mssql://sa@127.0.0.1:1433/app"),
        (MSSQLAsyncConfig, "mssql://sa@127.0.0.1:1433/app"),
    ],
)
@pytest.mark.parametrize(
    ("bad_features", "match"),
    [
        ({"connector_retry_count": True}, "non-negative integer"),
        ({"connector_retry_count": -1}, "non-negative integer"),
        ({"connector_retry_delay": float("nan")}, "connector_retry_delay"),
        ({"connector_retry_max_delay": float("inf")}, "connector_retry_max_delay"),
        ({"connector_retry_delay": 2.0, "connector_retry_max_delay": 1.0}, "greater than or equal"),
    ],
)
def test_sqlspec_adapter_configs_reject_invalid_connector_retry_features(
    config_cls: type[Any],
    base_url: str,
    bad_features: dict[str, Any],
    match: str,
) -> None:
    """Verify invalid connector_retry_* driver_features raise ImproperConfigurationError eagerly."""
    with pytest.raises(ImproperConfigurationError, match=match):
        config_cls(base_url, share_pool=False, driver_features=bad_features)


async def test_adapter_config_create_connection_is_decoupled_from_provide_pool(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """`create_connection()` returns a fresh standalone driver without mutating `connection_instance` or `_SHARED_POOL_REFS`."""
    db_file = tmp_path / f"decoupled_{mode}.sqlite"
    cfg_cls: Any = SQLiteSyncConfig if mode == "sync" else SQLiteAsyncConfig
    cfg = cfg_cls(database=str(db_file), share_pool=True)
    conn_a = await settle(mode, cfg.create_connection())
    conn_b = await settle(mode, cfg.create_connection())
    try:
        assert conn_a is not conn_b
        assert cfg.connection_instance is None
        assert AdapterLifecycleMixin._shared_native_refcount(conn_a) == 0
        assert AdapterLifecycleMixin._shared_native_refcount(conn_b) == 0
    finally:
        await settle(mode, conn_a.close())
        await settle(mode, conn_b.close())


async def test_adapter_config_shared_pool_gc_finalizer_and_detach(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """GC finalizers release unclosed `share_pool=True` references and detach cleanly on explicit `close_pool()`."""
    db_file = tmp_path / f"gc_{mode}.sqlite"
    cfg_cls: Any = SQLiteSyncConfig if mode == "sync" else SQLiteAsyncConfig
    cfg_1: Any = cfg_cls(database=str(db_file), share_pool=True)
    cfg_2: Any = cfg_cls(database=str(db_file), share_pool=True)
    shared = await settle(mode, cfg_1.provide_pool())
    assert await settle(mode, cfg_2.provide_pool()) is shared
    assert AdapterLifecycleMixin._shared_native_refcount(shared) == 2

    del cfg_1
    gc.collect()
    if mode == "async":
        await asyncio.sleep(0)
    assert AdapterLifecycleMixin._shared_native_refcount(shared) == 1

    await settle(mode, cfg_2.close_pool())
    assert AdapterLifecycleMixin._shared_native_refcount(shared) == 0
    del cfg_2
    gc.collect()
    if mode == "async":
        await asyncio.sleep(0)
    assert AdapterLifecycleMixin._shared_native_refcount(shared) == 0


class _WeakReferenceableConn:
    """Connection double that supports weak references."""


class _SlottedConn:
    """Connection double that cannot be weakly referenced."""

    __slots__ = ()


def test_initialized_connections_forgets_collected_connections_and_keeps_unreferenceable_ones() -> None:
    """A collected connection leaves the tracker; one without weak-reference support stays until `clear()`."""
    tracker = InitializedConnections()
    live = _WeakReferenceableConn()
    slotted = _SlottedConn()
    collected = _WeakReferenceableConn()
    tracker.add(live)
    tracker.add(slotted)
    tracker.add(collected)
    assert [conn in tracker for conn in (live, slotted, collected)] == [True, True, True]

    del collected
    gc.collect()

    assert len(tracker) == 2
    assert _WeakReferenceableConn() not in tracker
    assert [conn in tracker for conn in (live, slotted)] == [True, True]

    tracker.clear()

    assert len(tracker) == 0
    assert live not in tracker


def test_custom_adapter_config_connection_without_begin_returns_none() -> None:
    """A custom `SyncAdapterConfig` whose `connection_type` omits `begin` leaves `begin()` as a no-op."""

    class _NoTxConnection:
        def __init__(self, config: Any = None, *, broker: Any = None) -> None:
            self.config = config
            self.broker = broker

    class _CustomNoTxConfig(SyncAdapterConfig[dict[str, Any], _NoTxConnection, _NoTxConnection, SampleSyncAdapter]):
        dialect: ClassVar[str] = "sqlite"
        is_async: ClassVar[bool] = False
        connection_type: ClassVar[type[Any]] = _NoTxConnection
        _config_cls: ClassVar[type[Any]] = dict
        _driver_cls: ClassVar[type[Any]] = _NoTxConnection
        driver_type: ClassVar[type[Any]] = SampleSyncAdapter

    cfg = _CustomNoTxConfig({}, share_pool=False)
    with cfg.provide_session() as drv:
        untyped_drv: Any = drv
        assert untyped_drv.begin() is None
        assert untyped_drv.commit() is None
        assert untyped_drv.rollback() is None


async def test_mysql_and_mssql_merged_cleanup_helpers_cover_rollback_fallback_reset_and_unopened() -> None:
    """Merged MySQL and MSSQL rollback/reset helpers preserve native rollback, SQL fallback, reset, and unopened skip."""
    mysql_sync_rb = RollbackOnlySyncConn()
    mysql_sync_rb.begin()
    mysql_sync_cfg = MySQLSyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=mysql_sync_rb,
    )
    with pytest.raises(RuntimeError, match="boom"), MySQLSyncConnectionContext(mysql_sync_cfg):
        raise RuntimeError("boom")
    assert mysql_sync_rb.rollbacks == 1

    mssql_sync_rb = RollbackOnlySyncConn()
    mssql_sync_rb.begin()
    mssql_sync_cfg = MSSQLSyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=mssql_sync_rb,
    )
    with pytest.raises(RuntimeError, match="boom"), MSSQLSyncConnectionContext(mssql_sync_cfg):
        raise RuntimeError("boom")
    assert mssql_sync_rb.rollbacks == 1

    mysql_async_rb = RollbackOnlyAsyncConn()
    await mysql_async_rb.begin()
    mysql_async_cfg = MySQLAsyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=mysql_async_rb,
    )
    with pytest.raises(RuntimeError, match="boom"):
        async with MySQLAsyncConnectionContext(mysql_async_cfg):
            raise RuntimeError("boom")
    assert mysql_async_rb.rollbacks == 1

    mssql_async_rb = RollbackOnlyAsyncConn()
    await mssql_async_rb.begin()
    mssql_async_cfg = MSSQLAsyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=mssql_async_rb,
    )
    with pytest.raises(RuntimeError, match="boom"):
        async with MSSQLAsyncConnectionContext(mssql_async_cfg):
            raise RuntimeError("boom")
    assert mssql_async_rb.rollbacks == 1

    mysql_exec_sync = ExecuteOnlySyncConn(client=object())
    mysql_exec_sync_cfg = MySQLSyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=mysql_exec_sync,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="fail"), MySQLSyncConnectionContext(mysql_exec_sync_cfg):
        raise ValueError("fail")
    assert mysql_exec_sync.executed == ["ROLLBACK", "RESET CONNECTION"]

    mssql_exec_sync = ExecuteOnlySyncConn(client=object())
    mssql_exec_sync_cfg = MSSQLSyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=mssql_exec_sync,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="fail"), MSSQLSyncConnectionContext(mssql_exec_sync_cfg):
        raise ValueError("fail")
    assert mssql_exec_sync.executed == ["ROLLBACK TRANSACTION", "EXEC sp_reset_connection"]

    mysql_exec_async = ExecuteOnlyAsyncConn(client=object())
    mysql_exec_async_cfg = MySQLAsyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=mysql_exec_async,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="fail"):
        async with MySQLAsyncConnectionContext(mysql_exec_async_cfg):
            raise ValueError("fail")
    assert mysql_exec_async.executed == ["ROLLBACK", "RESET CONNECTION"]

    mssql_exec_async = ExecuteOnlyAsyncConn(client=object())
    mssql_exec_async_cfg = MSSQLAsyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=mssql_exec_async,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="fail"):
        async with MSSQLAsyncConnectionContext(mssql_exec_async_cfg):
            raise ValueError("fail")
    assert mssql_exec_async.executed == ["ROLLBACK TRANSACTION", "EXEC sp_reset_connection"]

    mysql_unopened_sync = ExecuteOnlySyncConn(client=None)
    mysql_unopened_cfg = MySQLSyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=mysql_unopened_sync,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="unopened"), MySQLSyncConnectionContext(mysql_unopened_cfg):
        raise ValueError("unopened")
    assert mysql_unopened_sync.executed == []

    mssql_closed_sync = ExecuteOnlySyncConn(client=object(), closed=True)
    mssql_closed_cfg = MSSQLSyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=mssql_closed_sync,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="closed"), MSSQLSyncConnectionContext(mssql_closed_cfg):
        raise ValueError("closed")
    assert mssql_closed_sync.executed == []

    mysql_unopened_async = ExecuteOnlyAsyncConn(client=None)
    mysql_unopened_async_cfg = MySQLAsyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=mysql_unopened_async,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="unopened"):
        async with MySQLAsyncConnectionContext(mysql_unopened_async_cfg):
            raise ValueError("unopened")
    assert mysql_unopened_async.executed == []

    mssql_closed_async = ExecuteOnlyAsyncConn(client=object(), closed=True)
    mssql_closed_async_cfg = MSSQLAsyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=mssql_closed_async,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="closed"):
        async with MSSQLAsyncConnectionContext(mssql_closed_async_cfg):
            raise ValueError("closed")
    assert mssql_closed_async.executed == []


async def test_generic_connection_and_session_contexts_infer_concrete_types_without_boilerplate() -> None:
    """Generic context bases infer concrete driver types while subclasses define no pass-through init or enter."""
    context_subclasses: tuple[type[Any], ...] = (
        BigQuerySyncConnectionContext,
        BigQueryAsyncConnectionContext,
        BigQuerySyncSessionContext,
        BigQueryAsyncSessionContext,
        DuckDBSyncConnectionContext,
        DuckDBAsyncConnectionContext,
        DuckDBSyncSessionContext,
        DuckDBAsyncSessionContext,
        MSSQLSyncConnectionContext,
        MSSQLAsyncConnectionContext,
        MSSQLSyncSessionContext,
        MSSQLAsyncSessionContext,
        MySQLSyncConnectionContext,
        MySQLAsyncConnectionContext,
        MySQLSyncSessionContext,
        MySQLAsyncSessionContext,
        OracleSyncConnectionContext,
        OracleAsyncConnectionContext,
        OracleSyncSessionContext,
        OracleAsyncSessionContext,
        PostgresSyncConnectionContext,
        PostgresAsyncConnectionContext,
        PostgresSyncSessionContext,
        PostgresAsyncSessionContext,
        SpannerSyncConnectionContext,
        SpannerAsyncConnectionContext,
        SQLiteSyncConnectionContext,
        SQLiteAsyncConnectionContext,
        SQLiteSyncSessionContext,
        SQLiteAsyncSessionContext,
    )
    for cls in context_subclasses:
        assert "__init__" not in cls.__dict__
        assert "__enter__" not in cls.__dict__
        assert "__aenter__" not in cls.__dict__

    sync_mysql = SyncMySQLDriver(MySQLConfig(dsn="mysql://user:pw@127.0.0.1:3306/appdb"))
    mysql_sync_cfg = MySQLSyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=sync_mysql,
    )
    with MySQLSyncConnectionContext(mysql_sync_cfg) as entered_mysql_conn:
        assert_type(entered_mysql_conn, SyncMySQLDriver)
        assert entered_mysql_conn is sync_mysql
    with MySQLSyncSessionContext(mysql_sync_cfg) as entered_mysql_session:
        assert_type(entered_mysql_session, MySQLSyncDriver)
        assert isinstance(entered_mysql_session, MySQLSyncDriver)

    async_mysql = AsyncMySQLDriver(MySQLConfig(dsn="mysql://user:pw@127.0.0.1:3306/appdb"))
    mysql_async_cfg = MySQLAsyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=async_mysql,
    )
    async with MySQLAsyncConnectionContext(mysql_async_cfg) as entered_async_mysql_conn:
        assert_type(entered_async_mysql_conn, AsyncMySQLDriver)
        assert entered_async_mysql_conn is async_mysql
    async with MySQLAsyncSessionContext(mysql_async_cfg) as entered_async_mysql_session:
        assert_type(entered_async_mysql_session, MySQLAsyncDriver)
        assert isinstance(entered_async_mysql_session, MySQLAsyncDriver)

    sync_mssql = SyncMSSQLDriver(
        MSSQLConfig(dsn="mssql://sa:pw@127.0.0.1:1433/appdb"),
        client=cast("Any", RecordingSyncNativeDriver()),
    )
    mssql_sync_cfg = MSSQLSyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=sync_mssql,
    )
    with MSSQLSyncConnectionContext(mssql_sync_cfg) as entered_mssql_conn:
        assert_type(entered_mssql_conn, SyncMSSQLDriver)
        assert entered_mssql_conn is sync_mssql
    with MSSQLSyncSessionContext(mssql_sync_cfg) as entered_mssql_session:
        assert_type(entered_mssql_session, MSSQLSyncDriver)
        assert isinstance(entered_mssql_session, MSSQLSyncDriver)

    async_mssql = AsyncMSSQLDriver(
        MSSQLConfig(dsn="mssql://sa:pw@127.0.0.1:1433/appdb"),
        client=cast("Any", RecordingAsyncNativeDriver()),
    )
    mssql_async_cfg = MSSQLAsyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=async_mssql,
    )
    async with MSSQLAsyncConnectionContext(mssql_async_cfg) as entered_async_mssql_conn:
        assert_type(entered_async_mssql_conn, AsyncMSSQLDriver)
        assert entered_async_mssql_conn is async_mssql
    async with MSSQLAsyncSessionContext(mssql_async_cfg) as entered_async_mssql_session:
        assert_type(entered_async_mssql_session, MSSQLAsyncDriver)
        assert isinstance(entered_async_mssql_session, MSSQLAsyncDriver)


async def test_sqlite_and_adapter_contexts_surface_rollback_reset_and_release_failures() -> None:
    """SQLite and base adapter contexts surface rollback, reset, and release failures with engine labels."""

    class _SyncConnDouble:
        def __init__(self, *, fail_rollback: bool = False, fail_reset: bool = False) -> None:
            self.in_transaction = True
            self._fail_rollback = fail_rollback
            self._fail_reset = fail_reset
            self.rollbacks = 0
            self.resets = 0

        def rollback(self) -> None:
            self.rollbacks += 1
            if self._fail_rollback:
                raise RuntimeError("sync rollback failed")
            self.in_transaction = False

        def reset_session(self) -> None:
            self.resets += 1
            if self._fail_reset:
                raise RuntimeError("sync reset failed")

    class _AsyncConnDouble:
        def __init__(self, *, fail_rollback: bool = False, fail_reset: bool = False) -> None:
            self.in_transaction = True
            self._fail_rollback = fail_rollback
            self._fail_reset = fail_reset
            self.rollbacks = 0
            self.resets = 0

        async def rollback(self) -> None:
            self.rollbacks += 1
            if self._fail_rollback:
                raise RuntimeError("async rollback failed")
            self.in_transaction = False

        async def reset_session(self) -> None:
            self.resets += 1
            if self._fail_reset:
                raise RuntimeError("async reset failed")

    class _SyncPoolDouble:
        def __init__(self, conn: _SyncConnDouble, *, fail_release: bool = False) -> None:
            self._conn = conn
            self._fail_release = fail_release
            self.released = 0

        def acquire(self) -> _SyncConnDouble:
            return self._conn

        def release(self, conn: _SyncConnDouble) -> None:
            _ = conn
            self.released += 1
            if self._fail_release:
                raise RuntimeError("sync pool release failed")

    class _AsyncPoolDouble:
        def __init__(self, conn: _AsyncConnDouble, *, fail_release: bool = False) -> None:
            self._conn = conn
            self._fail_release = fail_release
            self.released = 0

        async def acquire(self) -> _AsyncConnDouble:
            return self._conn

        async def release(self, conn: _AsyncConnDouble) -> None:
            _ = conn
            self.released += 1
            if self._fail_release:
                raise RuntimeError("async pool release failed")

    class _MinimalSyncConfig:
        def __init__(self, pool: Any, *, reset_on_release: bool = True) -> None:
            self._pool = pool
            self.connection_instance = None
            self.share_pool = False
            self.driver_features = {"reset_session_on_release": reset_on_release}

        def _resolve_pool_dispatch_mode(self, _pool: Any) -> int:
            return 3

        def _create_tenant_lease(self) -> None:
            return None

        def provide_pool(self) -> Any:
            return self._pool

    class _MinimalAsyncConfig:
        def __init__(self, pool: Any, *, reset_on_release: bool = True) -> None:
            self._pool = pool
            self.connection_instance = None
            self.share_pool = False
            self.driver_features = {"reset_session_on_release": reset_on_release}

        def _resolve_pool_dispatch_mode(self, _pool: Any) -> int:
            return 3

        def _create_tenant_lease(self) -> None:
            return None

        async def provide_pool(self) -> Any:
            return self._pool

    def _sqlite_sync_cfg(conn: Any) -> SQLiteSyncConfig:
        cfg = SQLiteSyncConfig(
            connection_config={"database": ":memory:"},
            share_pool=False,
            driver_features={"reset_session_on_release": True},
        )
        cfg.connection_instance = conn
        return cfg

    def _sqlite_async_cfg(conn: Any) -> SQLiteAsyncConfig:
        cfg = SQLiteAsyncConfig(
            connection_config={"database": ":memory:"},
            share_pool=False,
            driver_features={"reset_session_on_release": True},
        )
        cfg.connection_instance = conn
        return cfg

    sqlite_clean_sync = _SyncConnDouble(fail_rollback=False)
    with SQLiteSyncConnectionContext(_sqlite_sync_cfg(sqlite_clean_sync)) as conn:
        assert cast("Any", conn) is sqlite_clean_sync
    assert sqlite_clean_sync.rollbacks == 1
    assert sqlite_clean_sync.resets == 1

    sqlite_fail_sync = _SyncConnDouble(fail_rollback=True)
    with (
        pytest.raises(RuntimeError, match="sync rollback failed") as sync_rb_exc,
        SQLiteSyncConnectionContext(_sqlite_sync_cfg(sqlite_fail_sync)),
    ):
        pass
    assert any("SQLite connection rollback failed" in note for note in (sync_rb_exc.value.__notes__ or []))

    sqlite_both_sync = _SyncConnDouble(fail_rollback=True)
    with (
        pytest.raises(ValueError, match="sqlite body boom") as sync_both_exc,
        SQLiteSyncConnectionContext(_sqlite_sync_cfg(sqlite_both_sync)),
    ):
        raise ValueError("sqlite body boom")
    assert any(
        "SQLite connection rollback failed" in note and "sync rollback failed" in note
        for note in (sync_both_exc.value.__notes__ or [])
    )

    sqlite_clean_async = _AsyncConnDouble(fail_rollback=False)
    async with SQLiteAsyncConnectionContext(_sqlite_async_cfg(sqlite_clean_async)) as aconn:
        assert cast("Any", aconn) is sqlite_clean_async
    assert sqlite_clean_async.rollbacks == 1
    assert sqlite_clean_async.resets == 1

    sqlite_fail_async = _AsyncConnDouble(fail_rollback=True)
    with pytest.raises(RuntimeError, match="async rollback failed") as async_rb_exc:
        async with SQLiteAsyncConnectionContext(_sqlite_async_cfg(sqlite_fail_async)):
            pass
    assert any("SQLite async connection rollback failed" in note for note in (async_rb_exc.value.__notes__ or []))

    sqlite_both_async = _AsyncConnDouble(fail_rollback=True)
    with pytest.raises(ValueError, match="async sqlite body boom") as async_both_exc:
        async with SQLiteAsyncConnectionContext(_sqlite_async_cfg(sqlite_both_async)):
            raise ValueError("async sqlite body boom")
    assert any(
        "SQLite async connection rollback failed" in note and "async rollback failed" in note
        for note in (async_both_exc.value.__notes__ or [])
    )

    sync_pool = _SyncPoolDouble(_SyncConnDouble(fail_reset=True), fail_release=True)
    with (
        pytest.raises(RuntimeError, match="sync reset failed") as sync_reset_exc,
        AdapterSyncConnectionContext(_MinimalSyncConfig(sync_pool)),
    ):
        pass
    sync_reset_notes = sync_reset_exc.value.__notes__ or []
    assert any("Adapter session reset failed" in note for note in sync_reset_notes)
    assert any("Adapter pool connection release failed" in note for note in sync_reset_notes)
    assert sync_pool.released == 1

    async_pool = _AsyncPoolDouble(_AsyncConnDouble(fail_reset=True), fail_release=True)
    with pytest.raises(RuntimeError, match="async reset failed") as async_reset_exc:
        async with AdapterAsyncConnectionContext(_MinimalAsyncConfig(async_pool)):
            pass
    async_reset_notes = async_reset_exc.value.__notes__ or []
    assert any("Adapter async session reset failed" in note for note in async_reset_notes)
    assert any("Adapter async pool connection release failed" in note for note in async_reset_notes)
    assert async_pool.released == 1


_DUCKDB_SKIP_REASON = "vertebra.db.adapters.duckdb._native native extension is not built"


@pytest.mark.parametrize(
    ("sync_cfg_cls", "async_cfg_cls", "async_drv_cls"),
    [
        (PostgresSyncConfig, PostgresAsyncConfig, AsyncPostgreSQLDriver),
        (MySQLSyncConfig, MySQLAsyncConfig, AsyncMySQLDriver),
        (SQLiteSyncConfig, SQLiteAsyncConfig, AsyncSQLiteDriver),
        (MSSQLSyncConfig, MSSQLAsyncConfig, AsyncMSSQLDriver),
        pytest.param(
            DuckDBSyncConfig,
            DuckDBAsyncConfig,
            AsyncDuckDBDriver,
            marks=pytest.mark.skipif(
                not module_available("vertebra.db.adapters.duckdb._native"), reason=_DUCKDB_SKIP_REASON
            ),
        ),
    ],
)
async def test_sqlspec_adapter_config_flags_and_async_driver_close(
    sync_cfg_cls: type[Any],
    async_cfg_cls: type[Any],
    async_drv_cls: type[Any],
) -> None:
    """Verify Sync and Async SQLSpec adapter flags and async driver teardown."""
    scfg = sync_cfg_cls()
    assert scfg.is_async is False
    assert scfg.arrow_threshold_rows == ARROW_SHM_THRESHOLD_ROWS
    acfg = async_cfg_cls()
    assert acfg.is_async is True
    async_drv = async_drv_cls()
    await async_drv.close()


async def test_sqlspec_adapters_and_async_drivers() -> None:
    """Verify DatabaseRegistry resolution and SQLite/DuckDB SQLSpec session round trips."""
    reg = DatabaseRegistry()
    assert isinstance(reg.parse_url("postgres://localhost/db"), PostgreSQLConfig)
    assert isinstance(reg.parse_url("mysql://localhost/db"), MySQLConfig)
    assert isinstance(reg.parse_url("sqlite:///:memory:"), SQLiteConfig)
    assert isinstance(reg.parse_url("oracle://localhost:1521/FREEPDB1"), OracleConfig)
    assert isinstance(reg.parse_url("mssql://localhost:1433/master"), MSSQLConfig)
    assert isinstance(reg.parse_url("duckdb:///:memory:"), DuckDBConfig)

    sqlite_sync = SQLiteSyncConfig(path=":memory:")
    with sqlite_sync.provide_session() as session:
        session.execute("CREATE TABLE t_sync (k INTEGER PRIMARY KEY, v TEXT)")
        session.execute("INSERT INTO t_sync (k, v) VALUES (?, ?)", (1, "one"))
        assert session.select_one("SELECT k, v FROM t_sync WHERE k = ?", (1,)) == {"k": 1, "v": "one"}
        assert session.select_value("SELECT v FROM t_sync WHERE k = ?", (1,)) == "one"
    sqlite_sync.close()

    pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
    duck_async = DuckDBAsyncConfig(path=":memory:")
    async with duck_async.provide_session() as asession:
        await asession.execute("CREATE TABLE t_async (k INTEGER, v TEXT)")
        await asession.execute("INSERT INTO t_async VALUES (42, 'answer')")
        assert await asession.select_value("SELECT v FROM t_async WHERE k = 42") == "answer"
        arrow_res = await asession.select_to_arrow("SELECT k, v FROM t_async", threshold_rows=1)
        assert arrow_res.data.to_pylist() == [{"k": 42, "v": "answer"}]
    await duck_async.close()


@pytest.mark.parametrize("engine", ["oracle", "mssql"])
async def test_enterprise_async_sqlspec_session_raises_missing_dependency(
    engine: Literal["oracle", "mssql"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Oracle and MSSQL async SQLSpec configs raise MissingDependencyError when the native module is absent."""
    module_name, extra, async_config_cls = {
        "oracle": ("vertebra.db.adapters.oracle._native", "oracle", OracleAsyncConfig),
        "mssql": ("vertebra.db.adapters.mssql._native", "mssql", MSSQLAsyncConfig),
    }[engine]
    monkeypatch.setitem(sys.modules, module_name, None)
    reset_dependency_cache(module_name)
    try:
        cfg: Any = async_config_cls()
        assert cfg.is_async is True
        with pytest.raises(MissingDependencyError, match=rf"vertebra-core\[{extra}\]"):
            async with cfg.provide_session():
                pass
    finally:
        reset_dependency_cache(module_name)


async def test_connection_context_tenant_lease_acquire_release_and_errors(mode: Literal["sync", "async"]) -> None:
    """Connection contexts acquire/release tenant leases and surface acquire/release errors."""
    events: list[str] = []

    class _TenantLease:
        def __init__(self, *, fail_acquire: bool = False, fail_release: bool = False) -> None:
            self._fail_acquire = fail_acquire
            self._fail_release = fail_release

        def acquire(self) -> Any:
            events.append("acquire")
            if self._fail_acquire:
                raise RuntimeError("lease acquire failed")
            if mode == "async":

                async def _acq() -> object:
                    return object()

                return _acq()
            return object()

        def release(self, **kwargs: Any) -> Any:
            events.append(f"release:{kwargs['exc_type'] is not None}")
            if self._fail_release:
                if mode == "async":

                    async def _fail() -> None:
                        raise RuntimeError("lease release failed")

                    return _fail()
                raise RuntimeError("lease release failed")
            if mode == "async":

                async def _ok() -> None:
                    return None

                return _ok()
            return None

    class _LeaseConfig:
        connection_instance: Any = None
        share_pool: bool = False
        driver_features: dict[str, Any] = {}

        def __init__(self, lease: _TenantLease) -> None:
            self._lease = lease
            self._initialized_conns = InitializedConnections()

        def _create_tenant_lease(self) -> _TenantLease:
            return self._lease

    ctx_cls: Any = AdapterSyncConnectionContext if mode == "sync" else AdapterAsyncConnectionContext

    ok_ctx = ctx_cls(_LeaseConfig(_TenantLease()))
    async with enter_context(mode, ok_ctx) as conn:
        assert conn is not None
    assert events == ["acquire", "release:False"]

    fail_acq_ctx = ctx_cls(_LeaseConfig(_TenantLease(fail_acquire=True)))
    with pytest.raises(RuntimeError, match="lease acquire failed"):
        async with enter_context(mode, fail_acq_ctx):
            pass
    assert fail_acq_ctx._tenant_lease is None

    fail_rel_ctx = ctx_cls(_LeaseConfig(_TenantLease(fail_release=True)))
    with pytest.raises(RuntimeError, match="lease release failed"):
        async with enter_context(mode, fail_rel_ctx):
            pass


async def test_connection_context_pool_lease_and_exit_error(mode: Literal["sync", "async"]) -> None:
    """Connection contexts support pools exposing lease() and propagate context exit failures."""
    released: list[bool] = []

    class _LeaseCM:
        def __init__(self, *, fail_exit: bool = False) -> None:
            self._fail_exit = fail_exit

        def __enter__(self) -> str:
            return "leased-conn"

        def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            released.append(exc_type is not None)
            if self._fail_exit:
                raise RuntimeError("ctx exit failed")

        async def __aenter__(self) -> str:
            return "leased-conn"

        async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            released.append(exc_type is not None)
            if self._fail_exit:
                raise RuntimeError("ctx exit failed")

    class _LeasePool:
        def __init__(self, *, fail_exit: bool = False) -> None:
            self._fail_exit = fail_exit

        def lease(self) -> _LeaseCM:
            return _LeaseCM(fail_exit=self._fail_exit)

    class _PoolConfig:
        connection_instance: Any = None
        share_pool: bool = True
        driver_features: dict[str, Any] = {}

        def __init__(self, pool: _LeasePool) -> None:
            self._pool = pool
            self._initialized_conns = InitializedConnections()

        def _resolve_pool_dispatch_mode(self, _pool: Any) -> int:
            return 2

        def _create_tenant_lease(self) -> None:
            return None

        def provide_pool(self) -> Any:
            if mode == "async":

                async def _provide() -> _LeasePool:
                    return self._pool

                return _provide()
            return self._pool

    ctx_cls: Any = AdapterSyncConnectionContext if mode == "sync" else AdapterAsyncConnectionContext

    async with enter_context(mode, ctx_cls(_PoolConfig(_LeasePool()))) as conn:
        assert conn == "leased-conn"
    assert released == [False]

    with pytest.raises(RuntimeError, match="ctx exit failed"):
        async with enter_context(mode, ctx_cls(_PoolConfig(_LeasePool(fail_exit=True)))):
            pass


async def test_connection_context_on_acquire_replacement_and_callable_in_transaction(
    mode: Literal["sync", "async"],
) -> None:
    """on_connection_create can replace the connection and callable in_transaction triggers rollback."""
    rolled_back: list[bool] = []

    class _CallableTxConn:
        def in_transaction(self) -> bool:
            return True

        def rollback(self) -> Any:
            rolled_back.append(True)
            if mode == "async":

                async def _rb() -> None:
                    return None

                return _rb()
            return None

    replacement = _CallableTxConn()

    def _sync_hook(_conn: Any) -> _CallableTxConn:
        return replacement

    async def _async_hook(_conn: Any) -> _CallableTxConn:
        return replacement

    class _HookConfig:
        connection_instance: Any = None
        share_pool: bool = False

        def __init__(self) -> None:
            self.driver_features: dict[str, Any] = {
                "on_connection_create": _sync_hook if mode == "sync" else _async_hook
            }
            self._initialized_conns = InitializedConnections()

        def _resolve_pool_dispatch_mode(self, _pool: Any) -> int:
            return 4

        def _create_tenant_lease(self) -> None:
            return None

        def provide_pool(self) -> Any:
            raw = object()
            if mode == "async":

                async def _provide() -> object:
                    return raw

                return _provide()
            return raw

    ctx_cls: Any = AdapterSyncConnectionContext if mode == "sync" else AdapterAsyncConnectionContext
    with pytest.raises(ValueError, match="body boom"):
        async with enter_context(mode, ctx_cls(_HookConfig())) as conn:
            assert conn is replacement
            raise ValueError("body boom")
    assert rolled_back == [True]


async def test_connection_context_enter_failure_cleanup_unshared_and_close_errors(
    mode: Literal["sync", "async"],
) -> None:
    """Enter failure closes unshared connections, clears connection_instance, and attaches cleanup notes."""
    closed: list[str] = []

    class _UnsharedConn:
        in_transaction: bool = True

        def __init__(self, *, fail_rollback: bool = False, fail_close: bool = False) -> None:
            self._fail_rollback = fail_rollback
            self._fail_close = fail_close

        def rollback(self) -> Any:
            if self._fail_rollback:
                if mode == "async":

                    async def _rb_fail() -> None:
                        raise RuntimeError("rollback boom")

                    return _rb_fail()
                raise RuntimeError("rollback boom")
            if mode == "async":

                async def _rb_ok() -> None:
                    return None

                return _rb_ok()
            return None

        def close(self) -> Any:
            closed.append("closed")
            if self._fail_close:
                if mode == "async":

                    async def _close_fail() -> None:
                        raise RuntimeError("close boom")

                    return _close_fail()
                raise RuntimeError("close boom")
            if mode == "async":

                async def _close_ok() -> None:
                    return None

                return _close_ok()
            return None

    def _failing_hook(_conn: Any) -> Any:
        raise ValueError("hook boom")

    class _UnsharedConfig:
        share_pool: bool = False

        def __init__(self, conn: _UnsharedConn) -> None:
            self._conn = conn
            self.connection_instance: Any = None
            self.driver_features: dict[str, Any] = {"on_connection_create": _failing_hook}
            self._initialized_conns = InitializedConnections()

        def _resolve_pool_dispatch_mode(self, _pool: Any) -> int:
            return 4

        def _create_tenant_lease(self) -> None:
            return None

        def provide_pool(self) -> Any:
            self.connection_instance = self._conn
            if mode == "async":

                async def _provide() -> _UnsharedConn:
                    return self._conn

                return _provide()
            return self._conn

    ctx_cls: Any = AdapterSyncConnectionContext if mode == "sync" else AdapterAsyncConnectionContext

    cfg_ok = _UnsharedConfig(_UnsharedConn())
    with pytest.raises(ValueError, match="hook boom"):
        async with enter_context(mode, ctx_cls(cfg_ok)):
            pass
    assert closed == ["closed"]
    assert cfg_ok.connection_instance is None

    cfg_err = _UnsharedConfig(_UnsharedConn(fail_rollback=True, fail_close=True))
    with pytest.raises(ValueError, match="hook boom") as exc_info:
        async with enter_context(mode, ctx_cls(cfg_err)):
            pass
    notes = getattr(exc_info.value, "__notes__", [])
    assert any("close failed" in note for note in notes)
    assert cfg_err.connection_instance is None


async def test_session_context_enter_cleanup_stream_close_and_conn_exit_errors(
    mode: Literal["sync", "async"],
) -> None:
    """Session contexts attach enter-cleanup notes and propagate stream-close and connection-exit errors."""

    class _FailingConnCtx:
        _tenant_lease: Any = None
        _conn_ctx: Any = None
        _acquired_pool: Any = None

        def __init__(self, config: Any, *args: Any, **kwargs: Any) -> None:
            self._config = config

        def __enter__(self) -> object:
            return object()

        def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            if self._config.fail_conn_exit:
                raise RuntimeError("conn exit boom")

        async def __aenter__(self) -> object:
            return object()

        async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            if self._config.fail_conn_exit:
                raise RuntimeError("conn exit boom")

    class _DummyDriver:
        in_transaction: bool = False

        def __init__(
            self,
            conn: Any,
            *,
            fail_streams: bool = False,
            fail_mark_closed: bool = False,
            **kwargs: Any,
        ) -> None:
            self.connection = conn
            self._fail_streams = fail_streams
            self._fail_mark_closed = fail_mark_closed
            self.closed = False

        def _close_open_streams(self, *, error: bool = False) -> Any:
            if self._fail_streams:
                if mode == "async":

                    async def _fail() -> None:
                        raise RuntimeError("stream close boom")

                    return _fail()
                raise RuntimeError("stream close boom")
            return None

        def _mark_closed(self) -> None:
            self.closed = True
            if self._fail_mark_closed:
                raise RuntimeError("mark closed boom")

    class _SessionConfig:
        statement_config: Any = None
        driver_features: dict[str, Any] = {}
        share_pool: bool = False
        _pool_is_shared: bool = False

        def __init__(
            self,
            *,
            fail_prepare: bool = False,
            fail_streams: bool = False,
            fail_conn_exit: bool = False,
            fail_mark_closed: bool = False,
        ) -> None:
            self.fail_prepare = fail_prepare
            self.fail_streams = fail_streams
            self.fail_conn_exit = fail_conn_exit
            self.fail_mark_closed = fail_mark_closed

        def driver_type(self, conn: Any, **kwargs: Any) -> _DummyDriver:
            return _DummyDriver(
                conn,
                fail_streams=self.fail_streams,
                fail_mark_closed=self.fail_mark_closed,
                **kwargs,
            )

        def _prepare_driver(self, driver: _DummyDriver) -> _DummyDriver:
            if self.fail_prepare:
                raise ValueError("prepare boom")
            return driver

    class _SyncTestSessionCtx(AdapterSyncSessionContext[Any]):
        _connection_context_type = cast("type[AdapterSyncConnectionContext[Any]]", _FailingConnCtx)

    class _AsyncTestSessionCtx(AdapterAsyncSessionContext[Any]):
        _connection_context_type = cast("type[AdapterAsyncConnectionContext[Any]]", _FailingConnCtx)

    session_ctx_cls: Any = _SyncTestSessionCtx if mode == "sync" else _AsyncTestSessionCtx

    with pytest.raises(ValueError, match="prepare boom") as exc_info:
        async with enter_context(
            mode,
            session_ctx_cls(_SessionConfig(fail_prepare=True, fail_conn_exit=True, fail_mark_closed=True)),
        ):
            pass
    assert any("enter cleanup failed" in note for note in getattr(exc_info.value, "__notes__", []))

    with pytest.raises(RuntimeError, match="stream close boom"):
        async with enter_context(mode, session_ctx_cls(_SessionConfig(fail_streams=True))):
            pass

    with pytest.raises(RuntimeError, match="conn exit boom"):
        async with enter_context(mode, session_ctx_cls(_SessionConfig(fail_conn_exit=True))):
            pass


def test_resolve_native_driver_config_url_broker_and_missing_cls() -> None:
    """_resolve_adapter_driver_config handles build_connection_config, from_url, dsn fallback, broker, and TypeError."""

    class _BrokerStruct(msgspec.Struct):
        dsn: str = ""
        pool_size: int = 4
        broker: str | None = None

        @classmethod
        def from_url(cls, url: str) -> "_BrokerStruct":
            return cls(dsn=f"parsed:{url}")

    class _DsnOnlyStruct(msgspec.Struct):
        dsn: str = ""
        broker: str | None = None

    class _BuildAdapter:
        _config_cls = _BrokerStruct

        @staticmethod
        def build_connection_config(url: str | None, _unused: Any, extra: dict[str, Any]) -> _BrokerStruct:
            return _BrokerStruct(dsn=url or str(extra.get("dsn", "")), **extra)

    resolved_url = AdapterLifecycleMixin._resolve_adapter_driver_config(
        _BuildAdapter(),
        "postgres://db/app",
        connection_config=None,
        broker="broker-a",
        kwargs={"pool_size": 8},
    )
    assert resolved_url == _BrokerStruct(dsn="postgres://db/app", pool_size=8, broker="broker-a")

    resolved_no_url = AdapterLifecycleMixin._resolve_adapter_driver_config(
        _BuildAdapter(),
        None,
        connection_config={"dsn": "postgres://db/other"},
        broker="broker-b",
        kwargs={},
    )
    assert resolved_no_url == _BrokerStruct(dsn="postgres://db/other", broker="broker-b")

    class _FromUrlAdapter:
        _config_cls = _BrokerStruct

    resolved_str = AdapterLifecycleMixin._resolve_adapter_driver_config(
        _FromUrlAdapter(),
        "sqlite:///tmp/a.db",
        connection_config=None,
        broker="broker-c",
        kwargs={},
    )
    assert resolved_str == _BrokerStruct(dsn="sqlite:///tmp/a.db", broker="broker-c")

    resolved_from_url = AdapterLifecycleMixin._resolve_adapter_driver_config(
        _FromUrlAdapter(),
        None,
        connection_config={"url": "postgres://host/db"},
        broker="broker-d",
        kwargs={"pool_size": 12},
    )
    assert resolved_from_url == _BrokerStruct(dsn="parsed:postgres://host/db", pool_size=12, broker="broker-d")

    class _DsnOnlyAdapter:
        _config_cls = _DsnOnlyStruct

    resolved_dsn = AdapterLifecycleMixin._resolve_adapter_driver_config(
        _DsnOnlyAdapter(),
        None,
        connection_config={"url": "postgres://host/dsn-only"},
        broker=None,
        kwargs={},
    )
    assert resolved_dsn == _DsnOnlyStruct(dsn="postgres://host/dsn-only")

    class _MissingConfigAdapter:
        pass

    with pytest.raises(TypeError, match="must define _config_cls or build_connection_config"):
        AdapterLifecycleMixin._resolve_adapter_driver_config(
            _MissingConfigAdapter(),
            None,
            connection_config=None,
            broker=None,
            kwargs={},
        )


def test_derive_adapter_pool_feature_overrides_broker_and_dsn_fallback() -> None:
    """_derive_adapter_pool merges driver_features_overrides, propagates broker, and preserves dsn/url on non-structs."""

    class _BrokerCfg(msgspec.Struct):
        dsn: str = "sqlite:///:memory:"
        broker: str | None = None

    class _StructAdapter:
        def __init__(
            self,
            driver_config: Any = None,
            *,
            connection_config: dict[str, Any] | None = None,
            bind_key: str = "default",
            broker: Any = None,
            share_pool: bool = False,
            arrow_threshold_rows: int = 1000,
            statement_config: Any = None,
            migration_config: Any = None,
            driver_features: dict[str, Any] | None = None,
            extension_config: dict[str, Any] | None = None,
            observability_config: Any = None,
            **extra: Any,
        ) -> None:
            self.driver_config = driver_config
            self.connection_config = dict(connection_config or {})
            self.bind_key = bind_key
            self.broker = broker
            self.share_pool = share_pool
            self.arrow_threshold_rows = arrow_threshold_rows
            self.statement_config = statement_config
            self.migration_config = migration_config
            self.driver_features = dict(driver_features or {})
            self.extension_config = dict(extension_config or {})
            self.observability_config = observability_config
            self.extra = extra

    base = _StructAdapter(_BrokerCfg(), driver_features={"existing": True})
    derived = AdapterLifecycleMixin._derive_adapter_pool(
        base,
        {
            "broker": "new-broker",
            "driver_features_overrides": {"added": 1},
        },
    )
    assert derived.driver_config == _BrokerCfg(dsn="sqlite:///:memory:", broker="new-broker")
    assert derived.driver_features == {"existing": True, "added": 1}

    class _DsnHolder:
        __struct_fields__ = ("dsn",)
        dsn = "postgres://fallback/db"

    class _UrlHolder:
        __struct_fields__ = ("url",)
        url = "https://fallback/db"

    derived_dsn = AdapterLifecycleMixin._derive_adapter_pool(_StructAdapter(_DsnHolder()), {})
    assert derived_dsn.extra["dsn"] == "postgres://fallback/db"

    derived_url = AdapterLifecycleMixin._derive_adapter_pool(_StructAdapter(_UrlHolder()), {})
    assert derived_url.extra["url"] == "https://fallback/db"


async def test_async_adapter_config_acquire_pool_sync_and_companion_index(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """AsyncAdapterConfig._acquire_pool_sync caches shared pools with finalizers and _build_companion_index falls back."""
    db_path = str(tmp_path / "shared_pool.db")
    cfg = SQLiteAsyncConfig(SQLiteConfig(db_path), share_pool=True)
    try:
        pool_a = cfg._acquire_pool_sync()
        pool_b = cfg._acquire_pool_sync()
        assert pool_a is pool_b
        assert cfg._pool_finalizer is not None
        cfg.connection_instance = None
        pool_c = cfg._acquire_pool_sync()
        assert pool_c is not None
        if pool_c is not pool_a:
            await pool_a.close()
    finally:
        await cfg.close_pool()

    monkeypatch.setitem(sys.modules, "sqlspec.extensions.litestar.store", None)
    idx = build_companion_index(name="idx_sessions", table="sessions", schema="public", ddl="CREATE INDEX ...")
    assert isinstance(idx, _FallbackCompanionIndex)
    assert idx.name == "idx_sessions"
    assert idx.table == "sessions"


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_fused_provide_session_and_custom_context_fallback(mode: Literal["sync", "async"]) -> None:
    """Base session contexts fuse acquisition; SQLite lifecycle-hook and custom __enter__ overrides fall back."""
    cfg_cls = SQLiteSyncConfig if mode == "sync" else SQLiteAsyncConfig
    base_session_cls: Any = AdapterSyncSessionContext if mode == "sync" else AdapterAsyncSessionContext
    cfg: Any = cfg_cls(path=":memory:", share_pool=False)
    try:
        sqlite_cm = cfg.provide_session()
        async with enter_context(mode, sqlite_cm) as session:
            assert sqlite_cm._fused is False
            assert sqlite_cm._conn_ctx is not None
            assert await settle(mode, session.select_value("SELECT 1")) == 1

        warm_cm = cfg.provide_session()
        async with enter_context(mode, warm_cm) as session:
            assert warm_cm._fused is True
            assert warm_cm._conn_ctx is None
            assert await settle(mode, session.select_value("SELECT 2")) == 2

        fused_cm = base_session_cls(cfg)
        async with enter_context(mode, fused_cm) as session:
            assert fused_cm._fused is True
            assert fused_cm._conn_ctx is None
            assert await settle(mode, session.select_value("SELECT 1")) == 1
    finally:
        await settle(mode, cfg.close())

    entered_custom = False
    if mode == "sync":

        class _CustomSyncConnCtx(AdapterSyncConnectionContext[Any]):
            def __enter__(self) -> Any:
                nonlocal entered_custom
                entered_custom = True
                return super().__enter__()

        class _CustomSyncSessionCtx(AdapterSyncSessionContext[Any]):
            _connection_context_type = _CustomSyncConnCtx

        custom_cfg: Any = SQLiteSyncConfig(path=":memory:", share_pool=False)
        custom_cm: Any = _CustomSyncSessionCtx(custom_cfg)
    else:

        class _CustomAsyncConnCtx(AdapterAsyncConnectionContext[Any]):
            async def __aenter__(self) -> Any:
                nonlocal entered_custom
                entered_custom = True
                return await super().__aenter__()

        class _CustomAsyncSessionCtx(AdapterAsyncSessionContext[Any]):
            _connection_context_type = _CustomAsyncConnCtx

        custom_cfg = SQLiteAsyncConfig(path=":memory:", share_pool=False)
        custom_cm = _CustomAsyncSessionCtx(custom_cfg)

    try:
        async with enter_context(mode, custom_cm) as session:
            assert custom_cm._fused is False
            assert custom_cm._conn_ctx is not None
            assert entered_custom is True
            assert await settle(mode, session.select_value("SELECT 2")) == 2
    finally:
        await settle(mode, custom_cfg.close())


def test_initialized_connections_lock_free_concurrent_and_recycled_ids() -> None:
    """InitializedConnections handles concurrent adds, recycled addresses, and re-entrant _discard."""

    class _WeakConn:
        pass

    tracker = InitializedConnections()
    conns = [_WeakConn() for _ in range(64)]

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(tracker.add, conns, timeout=5.0))

    assert len(tracker) == 64
    assert all(conn in tracker for conn in conns)

    ephemeral = _WeakConn()
    tracker.add(ephemeral)
    assert ephemeral in tracker
    del ephemeral
    gc.collect()
    assert len(tracker) == 64

    reentrant = _WeakConn()
    tracker.add(reentrant)
    key = id(reentrant)
    ref = tracker._entries[key]
    assert ref is not None
    discard_errors: list[BaseException] = []

    def _discard_under_lock() -> None:
        try:
            with tracker._lock:
                tracker._discard(key, ref)
        except (AssertionError, LookupError, RuntimeError, TypeError, ValueError) as exc:
            discard_errors.append(exc)

    discard_thread = threading.Thread(target=_discard_under_lock, daemon=True)
    discard_thread.start()
    discard_thread.join(timeout=5.0)
    assert not discard_thread.is_alive()
    assert discard_errors == []
    assert reentrant not in tracker
    assert len(tracker) == 64


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_connection_context_unwrap_failure_releases_and_fused_enter_failure_resets(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_unwrap_connection failures release the pooled connection and fused enter failures reset state."""
    released: list[Any] = []
    raw_conn = object()

    class _Pool:
        def acquire(self) -> Any:
            if mode == "async":

                async def _acq() -> Any:
                    return raw_conn

                return _acq()
            return raw_conn

        def release(self, conn: Any) -> Any:
            released.append(conn)
            if mode == "async":

                async def _rel() -> None:
                    return None

                return _rel()
            return None

    class _Cfg:
        connection_instance: Any = None
        share_pool: bool = True
        driver_features: dict[str, Any] = {}

        def __init__(self) -> None:
            self._pool = _Pool()
            self._initialized_conns = InitializedConnections()

        def _resolve_pool_dispatch_mode(self, _pool: Any) -> int:
            return 3

        def _create_tenant_lease(self) -> None:
            return None

        def provide_pool(self) -> Any:
            if mode == "async":

                async def _prov() -> _Pool:
                    return self._pool

                return _prov()
            return self._pool

    if mode == "sync":

        class _BadSyncCtx(AdapterSyncConnectionContext[Any]):
            def _unwrap_connection(self, _raw: Any) -> Any:
                raise RuntimeError("unwrap boom")

        bad_ctx: Any = _BadSyncCtx(_Cfg())
    else:

        class _BadAsyncCtx(AdapterAsyncConnectionContext[Any]):
            def _unwrap_connection(self, _raw: Any) -> Any:
                raise RuntimeError("unwrap boom")

        bad_ctx = _BadAsyncCtx(_Cfg())

    with pytest.raises(RuntimeError, match="unwrap boom"):
        async with enter_context(mode, bad_ctx):
            pass
    assert released == [raw_conn]
    assert bad_ctx._connection is None

    cfg_cls = SQLiteSyncConfig if mode == "sync" else SQLiteAsyncConfig
    session_cls: Any = AdapterSyncSessionContext if mode == "sync" else AdapterAsyncSessionContext
    cfg: Any = cfg_cls(path=":memory:", share_pool=False)
    try:

        def _fail_driver(*_args: Any, **_kwargs: Any) -> Any:
            raise RuntimeError("driver init boom")

        monkeypatch.setattr(cfg_cls, "driver_type", staticmethod(_fail_driver))
        fused_cm = session_cls(cfg)
        with pytest.raises(RuntimeError, match="driver init boom"):
            async with enter_context(mode, fused_cm):
                pass
        assert fused_cm._fused is False
        assert fused_cm._connection is None
    finally:
        await settle(mode, cfg.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_features_copy_isolation_and_post_init_mutation(mode: Literal["sync", "async"]) -> None:
    """Configs copy caller driver_features and observe post-__init__ hook/reset mutations."""
    caller_features: dict[str, Any] = {"reset_session_on_release": False}
    cfg_cls = SQLiteSyncConfig if mode == "sync" else SQLiteAsyncConfig
    cfg: Any = cfg_cls(path=":memory:", share_pool=False, driver_features=caller_features)
    caller_features["reset_session_on_release"] = True
    assert cfg.driver_features.get("reset_session_on_release") is False

    events: list[str] = []

    class _Conn:
        in_transaction = False

        def reset_session(self) -> Any:
            events.append("reset")
            if mode == "async":

                async def _done() -> None:
                    return None

                return _done()
            return None

    def _on_create(conn: Any) -> Any:
        events.append("create")
        return conn

    cfg.connection_instance = _Conn()
    cfg.driver_features["on_connection_create"] = _on_create
    cfg.driver_features["reset_session_on_release"] = True
    ctx_cls: Any = AdapterSyncConnectionContext if mode == "sync" else AdapterAsyncConnectionContext
    async with enter_context(mode, ctx_cls(cfg)):
        pass
    assert events == ["create", "reset"]


@pytest.mark.parametrize(
    ("raw_conn", "expected"),
    [
        ({"database": "file:memdb1?mode=memory&cache=shared"}, False),
        ({"url": "sqlite:///file:memdb1?mode=memory"}, False),
        ({"url": "file:app.db?mode=ro"}, True),
        ({"url": "file:app.db?mymode=memory"}, True),
        ({"database": "/tmp/app.db"}, True),
    ],
)
def test_resolve_share_pool_mode_memory_uris(raw_conn: dict[str, Any], expected: bool) -> None:
    """_resolve_share_pool defaults mode=memory URIs to False without matching mode=ro or mymode=memory."""
    assert AdapterLifecycleMixin._resolve_share_pool(None, raw_conn) is expected


@pytest.mark.parametrize(
    "cfg_cls",
    [SQLiteSyncConfig, SQLiteAsyncConfig, DuckDBSyncConfig, DuckDBAsyncConfig],
)
@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"database": ":memory:"}, id="database-memory"),
        pytest.param({"url": "file:memdb1?mode=memory&cache=shared"}, id="url-mode-memory"),
    ],
)
def test_sqlite_and_duckdb_top_level_memory_kwargs_default_share_pool_false(
    cfg_cls: type[Any],
    kwargs: dict[str, Any],
) -> None:
    """Top-level database=':memory:' and mode=memory url kwargs default share_pool to False."""
    cfg = cfg_cls(**kwargs)
    assert cfg.share_pool is False


@pytest.mark.parametrize(
    ("session_cls", "expected"),
    [
        (DataFusionSyncSessionContext, True),
        (DataFusionAsyncSessionContext, True),
        (SQLiteSyncSessionContext, True),
        (SQLiteAsyncSessionContext, True),
        (DuckDBSyncSessionContext, True),
        (DuckDBAsyncSessionContext, True),
        (SybaseSyncSessionContext, True),
        (SybaseAsyncSessionContext, True),
        (PostgresSyncSessionContext, True),
        (PostgresAsyncSessionContext, True),
        (MySQLSyncSessionContext, True),
        (MySQLAsyncSessionContext, True),
        (MSSQLSyncSessionContext, True),
        (MSSQLAsyncSessionContext, True),
        (DB2SyncSessionContext, True),
        (DB2AsyncSessionContext, True),
        (DatabricksSyncSessionContext, True),
        (DatabricksAsyncSessionContext, True),
        (OracleSyncSessionContext, False),
        (OracleAsyncSessionContext, False),
        (BigQuerySyncSessionContext, False),
        (BigQueryAsyncSessionContext, False),
    ],
)
def test_adapter_session_context_can_fuse_matrix(session_cls: type[Any], expected: bool) -> None:
    """Nine cold-hook-only adapters enable session fusion while Oracle and BigQuery remain unfused."""
    assert session_cls._can_fuse is expected


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_fused_session_delegates_custom_rollback_and_reset_hooks(mode: Literal["sync", "async"]) -> None:
    """Fused session contexts delegate custom _rollback_conn, _should_reset, and _reset_conn on cold exits."""
    events: list[tuple[str, Any]] = []
    allow_reset = [True]

    if mode == "sync":

        class _HookedSyncConnCtx(AdapterSyncConnectionContext[Any]):
            def _rollback_conn(self, conn: Any) -> None:
                events.append(("rollback", conn is not None))

            def _should_reset(self, reset_on_release: bool) -> bool:
                events.append(("should_reset", reset_on_release))
                return reset_on_release and allow_reset[0]

            def _reset_conn(self, conn: Any) -> None:
                events.append(("reset", conn is not None))

        class _HookedSyncSessionCtx(AdapterSyncSessionContext[Any]):
            _connection_context_type = _HookedSyncConnCtx

        cfg: Any = SQLiteSyncConfig(path=":memory:", share_pool=False)
        session_cls: Any = _HookedSyncSessionCtx
    else:

        class _HookedAsyncConnCtx(AdapterAsyncConnectionContext[Any]):
            async def _rollback_conn(self, conn: Any) -> None:
                events.append(("rollback", conn is not None))

            def _should_reset(self, reset_on_release: bool) -> bool:
                events.append(("should_reset", reset_on_release))
                return reset_on_release and allow_reset[0]

            async def _reset_conn(self, conn: Any) -> None:
                events.append(("reset", conn is not None))

        class _HookedAsyncSessionCtx(AdapterAsyncSessionContext[Any]):
            _connection_context_type = _HookedAsyncConnCtx

        cfg = SQLiteAsyncConfig(path=":memory:", share_pool=False)
        session_cls = _HookedAsyncSessionCtx

    assert session_cls._can_fuse is True
    try:
        async with enter_context(mode, session_cls(cfg)):
            pass
        assert events == []

        err_cm = session_cls(cfg)
        with pytest.raises(RuntimeError, match="boom"):
            async with enter_context(mode, err_cm):
                assert err_cm._fused is True
                raise RuntimeError("boom")
        assert events == [("rollback", True), ("should_reset", False)]

        events.clear()
        cfg.driver_features["reset_session_on_release"] = True
        reset_cm = session_cls(cfg)
        async with enter_context(mode, reset_cm):
            assert reset_cm._fused is True
        assert events == [("rollback", True), ("should_reset", True), ("reset", True)]

        events.clear()
        allow_reset[0] = False
        skip_cm = session_cls(cfg)
        async with enter_context(mode, skip_cm):
            assert skip_cm._fused is True
        assert events == [("rollback", True), ("should_reset", True)]
    finally:
        await settle(mode, cfg.close())


async def test_create_driver_retains_shared_refcount_and_closes_atomically(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """`create_driver()` retains shared-pool refcount and concurrent `close()` decrements at most once."""
    db_file = tmp_path / f"create_driver_refcount_{mode}.sqlite"
    cfg_cls: Any = SQLiteSyncConfig if mode == "sync" else SQLiteAsyncConfig
    cfg: Any = cfg_cls(database=str(db_file), share_pool=True)
    driver: Any = cfg.create_driver()
    shared = driver.connection
    assert AdapterLifecycleMixin._shared_native_refcount(shared) == 2

    dropped: Any = cfg.create_driver()
    assert AdapterLifecycleMixin._shared_native_refcount(shared) == 3
    del dropped
    gc.collect()
    if mode == "async":
        await asyncio.sleep(0)
    assert AdapterLifecycleMixin._shared_native_refcount(shared) == 2

    await settle(mode, cfg.close_pool())
    assert AdapterLifecycleMixin._shared_native_refcount(shared) == 1

    if mode == "sync":
        barrier = threading.Barrier(2)

        def _close_worker() -> None:
            barrier.wait()
            driver.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(_close_worker)
            f2 = pool.submit(_close_worker)
            f1.result()
            f2.result()
    else:
        await asyncio.gather(driver.close(), driver.close())

    assert AdapterLifecycleMixin._shared_native_refcount(shared) == 0
