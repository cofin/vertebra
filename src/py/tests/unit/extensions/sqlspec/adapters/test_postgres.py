"""Unit tests for Vertebra SQLSpec PostgreSQL adapter, sessions, and replicas."""

import contextlib
from collections.abc import Sequence
from typing import Any, ClassVar, cast
from unittest.mock import AsyncMock, Mock

import pytest

from tests.unit.db.adapters.postgres._doubles.ports import (
    FakeAsyncPostgresPool,
    FakePostgresCluster,
    FakeSyncPostgresPool,
)
from tests.unit.extensions.sqlspec._doubles import TrackingStream
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.adapters.postgres.types import PostgresQueryResult
from vertebra.extensions.sqlspec.adapters import (
    PostgresAsyncConfig,
    PostgresSyncConfig,
)
from vertebra.extensions.sqlspec.adapters import (
    PostgresAsyncDriver as SQLSpecPostgresAsyncDriver,
)
from vertebra.extensions.sqlspec.adapters import (
    PostgresSyncDriver as SQLSpecPostgresSyncDriver,
)
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncConfig,
    OracleConnectionParams,
    OracleDriverFeatures,
    OracleSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.postgres import (
    PostgresConnectionParams,
    PostgresDriverFeatures,
    PostgresPoolParams,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver
from vertebra.typing import ImproperConfigurationError


@pytest.mark.anyio
@pytest.mark.parametrize("async_mode", [False, True], ids=["sync", "async"])
async def test_postgres_inherits_direct_cached_calls(async_mode: bool) -> None:
    """The PostgreSQL adapter registers the native pair without a cursor wrapper."""
    driver_type = SQLSpecPostgresAsyncDriver if async_mode else SQLSpecPostgresSyncDriver
    base = BaseAsyncDriver if async_mode else BaseSyncDriver
    native = Mock(spec=["execute_with_description", "execute_dml", "cursor"])
    make_call = AsyncMock if async_mode else Mock
    native.execute_with_description = make_call(return_value=([(7,)], ("n",)))
    native.execute_dml = make_call(return_value=(2, None))
    driver = driver_type(native)
    assert driver_type._cache_hit_callables is base._cache_hit_callables
    fetch, dml, _ = driver._cache_hit_state
    assert fetch is native.execute_with_description
    assert dml is native.execute_dml
    rows = fetch("SELECT 7 AS n", ())
    update = dml("UPDATE t SET n = 7", ())
    assert (await rows if async_mode else rows) == ([(7,)], ("n",))
    assert (await update if async_mode else update) == (2, None)
    native.cursor.assert_not_called()


class _PostgresForwardingSpySyncContext:
    """Context double recording forwarded positional and keyword arguments."""

    __slots__ = ()

    recorded: ClassVar[list[tuple[tuple[Any, ...], dict[str, Any]]]] = []

    def __init__(self, config: Any, *args: Any, **kwargs: Any) -> None:
        type(self).recorded.append((args, {"config": config, **kwargs}))

    def __enter__(self) -> str:
        return "forwarded-sync"

    def __exit__(self, *_exc: Any) -> None:
        return None


class _PostgresForwardingSpyAsyncContext:
    """Async context double recording forwarded positional and keyword arguments."""

    __slots__ = ()

    recorded: ClassVar[list[tuple[tuple[Any, ...], dict[str, Any]]]] = []

    def __init__(self, config: Any, *args: Any, **kwargs: Any) -> None:
        type(self).recorded.append((args, {"config": config, **kwargs}))

    async def __aenter__(self) -> str:
        return "forwarded-async"

    async def __aexit__(self, *_exc: Any) -> None:
        return None


class _ResettableFakePostgresCluster(FakePostgresCluster):
    """FakePostgresCluster subclass handling PostgreSQL ``RESET`` and ``DISCARD`` control statements in memory."""

    def execute_sql(
        self,
        sql: str,
        parameters: Sequence[Any] | None,
        *,
        session_vars: dict[str, str],
        tx_vars: dict[str, str] | None,
        in_tx: bool,
        pid: int,
        timeout: float | None = None,
    ) -> PostgresQueryResult:
        """Record ``RESET ...`` and ``DISCARD ...`` statements and clear session state without passing them to SQLite."""
        normalized_sql = sql.strip().upper()
        if normalized_sql.startswith(("RESET ", "DISCARD ")):
            command_tag = "DISCARD ALL" if normalized_sql == "DISCARD ALL" else "RESET"
            with self._lock:
                self.recorded_queries.append((sql, tuple(parameters or ()), timeout))
                session_vars.clear()
            return PostgresQueryResult(
                columns=(),
                rows=(),
                affected_rows=0,
                command_tag=command_tag,
                transaction_status="T" if in_tx else "I",
            )
        return super().execute_sql(
            sql,
            parameters,
            session_vars=session_vars,
            tx_vars=tx_vars,
            in_tx=in_tx,
            pid=pid,
            timeout=timeout,
        )


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("raise_on_exit", [False, True], ids=["clean-exit", "error-exit"])
async def test_postgres_configs_distinct_sessions_stream_close_and_reset_on_release(
    is_async_mode: bool,
    raise_on_exit: bool,
) -> None:
    """PostgresSyncConfig and PostgresAsyncConfig create distinct drivers, close streams, rollback, reset, and mark closed."""
    cluster = _ResettableFakePostgresCluster()
    cluster._conn.execute("CREATE TABLE pg_items (id INTEGER)")
    features: PostgresDriverFeatures = {"reset_session_on_release": True, "pooler_mode": "session"}
    conn_params: PostgresConnectionParams = {
        "host": "db.internal",
        "port": 5432,
        "user": "alice",
        "password": "test-token-placeholder",
        "database": "app",
        "statement_cache_size": 64,
        "server_settings": {"TimeZone": "UTC"},
    }
    pool_params: PostgresPoolParams = {"min_size": 1, "max_size": 4}

    if not is_async_mode:
        native_sync = SyncPostgreSQLDriver(
            PostgreSQLConfig(dsn="postgresql://localhost:5432/app"),
            pool=FakeSyncPostgresPool(cluster),
        )
        cfg = PostgresSyncConfig(
            conn_params,
            pool_config=pool_params,
            connection_instance=native_sync,
            share_pool=False,
            driver_features=features,
        )
        assert cfg.driver_config.max_prepared_statements == 64
        assert cfg.driver_config.max_size == 4
        assert cfg.driver_config.session_gucs.get("TimeZone") == "UTC"

        stream = TrackingStream()
        with (
            pytest.raises(RuntimeError, match="session failure") if raise_on_exit else contextlib.nullcontext(),
            cfg.provide_session() as d1,
            cfg.provide_session() as d2,
        ):
            assert d1 is not d2
            assert isinstance(d1, SQLSpecPostgresSyncDriver)
            d1._register_open_stream(stream)
            d1.begin()
            assert d1.connection.in_transaction is True
            if raise_on_exit:
                raise RuntimeError("session failure")
        assert stream.closed_errors == [raise_on_exit]
        assert d1.connection is not native_sync
        assert d2.connection is not native_sync
        assert native_sync.in_transaction is False
        assert sum(1 for sql, _, _ in cluster.recorded_queries if sql == "RESET ALL") == 2

        with cfg.provide_connection() as conn:
            assert conn is native_sync
            conn.begin()
            assert conn.in_transaction is True
        assert native_sync.in_transaction is False
        assert sum(1 for sql, _, _ in cluster.recorded_queries if sql == "RESET ALL") == 3
        cfg.close()
        return

    native_async = AsyncPostgreSQLDriver(
        PostgreSQLConfig(dsn="postgresql://localhost:5432/app"),
        pool=FakeAsyncPostgresPool(cluster),
    )
    async_cfg = PostgresAsyncConfig(
        conn_params,
        pool_config=pool_params,
        connection_instance=native_async,
        share_pool=False,
        driver_features=features,
    )
    assert async_cfg.driver_config.max_prepared_statements == 64
    assert async_cfg.driver_config.max_size == 4

    async_stream = TrackingStream()
    with pytest.raises(RuntimeError, match="async session failure") if raise_on_exit else contextlib.nullcontext():
        async with async_cfg.provide_session() as a1, async_cfg.provide_session() as a2:
            assert a1 is not a2
            assert isinstance(a1, SQLSpecPostgresAsyncDriver)
            a1._register_open_stream(async_stream)
            await a1.begin()
            assert a1.connection.in_transaction is True
            if raise_on_exit:
                raise RuntimeError("async session failure")
    assert async_stream.closed_errors == [raise_on_exit]
    assert a1.connection is not native_async
    assert a2.connection is not native_async
    assert native_async.in_transaction is False
    assert sum(1 for sql, _, _ in cluster.recorded_queries if sql == "RESET ALL") == 2

    async with async_cfg.provide_connection() as async_conn:
        assert async_conn is native_async
        await async_conn.begin()
        assert async_conn.in_transaction is True
    assert native_async.in_transaction is False
    assert sum(1 for sql, _, _ in cluster.recorded_queries if sql == "RESET ALL") == 3
    await async_cfg.close()


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_postgres_provide_session_and_connection_forward_args_and_route_replicas(
    is_async_mode: bool,
) -> None:
    """PostgresSyncConfig and PostgresAsyncConfig forward session/connection kwargs, route replicas, and preserve direct state."""
    primary_cluster = _ResettableFakePostgresCluster()
    replica_cluster = _ResettableFakePostgresCluster()
    primary_cluster._conn.execute("CREATE TABLE pg_routes (id INTEGER)")
    replica_cluster._conn.execute("CREATE TABLE pg_routes (id INTEGER)")
    replica_cluster._conn.execute("INSERT INTO pg_routes VALUES (99)")
    replica_cluster._conn.commit()

    features: PostgresDriverFeatures = {"reset_session_on_release": True, "pooler_mode": "transaction"}

    if not is_async_mode:
        _PostgresForwardingSpySyncContext.recorded = []

        class _SpyPostgresSyncConfig(PostgresSyncConfig):
            __slots__ = ()
            _session_context_class: ClassVar[type[Any]] = _PostgresForwardingSpySyncContext
            _connection_context_class: ClassVar[type[Any]] = _PostgresForwardingSpySyncContext

        spy_sync = _SpyPostgresSyncConfig(
            dsn="postgresql://primary.internal:6432/app",
            share_pool=False,
        )
        with spy_sync.provide_session("read-only", timeout=12) as sess_val:
            assert str(sess_val) == "forwarded-sync"
        with spy_sync.provide_connection("direct", isolation="REPEATABLE READ") as conn_val:
            assert str(conn_val) == "forwarded-sync"
        assert _PostgresForwardingSpySyncContext.recorded[0][0] == ("read-only",)
        assert _PostgresForwardingSpySyncContext.recorded[0][1]["timeout"] == 12
        assert _PostgresForwardingSpySyncContext.recorded[1][0] == ("direct",)
        assert _PostgresForwardingSpySyncContext.recorded[1][1]["isolation"] == "REPEATABLE READ"

        primary_native = SyncPostgreSQLDriver(
            PostgreSQLConfig(
                dsn="postgresql://pgbouncer.internal:6432/app",
                direct_dsn="postgresql://primary-direct.internal:5432/app",
                pooler_mode="transaction",
            ),
            pool=FakeSyncPostgresPool(primary_cluster),
        )
        replica_native = SyncPostgreSQLDriver(
            PostgreSQLConfig(
                dsn="postgresql://replica-pooler.internal:6432/app",
                direct_dsn="postgresql://replica-direct.internal:5432/app",
                pooler_mode="transaction",
            ),
            pool=FakeSyncPostgresPool(replica_cluster),
        )
        replica_cfg = PostgresSyncConfig(
            replica_native.config,
            connection_instance=replica_native,
            share_pool=False,
            is_replica=True,
            driver_features=features,
        )
        primary_cfg = PostgresSyncConfig(
            primary_native.config,
            connection_instance=primary_native,
            share_pool=False,
            replicas=[replica_cfg],
            driver_features=features,
        )
        with primary_cfg.provide_replica_session() as rep_driver:
            rows = rep_driver.select("SELECT id FROM pg_routes")
            assert rows == [{"id": 99}]
        assert len(primary_cluster.recorded_queries) == 0

        routing = primary_cfg.provide_routing_session()
        assert routing.select("SELECT id FROM pg_routes") == [{"id": 99}]
        routing.execute("INSERT INTO pg_routes VALUES ($1)", 7)
        assert any("INSERT INTO pg_routes" in sql for sql, _, _ in primary_cluster.recorded_queries)

        direct_cfg = primary_cfg.derive_direct_config()
        assert direct_cfg.driver_config.dsn == "postgresql://primary-direct.internal:5432/app"
        assert direct_cfg.driver_config.pooler_mode == "session"
        assert direct_cfg.driver_features.get("reset_session_on_release") is True
        assert direct_cfg.has_replicas is True
        direct_replica = direct_cfg.replica_groups["default"].specs[0].config
        assert direct_replica.is_replica is True
        assert direct_replica.driver_config.dsn == "postgresql://replica-direct.internal:5432/app"
        assert direct_replica.driver_features.get("reset_session_on_release") is True
        primary_cfg.close()
        return

    _PostgresForwardingSpyAsyncContext.recorded = []

    class _SpyPostgresAsyncConfig(PostgresAsyncConfig):
        __slots__ = ()
        _session_context_class: ClassVar[type[Any]] = _PostgresForwardingSpyAsyncContext
        _connection_context_class: ClassVar[type[Any]] = _PostgresForwardingSpyAsyncContext

    spy_async = _SpyPostgresAsyncConfig(
        dsn="postgresql://primary.internal:6432/app",
        share_pool=False,
    )
    async with spy_async.provide_session("read-only", timeout=12) as async_sess_val:
        assert str(async_sess_val) == "forwarded-async"
    async with spy_async.provide_connection("direct", isolation="SERIALIZABLE") as async_conn_val:
        assert str(async_conn_val) == "forwarded-async"
    assert _PostgresForwardingSpyAsyncContext.recorded[0][0] == ("read-only",)
    assert _PostgresForwardingSpyAsyncContext.recorded[0][1]["timeout"] == 12
    assert _PostgresForwardingSpyAsyncContext.recorded[1][0] == ("direct",)
    assert _PostgresForwardingSpyAsyncContext.recorded[1][1]["isolation"] == "SERIALIZABLE"

    primary_async_native = AsyncPostgreSQLDriver(
        PostgreSQLConfig(
            dsn="postgresql://pgbouncer.internal:6432/app",
            direct_dsn="postgresql://primary-direct.internal:5432/app",
            pooler_mode="transaction",
        ),
        pool=FakeAsyncPostgresPool(primary_cluster),
    )
    replica_async_native = AsyncPostgreSQLDriver(
        PostgreSQLConfig(
            dsn="postgresql://replica-pooler.internal:6432/app",
            direct_dsn="postgresql://replica-direct.internal:5432/app",
            pooler_mode="transaction",
        ),
        pool=FakeAsyncPostgresPool(replica_cluster),
    )
    replica_async_cfg = PostgresAsyncConfig(
        replica_async_native.config,
        connection_instance=replica_async_native,
        share_pool=False,
        is_replica=True,
        driver_features=features,
    )
    primary_async_cfg = PostgresAsyncConfig(
        primary_async_native.config,
        connection_instance=primary_async_native,
        share_pool=False,
        replicas=[replica_async_cfg],
        driver_features=features,
    )
    async with primary_async_cfg.provide_replica_session() as async_rep_driver:
        async_rows = await async_rep_driver.select("SELECT id FROM pg_routes")
        assert async_rows == [{"id": 99}]
    assert len(primary_cluster.recorded_queries) == 0

    async_routing = primary_async_cfg.provide_routing_session()
    assert await async_routing.select("SELECT id FROM pg_routes") == [{"id": 99}]
    await async_routing.execute("INSERT INTO pg_routes VALUES ($1)", 7)
    assert any("INSERT INTO pg_routes" in sql for sql, _, _ in primary_cluster.recorded_queries)

    direct_async_cfg = primary_async_cfg.derive_direct_config()
    assert direct_async_cfg.driver_config.dsn == "postgresql://primary-direct.internal:5432/app"
    assert direct_async_cfg.driver_config.pooler_mode == "session"
    assert direct_async_cfg.driver_features.get("reset_session_on_release") is True
    assert direct_async_cfg.has_replicas is True
    direct_async_replica = direct_async_cfg.replica_groups["default"].specs[0].config
    assert direct_async_replica.is_replica is True
    assert direct_async_replica.driver_config.dsn == "postgresql://replica-direct.internal:5432/app"
    assert direct_async_replica.driver_features.get("reset_session_on_release") is True
    await primary_async_cfg.close()


@pytest.mark.anyio
@pytest.mark.parametrize("engine", ["postgres", "oracle"])
@pytest.mark.parametrize("is_async_mode", [False, True])
async def test_postgres_and_oracle_session_cleanup_surfaces_rollback_and_chains_notes(
    engine: str,
    is_async_mode: bool,
) -> None:
    """Postgres and Oracle session contexts surface rollback failures with engine labels and keep body errors primary."""
    expected_label = "PostgreSQL" if engine == "postgres" else "Oracle"

    class _SyncRollbackConn:
        def __init__(self, *, fail_rollback: bool) -> None:
            self.in_transaction = False
            self._fail_rollback = fail_rollback
            self.rollbacks = 0

        def begin(self) -> None:
            self.in_transaction = True

        def rollback(self) -> None:
            self.rollbacks += 1
            if self._fail_rollback:
                raise RuntimeError(f"{engine} sync rollback boom")
            self.in_transaction = False

        def close(self) -> None:
            return None

    class _AsyncRollbackConn:
        def __init__(self, *, fail_rollback: bool) -> None:
            self.in_transaction = False
            self._fail_rollback = fail_rollback
            self.rollbacks = 0

        async def begin(self) -> None:
            self.in_transaction = True

        async def rollback(self) -> None:
            self.rollbacks += 1
            if self._fail_rollback:
                raise RuntimeError(f"{engine} async rollback boom")
            self.in_transaction = False

        async def close(self) -> None:
            return None

    def _build_config(conn: Any) -> Any:
        if engine == "postgres":
            pg_params: PostgresConnectionParams = {"dsn": "postgresql://localhost:5432/app"}
            pg_features: PostgresDriverFeatures = {"reset_session_on_release": True}
            if is_async_mode:
                return PostgresAsyncConfig(
                    pg_params,
                    connection_instance=conn,
                    share_pool=False,
                    driver_features=pg_features,
                )
            return PostgresSyncConfig(
                pg_params,
                connection_instance=conn,
                share_pool=False,
                driver_features=pg_features,
            )
        ora_params: OracleConnectionParams = {
            "host": "ora.internal",
            "port": 1521,
            "service_name": "FREEPDB1",
            "user": "app_user",
            "password": "test-token-placeholder",
        }
        ora_features: OracleDriverFeatures = {"reset_session_on_release": True}
        if is_async_mode:
            return OracleAsyncConfig(
                ora_params,
                connection_instance=conn,
                share_pool=False,
                driver_features=ora_features,
            )
        return OracleSyncConfig(
            ora_params,
            connection_instance=conn,
            share_pool=False,
            driver_features=ora_features,
        )

    if not is_async_mode:
        clean_conn = _SyncRollbackConn(fail_rollback=False)
        clean_cfg = _build_config(clean_conn)
        with clean_cfg.provide_session() as clean_drv:
            clean_drv.begin()
        assert clean_conn.rollbacks == 1
        assert clean_conn.in_transaction is False

        fail_only_conn = _SyncRollbackConn(fail_rollback=True)
        fail_only_cfg = _build_config(fail_only_conn)
        with (
            pytest.raises(RuntimeError, match=f"{engine} sync rollback boom") as rb_exc_info,
            fail_only_cfg.provide_session() as fail_drv,
        ):
            fail_drv.begin()
        assert any(expected_label in note for note in (rb_exc_info.value.__notes__ or []))

        body_and_rb_conn = _SyncRollbackConn(fail_rollback=True)
        body_and_rb_cfg = _build_config(body_and_rb_conn)
        with (
            pytest.raises(ValueError, match="body boom") as body_exc_info,
            body_and_rb_cfg.provide_session() as body_drv,
        ):
            body_drv.begin()
            raise ValueError("body boom")
        notes = body_exc_info.value.__notes__ or []
        assert any(expected_label in note and f"{engine} sync rollback boom" in note for note in notes)
        return

    clean_async_conn = _AsyncRollbackConn(fail_rollback=False)
    clean_async_cfg = _build_config(clean_async_conn)
    async with clean_async_cfg.provide_session() as clean_async_drv:
        await clean_async_drv.begin()
    assert clean_async_conn.rollbacks == 1
    assert clean_async_conn.in_transaction is False

    fail_async_conn = _AsyncRollbackConn(fail_rollback=True)
    fail_async_cfg = _build_config(fail_async_conn)
    with pytest.raises(RuntimeError, match=f"{engine} async rollback boom") as async_rb_exc_info:
        async with fail_async_cfg.provide_session() as fail_async_drv:
            await fail_async_drv.begin()
    assert any(expected_label in note for note in (async_rb_exc_info.value.__notes__ or []))

    body_async_conn = _AsyncRollbackConn(fail_rollback=True)
    body_async_cfg = _build_config(body_async_conn)
    with pytest.raises(ValueError, match="async body boom") as async_body_exc_info:
        async with body_async_cfg.provide_session() as body_async_drv:
            await body_async_drv.begin()
            raise ValueError("async body boom")
    async_notes = async_body_exc_info.value.__notes__ or []
    assert any(expected_label in note and f"{engine} async rollback boom" in note for note in async_notes)


_OMITTED_STRATEGY: Any = object()


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("strategy", "expected_sql"),
    [
        (_OMITTED_STRATEGY, "RESET ALL"),
        ("RESET ALL", "RESET ALL"),
        ("reset all", "RESET ALL"),
        ("DISCARD ALL", "DISCARD ALL"),
        ("discard all", "DISCARD ALL"),
        (None, None),
    ],
    ids=["omitted", "reset-all", "reset-all-lower", "discard-all", "discard-all-lower", "disabled-none"],
)
async def test_postgres_session_reset_statement_strategy(
    is_async_mode: bool,
    strategy: Any,
    expected_sql: str | None,
) -> None:
    """PostgresSyncConfig and PostgresAsyncConfig enforce session_reset_statement on release and across derivation."""
    cluster = _ResettableFakePostgresCluster()
    features: dict[str, Any] = {"reset_session_on_release": True, "pooler_mode": "transaction"}
    if strategy is not _OMITTED_STRATEGY:
        features["session_reset_statement"] = strategy

    pg_config = PostgreSQLConfig(
        dsn="postgresql://pgbouncer.internal:6432/app",
        direct_dsn="postgresql://primary-direct.internal:5432/app",
        pooler_mode="transaction",
    )

    if not is_async_mode:
        native_sync = SyncPostgreSQLDriver(pg_config, pool=FakeSyncPostgresPool(cluster))
        cfg = PostgresSyncConfig(
            pg_config,
            connection_instance=native_sync,
            share_pool=False,
            driver_features=cast("PostgresDriverFeatures", features),
        )
        assert cfg.driver_features.get("session_reset_statement") == expected_sql

        with cfg.provide_session() as driver:
            driver.begin()
            assert driver.connection.in_transaction is True
        assert native_sync.in_transaction is False

        with cfg.provide_connection() as conn:
            conn.begin()
            assert conn.in_transaction is True
        assert native_sync.in_transaction is False

        reset_queries = [q for q, _, _ in cluster.recorded_queries if q in ("RESET ALL", "DISCARD ALL")]
        if expected_sql is None:
            assert reset_queries == []
        else:
            assert reset_queries == [expected_sql, expected_sql]

        direct_cfg = cfg.derive_direct_config()
        assert "session_reset_statement" in direct_cfg.driver_features
        assert direct_cfg.driver_features["session_reset_statement"] == expected_sql

        derived_same_dsn = cfg.derive_pool(max_size=8)
        assert "session_reset_statement" in derived_same_dsn.driver_features
        assert derived_same_dsn.driver_features["session_reset_statement"] == expected_sql

        derived_new_dsn = cfg.derive_pool(dsn="postgresql://replica.internal:5432/app")
        assert "session_reset_statement" in derived_new_dsn.driver_features
        assert derived_new_dsn.driver_features["session_reset_statement"] == expected_sql

        cfg.close()
        return

    native_async = AsyncPostgreSQLDriver(pg_config, pool=FakeAsyncPostgresPool(cluster))
    async_cfg = PostgresAsyncConfig(
        pg_config,
        connection_instance=native_async,
        share_pool=False,
        driver_features=cast("PostgresDriverFeatures", features),
    )
    assert async_cfg.driver_features.get("session_reset_statement") == expected_sql

    async with async_cfg.provide_session() as async_driver:
        await async_driver.begin()
        assert async_driver.connection.in_transaction is True
    assert native_async.in_transaction is False

    async with async_cfg.provide_connection() as async_conn:
        await async_conn.begin()
        assert async_conn.in_transaction is True
    assert native_async.in_transaction is False

    reset_queries = [q for q, _, _ in cluster.recorded_queries if q in ("RESET ALL", "DISCARD ALL")]
    if expected_sql is None:
        assert reset_queries == []
    else:
        assert reset_queries == [expected_sql, expected_sql]

    direct_async_cfg = async_cfg.derive_direct_config()
    assert "session_reset_statement" in direct_async_cfg.driver_features
    assert direct_async_cfg.driver_features["session_reset_statement"] == expected_sql

    derived_async_same_dsn = async_cfg.derive_pool(max_size=8)
    assert "session_reset_statement" in derived_async_same_dsn.driver_features
    assert derived_async_same_dsn.driver_features["session_reset_statement"] == expected_sql

    derived_async_new_dsn = async_cfg.derive_pool(dsn="postgresql://replica.internal:5432/app")
    assert "session_reset_statement" in derived_async_new_dsn.driver_features
    assert derived_async_new_dsn.driver_features["session_reset_statement"] == expected_sql

    await async_cfg.close()


@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("invalid_statement", ["", "RESET", "DISCARD", "SELECT 1", 123, True])
def test_postgres_session_reset_statement_rejects_invalid_values(
    is_async_mode: bool,
    invalid_statement: Any,
) -> None:
    """Invalid session_reset_statement values raise ImproperConfigurationError during config init and derivation."""
    config_cls: type[PostgresSyncConfig] | type[PostgresAsyncConfig] = (
        PostgresAsyncConfig if is_async_mode else PostgresSyncConfig
    )
    with pytest.raises(ImproperConfigurationError, match="session_reset_statement"):
        config_cls(
            dsn="postgresql://localhost:5432/app",
            share_pool=False,
            driver_features=cast(
                "PostgresDriverFeatures",
                {"reset_session_on_release": True, "session_reset_statement": invalid_statement},
            ),
        )

    with pytest.raises(ImproperConfigurationError, match="session_reset_statement"):
        config_cls(
            PostgreSQLConfig(dsn="postgresql://localhost:5432/app"),
            share_pool=False,
            driver_features=cast(
                "PostgresDriverFeatures",
                {"session_reset_statement": invalid_statement},
            ),
        )

    valid_cfg = config_cls(
        dsn="postgresql://localhost:5432/app",
        share_pool=False,
        driver_features={"reset_session_on_release": True},
    )
    with pytest.raises(ImproperConfigurationError, match="session_reset_statement"):
        valid_cfg.derive_pool(
            dsn="postgresql://replica.internal:5432/app",
            driver_features_overrides={"session_reset_statement": invalid_statement},
        )
