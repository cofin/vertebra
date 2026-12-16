"""Unit tests for Vertebra SQLSpec PostgreSQL adapter, sessions, replicas, and ADK stores."""

import contextlib
import subprocess
import sys
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any, ClassVar, cast
from unittest.mock import AsyncMock, Mock

import pytest
from sqlspec.config import ADKConfig

from tests.unit.db.adapters.postgres._doubles.ports import (
    FakeAsyncPostgresPool,
    FakePostgresCluster,
    FakeSyncPostgresPool,
)
from tests.unit.extensions.sqlspec._doubles import TrackingStream
from tests.unit.extensions.sqlspec.adapters._doubles import ADKExecResult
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
    PostgresAsyncADKArtifactStore,
    PostgresAsyncADKMemoryStore,
    PostgresAsyncADKStore,
    PostgresConnectionParams,
    PostgresDriverFeatures,
    PostgresPoolParams,
    PostgresSyncADKArtifactStore,
    PostgresSyncADKMemoryStore,
    PostgresSyncADKStore,
)
from vertebra.extensions.sqlspec.adapters.postgres.adk import PostgresADKConfig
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


def test_postgres_config_lazy_adk_store_attr_defers_google_adk_import() -> None:
    """Importing PostgresSyncConfig and PostgresAsyncConfig never loads google.adk or postgres.adk eagerly."""
    script = (
        "import sys; "
        "from vertebra.extensions.sqlspec.adapters.postgres import PostgresSyncConfig, PostgresAsyncConfig; "
        "assert 'google.adk' not in sys.modules; "
        "assert 'vertebra.extensions.sqlspec.adapters.postgres.adk' not in sys.modules; "
        "cls = PostgresSyncConfig.adk_store_class; "
        "assert cls.__name__ == 'PostgresSyncADKStore'; "
        "assert 'vertebra.extensions.sqlspec.adapters.postgres.adk' in sys.modules"
    )
    subprocess.run([sys.executable, "-c", script], check=True)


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


class _PgMissingTableError(RuntimeError):
    """Simulated PostgreSQL 42P01 missing relation error."""

    sqlstate = "42P01"


class _InMemoryPostgresADKState:
    """Stateful PostgreSQL ADK statement double recording queries and preserving scoped state."""

    def __init__(self, *, missing_table: bool = False) -> None:
        self.missing_table = missing_table
        self.sessions: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.events: list[dict[str, Any]] = []
        self.app_states: dict[str, dict[str, Any]] = {}
        self.user_states: dict[tuple[str, str], dict[str, Any]] = {}
        self.memory_rows: list[dict[str, Any]] = []
        self.recorded: list[tuple[str, tuple[Any, ...]]] = []
        self.scripts: list[str] = []
        self.commits = 0

    def execute_script(self, script: str) -> None:
        self.scripts.append(script)

    def commit(self) -> None:
        self.commits += 1

    def select_one_or_none(self, query: str, *args: Any) -> dict[str, Any] | None:
        self.recorded.append((query, args))
        if self.missing_table:
            raise _PgMissingTableError("relation does not exist")
        now = datetime(2026, 11, 17, 4, 0, tzinfo=UTC)
        if query.startswith('INSERT INTO "adk_session"'):
            session_id, app_name, user_id = str(args[0]), str(args[1]), str(args[2])
            state_json = str(args[-1])
            row = {
                "id": session_id,
                "app_name": app_name,
                "user_id": user_id,
                "state": state_json,
                "create_time": now,
                "update_time": now,
            }
            self.sessions[(app_name, user_id, session_id)] = row
            return dict(row)
        if query.startswith('UPDATE "adk_session" SET state ='):
            state_json, app_name, user_id, session_id = str(args[0]), str(args[1]), str(args[2]), str(args[3])
            key = (app_name, user_id, session_id)
            existing = self.sessions.get(key)
            if existing is None:
                return None
            existing["state"] = state_json
            existing["update_time"] = now
            return dict(existing)
        if query.startswith('UPDATE "adk_session" SET update_time ='):
            app_name, user_id, session_id = str(args[0]), str(args[1]), str(args[2])
            existing = self.sessions.get((app_name, user_id, session_id))
            if existing is None:
                return None
            existing["update_time"] = now
            return dict(existing)
        if 'FROM "adk_session"' in query:
            app_name, user_id, session_id = str(args[0]), str(args[1]), str(args[2])
            found_row = self.sessions.get((app_name, user_id, session_id))
            return dict(found_row) if found_row is not None else None
        if 'FROM "adk_app_state"' in query:
            app_name = str(args[0])
            app_row = self.app_states.get(app_name)
            return dict(app_row) if app_row is not None else None
        if 'FROM "adk_user_state"' in query:
            app_name, user_id = str(args[0]), str(args[1])
            user_row = self.user_states.get((app_name, user_id))
            return dict(user_row) if user_row is not None else None
        return None

    def select(self, query: str, *args: Any) -> list[dict[str, Any]]:
        self.recorded.append((query, args))
        if self.missing_table:
            raise _PgMissingTableError("relation does not exist")
        return []

    def execute(self, query: str, *args: Any) -> ADKExecResult:
        self.recorded.append((query, args))
        if self.missing_table:
            raise _PgMissingTableError("relation does not exist")
        if query.startswith('INSERT INTO "adk_app_state"') and "ON CONFLICT" in query:
            app_name, state_json = str(args[0]), str(args[1])
            if "DO NOTHING" in query:
                self.app_states.setdefault(app_name, {"state": state_json})
            else:
                self.app_states[app_name] = {"state": state_json}
            return ADKExecResult(1)
        if query.startswith('UPDATE "adk_app_state"'):
            state_json, app_name = str(args[0]), str(args[1])
            self.app_states[app_name] = {"state": state_json}
            return ADKExecResult(1)
        if query.startswith('INSERT INTO "adk_user_state"') and "ON CONFLICT" in query:
            app_name, user_id, state_json = str(args[0]), str(args[1]), str(args[2])
            if "DO NOTHING" in query:
                self.user_states.setdefault((app_name, user_id), {"state": state_json})
            else:
                self.user_states[(app_name, user_id)] = {"state": state_json}
            return ADKExecResult(1)
        if query.startswith('UPDATE "adk_user_state"'):
            state_json, app_name, user_id = str(args[0]), str(args[1]), str(args[2])
            self.user_states[(app_name, user_id)] = {"state": state_json}
            return ADKExecResult(1)
        if query.startswith('INSERT INTO "adk_event"'):
            self.events.append({"id": args[0], "app_name": args[1], "user_id": args[2], "session_id": args[3]})
            return ADKExecResult(1)
        if query.startswith('DELETE FROM "adk_memory" WHERE session_id = $1 AND app_name = $2 AND user_id = $3'):
            session_id, app_name, user_id = str(args[0]), str(args[1]), str(args[2])
            before = len(self.memory_rows)
            self.memory_rows = [
                row
                for row in self.memory_rows
                if not (row["session_id"] == session_id and row["app_name"] == app_name and row["user_id"] == user_id)
            ]
            return ADKExecResult(before - len(self.memory_rows))
        return ADKExecResult(0)


class _InMemoryPgADKSyncConfig:
    """Sync config double providing sessions over ``_InMemoryPostgresADKState``."""

    def __init__(self, state: _InMemoryPostgresADKState, adk_cfg: Mapping[str, Any] | None = None) -> None:
        self.state = state
        self.extension_config: dict[str, Any] = {"adk": dict(adk_cfg or {})}
        self.driver_features: dict[str, Any] = {}

    def provide_session(self, *_args: Any, **_kwargs: Any) -> Any:
        state = self.state

        class _Ctx:
            def __enter__(self) -> _InMemoryPostgresADKState:
                return state

            def __exit__(self, *_exc: Any) -> None:
                return None

        return _Ctx()


class _InMemoryPgADKAsyncConfig:
    """Async config double providing sessions over ``_InMemoryPostgresADKState``."""

    def __init__(self, state: _InMemoryPostgresADKState, adk_cfg: Mapping[str, Any] | None = None) -> None:
        self.state = state
        self.extension_config: dict[str, Any] = {"adk": dict(adk_cfg or {})}
        self.driver_features: dict[str, Any] = {}

    def provide_session(self, *_args: Any, **_kwargs: Any) -> Any:
        state = self.state

        class _AsyncDriver:
            async def execute_script(self, script: str) -> None:
                state.execute_script(script)

            async def commit(self) -> None:
                state.commit()

            async def select_one_or_none(self, query: str, *args: Any) -> dict[str, Any] | None:
                return state.select_one_or_none(query, *args)

            async def select(self, query: str, *args: Any) -> list[dict[str, Any]]:
                return state.select(query, *args)

            async def execute(self, query: str, *args: Any) -> ADKExecResult:
                return state.execute(query, *args)

        class _Ctx:
            async def __aenter__(self) -> _AsyncDriver:
                return _AsyncDriver()

            async def __aexit__(self, *_exc: Any) -> None:
                return None

        return _Ctx()


def test_postgres_adk_config_and_missing_dependency() -> None:
    """PostgreSQL ADK aligns config keys and fails loud without google-adk."""
    expected_keys = {
        "enable_event_generated_columns",
        "enable_covering_indexes",
        "fillfactor",
        "autovacuum_vacuum_scale_factor",
        "autovacuum_analyze_scale_factor",
        "vector_index_type",
        "vector_dimensions",
        "enable_bm25",
        "scann_num_leaves",
        "scann_quantizer",
        "memory_table",
        "artifact_table",
    }
    config_keys = set(PostgresADKConfig.__optional_keys__) | set(ADKConfig.__optional_keys__)
    assert expected_keys <= config_keys

    missing_script = (
        "import sys\n"
        "from vertebra.typing import MissingDependencyError\n"
        "sys.modules['google.adk'] = None\n"
        "try:\n"
        "    import vertebra.extensions.sqlspec.adapters.postgres.adk\n"
        "except MissingDependencyError as exc:\n"
        "    assert exc.install_package == 'google-adk'\n"
        "else:\n"
        "    raise AssertionError('Expected MissingDependencyError when google.adk is absent')\n"
    )
    subprocess.run([sys.executable, "-c", missing_script], check=True)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_postgres_adk_session_deltas_merged_state_and_missing_tables(is_async_mode: bool) -> None:
    """create_session and append_event_and_update_state apply scoped deltas atomically and return merged state."""
    state = _InMemoryPostgresADKState()
    ts = datetime(2026, 11, 17, 4, 0, tzinfo=UTC)
    event_record: Any = {
        "id": "ev-1",
        "app_name": "app-1",
        "user_id": "user-1",
        "session_id": "sess-1",
        "invocation_id": "inv-1",
        "timestamp": ts,
        "event_data": {"author": "agent"},
    }
    bad_event_record: Any = {**event_record, "user_id": "other-user"}

    if not is_async_mode:
        sync_store = PostgresSyncADKStore(cast("PostgresSyncConfig", _InMemoryPgADKSyncConfig(state)))
        created = sync_store.create_session(
            "sess-1",
            "app-1",
            "user-1",
            {"local": 1},
            app_state_delta={"app:theme": "dark"},
            user_state_delta={"user:lang": "en"},
        )
        assert created["state"] == {"local": 1, "app:theme": "dark", "user:lang": "en"}
        fetched = sync_store.get_session("app-1", "user-1", "sess-1")
        assert fetched is not None
        assert fetched["id"] == created["id"]
        assert fetched["state"] == {"local": 1}
        assert sync_store.get_app_state("app-1") == {"app:theme": "dark"}
        assert sync_store.get_user_state("app-1", "user-1") == {"user:lang": "en"}
        renewed = sync_store.get_session("app-1", "user-1", "sess-1", renew_for=60)
        assert renewed is not None
        assert renewed["id"] == "sess-1"

        updated = sync_store.append_event_and_update_state(
            event_record,
            "app-1",
            "user-1",
            "sess-1",
            {"local": 2},
            app_state_delta={"app:count": 5},
            user_state_delta={"user:tier": "pro"},
        )
        assert updated["state"] == {
            "local": 2,
            "app:theme": "dark",
            "app:count": 5,
            "user:lang": "en",
            "user:tier": "pro",
        }
        with pytest.raises(ValueError, match="event_record scope") as scope_exc:
            sync_store.append_event_and_update_state(bad_event_record, "app-1", "user-1", "sess-1", {})
        assert str(scope_exc.value) == "event_record scope does not match target session arguments."
        missing_event_record: Any = {**event_record, "session_id": "missing-sess"}
        with pytest.raises(ValueError, match="not found during append_event_and_update_state") as missing_exc:
            sync_store.append_event_and_update_state(missing_event_record, "app-1", "user-1", "missing-sess", {})
        assert str(missing_exc.value) == "Session 'missing-sess' not found during append_event_and_update_state."

        missing_store = PostgresSyncADKStore(
            cast("PostgresSyncConfig", _InMemoryPgADKSyncConfig(_InMemoryPostgresADKState(missing_table=True)))
        )
        assert missing_store.get_session("app-1", "user-1", "sess-1") is None
        assert missing_store.list_sessions("app-1", "user-1") == []
        assert missing_store.get_events("app-1", "user-1", "sess-1") == []
        assert missing_store.get_app_state("app-1") is None
        assert missing_store.get_user_state("app-1", "user-1") is None
        assert missing_store.get_metadata("k") is None
        return

    async_store = PostgresAsyncADKStore(cast("PostgresAsyncConfig", _InMemoryPgADKAsyncConfig(state)))
    created_async = await async_store.create_session(
        "sess-1",
        "app-1",
        "user-1",
        {"local": 1},
        app_state_delta={"app:theme": "dark"},
        user_state_delta={"user:lang": "en"},
    )
    assert created_async["state"] == {"local": 1, "app:theme": "dark", "user:lang": "en"}
    fetched_async = await async_store.get_session("app-1", "user-1", "sess-1")
    assert fetched_async is not None
    assert fetched_async["id"] == created_async["id"]
    assert fetched_async["state"] == {"local": 1}
    assert await async_store.get_app_state("app-1") == {"app:theme": "dark"}
    assert await async_store.get_user_state("app-1", "user-1") == {"user:lang": "en"}
    renewed_async = await async_store.get_session("app-1", "user-1", "sess-1", renew_for=60)
    assert renewed_async is not None
    assert renewed_async["id"] == "sess-1"

    updated_async = await async_store.append_event_and_update_state(
        event_record,
        "app-1",
        "user-1",
        "sess-1",
        {"local": 2},
        app_state_delta={"app:count": 5},
        user_state_delta={"user:tier": "pro"},
    )
    assert updated_async["state"] == {
        "local": 2,
        "app:theme": "dark",
        "app:count": 5,
        "user:lang": "en",
        "user:tier": "pro",
    }
    with pytest.raises(ValueError, match="event_record scope") as async_scope_exc:
        await async_store.append_event_and_update_state(bad_event_record, "app-1", "user-1", "sess-1", {})
    assert str(async_scope_exc.value) == "event_record scope does not match target session arguments."
    missing_async_event: Any = {**event_record, "session_id": "missing-sess"}
    with pytest.raises(ValueError, match="not found during append_event_and_update_state") as async_missing_exc:
        await async_store.append_event_and_update_state(missing_async_event, "app-1", "user-1", "missing-sess", {})
    assert str(async_missing_exc.value) == "Session 'missing-sess' not found during append_event_and_update_state."

    missing_async = PostgresAsyncADKStore(
        cast("PostgresAsyncConfig", _InMemoryPgADKAsyncConfig(_InMemoryPostgresADKState(missing_table=True)))
    )
    assert await missing_async.get_session("app-1", "user-1", "sess-1") is None
    assert await missing_async.list_sessions("app-1", "user-1") == []
    assert await missing_async.get_events("app-1", "user-1", "sess-1") == []
    assert await missing_async.get_app_state("app-1") is None
    assert await missing_async.get_user_state("app-1", "user-1") is None
    assert await missing_async.get_metadata("k") is None


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_postgres_adk_memory_delete_by_session_owner_scoping_and_ddl(is_async_mode: bool) -> None:
    """delete_entries_by_session scopes by session_id, app_name, and user_id; memory/artifact missing tables return empty."""
    state = _InMemoryPostgresADKState()
    state.memory_rows = [
        {"id": "1", "session_id": "s1", "app_name": "app-a", "user_id": "u1"},
        {"id": "2", "session_id": "s1", "app_name": "app-a", "user_id": "u2"},
        {"id": "3", "session_id": "s1", "app_name": "app-b", "user_id": "u1"},
    ]
    adk_cfg: PostgresADKConfig = {
        "vector_index_type": "scann",
        "vector_dimensions": 256,
        "scann_num_leaves": 64,
        "scann_quantizer": "SQ8",
        "enable_bm25": True,
        "memory_use_fts": True,
    }

    if not is_async_mode:
        sync_mem = PostgresSyncADKMemoryStore(cast("PostgresSyncConfig", _InMemoryPgADKSyncConfig(state, adk_cfg)))
        sync_mem.create_tables()
        assert "VECTOR(256)" in state.scripts[-1]
        assert "USING scann (embedding)" in state.scripts[-1]
        assert "USING bm25 (content_text)" in state.scripts[-1]
        deleted = sync_mem.delete_entries_by_session("s1", "app-a", "u1")
        assert deleted == 1
        assert [row["id"] for row in state.memory_rows] == ["2", "3"]
        del_query, del_params = state.recorded[-1]
        assert "WHERE session_id = $1 AND app_name = $2 AND user_id = $3" in del_query
        assert del_params == ("s1", "app-a", "u1")

        missing_state = _InMemoryPostgresADKState(missing_table=True)
        missing_mem = PostgresSyncADKMemoryStore(cast("PostgresSyncConfig", _InMemoryPgADKSyncConfig(missing_state)))
        assert missing_mem.search_entries("hello", "app-a", "u1") == []
        missing_art = PostgresSyncADKArtifactStore(cast("PostgresSyncConfig", _InMemoryPgADKSyncConfig(missing_state)))
        assert missing_art.get_artifact("app-a", "u1", "f.txt") is None
        assert missing_art.list_artifact_keys("app-a", "u1") == []
        assert missing_art.list_artifact_versions("app-a", "u1", "f.txt") == []
        return

    async_mem = PostgresAsyncADKMemoryStore(cast("PostgresAsyncConfig", _InMemoryPgADKAsyncConfig(state, adk_cfg)))
    await async_mem.create_tables()
    assert "VECTOR(256)" in state.scripts[-1]
    assert "USING scann (embedding)" in state.scripts[-1]
    deleted_async = await async_mem.delete_entries_by_session("s1", "app-a", "u1")
    assert deleted_async == 1
    assert [row["id"] for row in state.memory_rows] == ["2", "3"]
    del_query, del_params = state.recorded[-1]
    assert "WHERE session_id = $1 AND app_name = $2 AND user_id = $3" in del_query
    assert del_params == ("s1", "app-a", "u1")

    missing_state = _InMemoryPostgresADKState(missing_table=True)
    missing_async_mem = PostgresAsyncADKMemoryStore(
        cast("PostgresAsyncConfig", _InMemoryPgADKAsyncConfig(missing_state))
    )
    assert await missing_async_mem.search_entries("hello", "app-a", "u1") == []
    missing_async_art = PostgresAsyncADKArtifactStore(
        cast("PostgresAsyncConfig", _InMemoryPgADKAsyncConfig(missing_state))
    )
    assert await missing_async_art.get_artifact("app-a", "u1", "f.txt") is None
    assert await missing_async_art.list_artifact_keys("app-a", "u1") == []
    assert await missing_async_art.list_artifact_versions("app-a", "u1", "f.txt") == []


@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
def test_postgres_adk_memory_ilike_wildcard_escaping(is_async_mode: bool) -> None:
    """Postgres non-FTS ADK memory ILIKE escapes %, _, and \\ with ESCAPE '\\'."""
    state = _InMemoryPostgresADKState()
    adk_cfg: PostgresADKConfig = {"memory_use_fts": False}
    store: Any = (
        PostgresAsyncADKMemoryStore(cast("PostgresAsyncConfig", _InMemoryPgADKAsyncConfig(state, adk_cfg)))
        if is_async_mode
        else PostgresSyncADKMemoryStore(cast("PostgresSyncConfig", _InMemoryPgADKSyncConfig(state, adk_cfg)))
    )
    built = store._build_search_sql_and_params("100%_a\\b", "app-a", "u1", 10, "user", None)
    assert built is not None
    sql, params = built
    assert "content_text ILIKE $3 ESCAPE '\\'" in sql
    assert params == ("app-a", "u1", "%100\\%\\_a\\\\b%", 10)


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
