"""Unit tests for Vertebra SQLSpec PostgreSQL adapter, sessions, and replicas."""

import contextlib
from collections.abc import Sequence
from typing import Any, ClassVar, Literal, cast
from unittest.mock import AsyncMock, Mock

import pytest
from sqlspec.core.parameters import TypedParameter

from tests._support import enter_context, settle
from tests._support.sql import TrackingStream
from tests.unit.db.adapters.postgres._doubles.ports import (
    FakeAsyncPostgresPool,
    FakePostgresCluster,
    FakeSyncPostgresPool,
)
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.adapters.postgres.types import PgJSON, PostgresQueryResult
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
from vertebra.extensions.sqlspec.adapters.databricks.driver import DatabricksAsyncDriver, DatabricksSyncDriver
from vertebra.extensions.sqlspec.adapters.datafusion.driver import DataFusionAsyncDriver, DataFusionSyncDriver
from vertebra.extensions.sqlspec.adapters.db2.driver import DB2AsyncDriver, DB2SyncDriver
from vertebra.extensions.sqlspec.adapters.mssql.driver import MSSQLAsyncDriver, MSSQLSyncDriver
from vertebra.extensions.sqlspec.adapters.mysql.driver import MySQLAsyncDriver, MySQLSyncDriver
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncConfig,
    OracleSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.oracle.driver import OracleAsyncDriver, OracleSyncDriver
from vertebra.extensions.sqlspec.adapters.postgres import (
    PostgresConnectionParams,
    PostgresDriverFeatures,
    PostgresPoolParams,
)
from vertebra.extensions.sqlspec.adapters.postgres.core import (
    build_postgres_statement_config,
    coerce_postgres_json_casts,
)
from vertebra.extensions.sqlspec.adapters.sybase.driver import SybaseAsyncDriver, SybaseSyncDriver
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver
from vertebra.typing import ImproperConfigurationError


async def test_postgres_inherits_direct_cached_calls(mode: Literal["sync", "async"]) -> None:
    """The PostgreSQL adapter registers the native pair without a cursor wrapper."""
    is_async = mode == "async"
    driver_type = SQLSpecPostgresAsyncDriver if is_async else SQLSpecPostgresSyncDriver
    base = BaseAsyncDriver if is_async else BaseSyncDriver
    native = Mock(spec=["execute_with_description", "execute_dml", "cursor"])
    make_call = AsyncMock if is_async else Mock
    native.execute_with_description = make_call(return_value=([(7,)], ("n",)))
    native.execute_dml = make_call(return_value=(2, None))
    driver = driver_type(native)
    assert driver_type._cache_hit_callables is base._cache_hit_callables
    fetch, dml, *_ = driver._cache_hit_state
    assert fetch is native.execute_with_description
    assert dml is native.execute_dml
    assert await settle(mode, fetch("SELECT 7 AS n", ())) == ([(7,)], ("n",))
    assert await settle(mode, dml("UPDATE t SET n = 7", ())) == (2, None)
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


@pytest.mark.parametrize("raise_on_exit", [False, True], ids=["clean-exit", "error-exit"])
async def test_postgres_configs_distinct_sessions_stream_close_and_reset_on_release(
    mode: Literal["sync", "async"],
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
    native_cls: type[Any] = AsyncPostgreSQLDriver if mode == "async" else SyncPostgreSQLDriver
    pool_cls: type[Any] = FakeAsyncPostgresPool if mode == "async" else FakeSyncPostgresPool
    cfg_cls: type[Any] = PostgresAsyncConfig if mode == "async" else PostgresSyncConfig
    driver_cls: type[Any] = SQLSpecPostgresAsyncDriver if mode == "async" else SQLSpecPostgresSyncDriver

    native = native_cls(PostgreSQLConfig(dsn="postgresql://localhost:5432/app"), pool=pool_cls(cluster))
    cfg = cfg_cls(
        conn_params,
        pool_config=pool_params,
        connection_instance=native,
        share_pool=False,
        driver_features=features,
    )
    assert cfg.driver_config.max_prepared_statements == 64
    assert cfg.driver_config.max_size == 4
    assert cfg.driver_config.session_gucs.get("TimeZone") == "UTC"

    stream = TrackingStream()
    with pytest.raises(RuntimeError, match="session failure") if raise_on_exit else contextlib.nullcontext():
        async with enter_context(mode, cfg.provide_session()) as d1, enter_context(mode, cfg.provide_session()) as d2:
            assert d1 is not d2
            assert isinstance(d1, driver_cls)
            d1._register_open_stream(stream)
            await settle(mode, d1.begin())
            assert d1.connection.in_transaction is True
            if raise_on_exit:
                raise RuntimeError("session failure")
    assert stream.closed_errors == [raise_on_exit]
    assert d1.connection is not native and d2.connection is not native
    assert native.in_transaction is False
    assert sum(1 for sql, _, _ in cluster.recorded_queries if sql == "RESET ALL") == 2

    async with enter_context(mode, cfg.provide_connection()) as conn:
        assert conn is native
        await settle(mode, conn.begin())
        assert conn.in_transaction is True
    assert native.in_transaction is False
    assert sum(1 for sql, _, _ in cluster.recorded_queries if sql == "RESET ALL") == 3
    await settle(mode, cfg.close())


async def test_postgres_provide_session_and_connection_forward_args_and_route_replicas(
    mode: Literal["sync", "async"],
) -> None:
    """PostgresSyncConfig and PostgresAsyncConfig forward session/connection kwargs, route replicas, and preserve direct state."""
    primary_cluster = _ResettableFakePostgresCluster()
    replica_cluster = _ResettableFakePostgresCluster()
    primary_cluster._conn.execute("CREATE TABLE pg_routes (id INTEGER)")
    replica_cluster._conn.execute("CREATE TABLE pg_routes (id INTEGER)")
    replica_cluster._conn.execute("INSERT INTO pg_routes VALUES (99)")
    replica_cluster._conn.commit()

    features: PostgresDriverFeatures = {"reset_session_on_release": True, "pooler_mode": "transaction"}
    spy_ctx: type[Any] = _PostgresForwardingSpyAsyncContext if mode == "async" else _PostgresForwardingSpySyncContext
    cfg_cls: type[Any] = PostgresAsyncConfig if mode == "async" else PostgresSyncConfig
    native_cls: type[Any] = AsyncPostgreSQLDriver if mode == "async" else SyncPostgreSQLDriver
    pool_cls: type[Any] = FakeAsyncPostgresPool if mode == "async" else FakeSyncPostgresPool
    spy_ctx.recorded = []

    spy_cls: Any = type(
        "_SpyPostgresConfig",
        (cfg_cls,),
        {"__slots__": (), "_session_context_class": spy_ctx, "_connection_context_class": spy_ctx},
    )
    spy_cfg = spy_cls(dsn="postgresql://primary.internal:6432/app", share_pool=False)
    async with enter_context(mode, spy_cfg.provide_session("read-only", timeout=12)) as sess_val:
        assert str(sess_val) == f"forwarded-{mode}"
    async with enter_context(mode, spy_cfg.provide_connection("direct", isolation="REPEATABLE READ")) as conn_val:
        assert str(conn_val) == f"forwarded-{mode}"
    assert spy_ctx.recorded[0][0] == ("read-only",)
    assert spy_ctx.recorded[0][1]["timeout"] == 12
    assert spy_ctx.recorded[1][0] == ("direct",)
    assert spy_ctx.recorded[1][1]["isolation"] == "REPEATABLE READ"

    primary_native = native_cls(
        PostgreSQLConfig(
            dsn="postgresql://pgbouncer.internal:6432/app",
            direct_dsn="postgresql://primary-direct.internal:5432/app",
            pooler_mode="transaction",
        ),
        pool=pool_cls(primary_cluster),
    )
    replica_native = native_cls(
        PostgreSQLConfig(
            dsn="postgresql://replica-pooler.internal:6432/app",
            direct_dsn="postgresql://replica-direct.internal:5432/app",
            pooler_mode="transaction",
        ),
        pool=pool_cls(replica_cluster),
    )
    replica_cfg = cfg_cls(
        replica_native.config,
        connection_instance=replica_native,
        share_pool=False,
        is_replica=True,
        driver_features=features,
    )
    primary_cfg = cfg_cls(
        primary_native.config,
        connection_instance=primary_native,
        share_pool=False,
        replicas=[replica_cfg],
        driver_features=features,
    )
    async with enter_context(mode, primary_cfg.provide_replica_session()) as rep_driver:
        assert await settle(mode, rep_driver.select("SELECT id FROM pg_routes")) == [{"id": 99}]
    assert len(primary_cluster.recorded_queries) == 0

    routing = primary_cfg.provide_routing_session()
    assert await settle(mode, routing.select("SELECT id FROM pg_routes")) == [{"id": 99}]
    await settle(mode, routing.execute("INSERT INTO pg_routes VALUES ($1)", 7))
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
    await settle(mode, primary_cfg.close())


@pytest.mark.parametrize("engine", ["postgres", "oracle"])
async def test_postgres_and_oracle_session_cleanup_surfaces_rollback_and_chains_notes(
    engine: str,
    mode: Literal["sync", "async"],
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
                raise RuntimeError(f"{engine} {mode} rollback boom")
            self.in_transaction = False

        def close(self) -> None:
            return None

    class _AsyncRollbackConn:
        def __init__(self, *, fail_rollback: bool) -> None:
            self._inner = _SyncRollbackConn(fail_rollback=fail_rollback)

        @property
        def in_transaction(self) -> bool:
            return self._inner.in_transaction

        @property
        def rollbacks(self) -> int:
            return self._inner.rollbacks

        async def begin(self) -> None:
            self._inner.begin()

        async def rollback(self) -> None:
            self._inner.rollback()

        async def close(self) -> None:
            return None

    conn_cls: type[Any] = _AsyncRollbackConn if mode == "async" else _SyncRollbackConn

    def _build_config(conn: Any) -> Any:
        if engine == "postgres":
            cfg_cls: type[Any] = PostgresAsyncConfig if mode == "async" else PostgresSyncConfig
            return cfg_cls(
                {"dsn": "postgresql://localhost:5432/app"},
                connection_instance=conn,
                share_pool=False,
                driver_features={"reset_session_on_release": True},
            )
        ora_cls: type[Any] = OracleAsyncConfig if mode == "async" else OracleSyncConfig
        return ora_cls(
            {
                "host": "ora.internal",
                "port": 1521,
                "service_name": "FREEPDB1",
                "user": "app_user",
                "password": "test-token-placeholder",
            },
            connection_instance=conn,
            share_pool=False,
            driver_features={"reset_session_on_release": True},
        )

    clean_conn = conn_cls(fail_rollback=False)
    async with enter_context(mode, _build_config(clean_conn).provide_session()) as clean_drv:
        await settle(mode, clean_drv.begin())
    assert clean_conn.rollbacks == 1 and clean_conn.in_transaction is False

    with pytest.raises(RuntimeError, match=f"{engine} {mode} rollback boom") as rb_exc_info:
        async with enter_context(mode, _build_config(conn_cls(fail_rollback=True)).provide_session()) as fail_drv:
            await settle(mode, fail_drv.begin())
    assert any(expected_label in note for note in (rb_exc_info.value.__notes__ or []))

    with pytest.raises(ValueError, match="body boom") as body_exc_info:
        async with enter_context(mode, _build_config(conn_cls(fail_rollback=True)).provide_session()) as body_drv:
            await settle(mode, body_drv.begin())
            raise ValueError("body boom")
    assert any(
        expected_label in note and f"{engine} {mode} rollback boom" in note
        for note in (body_exc_info.value.__notes__ or [])
    )


_OMITTED_STRATEGY: Any = object()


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
    mode: Literal["sync", "async"],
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
    native_cls: type[Any] = AsyncPostgreSQLDriver if mode == "async" else SyncPostgreSQLDriver
    pool_cls: type[Any] = FakeAsyncPostgresPool if mode == "async" else FakeSyncPostgresPool
    cfg_cls: type[Any] = PostgresAsyncConfig if mode == "async" else PostgresSyncConfig

    native = native_cls(pg_config, pool=pool_cls(cluster))
    cfg = cfg_cls(
        pg_config,
        connection_instance=native,
        share_pool=False,
        driver_features=cast("PostgresDriverFeatures", features),
    )
    assert cfg.driver_features.get("session_reset_statement") == expected_sql

    async with enter_context(mode, cfg.provide_session()) as driver:
        await settle(mode, driver.begin())
        assert driver.connection.in_transaction is True
    assert native.in_transaction is False

    async with enter_context(mode, cfg.provide_connection()) as conn:
        await settle(mode, conn.begin())
        assert conn.in_transaction is True
    assert native.in_transaction is False

    reset_queries = [q for q, _, _ in cluster.recorded_queries if q in ("RESET ALL", "DISCARD ALL")]
    assert reset_queries == ([] if expected_sql is None else [expected_sql, expected_sql])

    for derived in (
        cfg.derive_direct_config(),
        cfg.derive_pool(max_size=8),
        cfg.derive_pool(dsn="postgresql://replica.internal:5432/app"),
    ):
        assert "session_reset_statement" in derived.driver_features
        assert derived.driver_features["session_reset_statement"] == expected_sql
    await settle(mode, cfg.close())


@pytest.mark.parametrize("invalid_statement", ["", "RESET", "DISCARD", "SELECT 1", 123, True])
def test_postgres_session_reset_statement_rejects_invalid_values(
    mode: Literal["sync", "async"],
    invalid_statement: Any,
) -> None:
    """Invalid session_reset_statement values raise ImproperConfigurationError during config init and derivation."""
    config_cls: type[PostgresSyncConfig | PostgresAsyncConfig] = (
        PostgresAsyncConfig if mode == "async" else PostgresSyncConfig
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


@pytest.mark.parametrize(
    "engine_name",
    ["postgres", "mysql", "mssql", "db2", "sybase", "databricks", "datafusion", "oracle"],
)
async def test_newly_enabled_engines_hit_raw_select_executor(
    mode: Literal["sync", "async"],
    engine_name: str,
) -> None:
    """Verify warm `select()` and `select_one()` hit `_raw_select_executor` on all 8 newly enabled engines."""
    drivers: dict[str, tuple[type[Any], type[Any]]] = {
        "postgres": (SQLSpecPostgresSyncDriver, SQLSpecPostgresAsyncDriver),
        "mysql": (MySQLSyncDriver, MySQLAsyncDriver),
        "mssql": (MSSQLSyncDriver, MSSQLAsyncDriver),
        "db2": (DB2SyncDriver, DB2AsyncDriver),
        "sybase": (SybaseSyncDriver, SybaseAsyncDriver),
        "databricks": (DatabricksSyncDriver, DatabricksAsyncDriver),
        "datafusion": (DataFusionSyncDriver, DataFusionAsyncDriver),
        "oracle": (OracleSyncDriver, OracleAsyncDriver),
    }
    is_async = mode == "async"
    driver_cls = drivers[engine_name][1 if is_async else 0]
    assert driver_cls._enable_raw_select_executor is True

    class _RawSelectCursor:
        def __init__(self) -> None:
            self.description = (("n", None, None, None, None, None, None),)
            self.rowcount = 1
            self.lastrowid = None

        def execute(self, _sql: str, _params: Any = None) -> None:
            return None

        def fetchall(self) -> list[tuple[int]]:
            return [(7,)]

        def close(self) -> None:
            return None

    class _AsyncRawSelectCursor:
        def __init__(self) -> None:
            self.description = (("n", None, None, None, None, None, None),)
            self.rowcount = 1
            self.lastrowid = None

        async def execute(self, _sql: str, _params: Any = None) -> None:
            return None

        async def fetchall(self) -> list[tuple[int]]:
            return [(7,)]

        async def close(self) -> None:
            return None

    class _SyncNative:
        def execute_with_description(
            self, _sql: str, _params: Any = (), *, list_names: bool = False
        ) -> tuple[list[tuple[int]], tuple[str] | list[str]]:
            return ([(7,)], ["n"] if list_names else ("n",))

        def execute_dml(self, _sql: str, _params: Any = ()) -> tuple[int, None]:
            return (1, None)

        def cursor(self) -> _RawSelectCursor:
            return _RawSelectCursor()

        def checkout_cursor(self) -> Any:
            @contextlib.contextmanager
            def _ctx() -> Any:
                yield _RawSelectCursor()

            return _ctx()

    class _AsyncNative:
        async def execute_with_description(
            self, _sql: str, _params: Any = (), *, list_names: bool = False
        ) -> tuple[list[tuple[int]], tuple[str] | list[str]]:
            return ([(7,)], ["n"] if list_names else ("n",))

        async def execute_dml(self, _sql: str, _params: Any = ()) -> tuple[int, None]:
            return (1, None)

        def cursor(self) -> _AsyncRawSelectCursor:
            return _AsyncRawSelectCursor()

        def checkout_cursor(self) -> Any:
            @contextlib.asynccontextmanager
            async def _ctx() -> Any:
                yield _AsyncRawSelectCursor()

            return _ctx()

    driver = driver_cls(_AsyncNative() if is_async else _SyncNative())
    assert driver._raw_select_executor is not None
    raw_hits = 0
    orig_raw = driver._raw_select_executor

    if is_async:

        async def _counting_raw(*args: Any, **kwargs: Any) -> Any:
            nonlocal raw_hits
            raw_hits += 1
            return await orig_raw(*args, **kwargs)

        driver._raw_select_executor = _counting_raw
    else:

        def _counting_raw_sync(*args: Any, **kwargs: Any) -> Any:
            nonlocal raw_hits
            raw_hits += 1
            return orig_raw(*args, **kwargs)

        driver._raw_select_executor = _counting_raw_sync

    sql = "SELECT 7 AS n"
    assert await settle(mode, driver.select(sql)) == [{"n": 7}]
    assert await settle(mode, driver.select(sql)) == [{"n": 7}]
    assert await settle(mode, driver.select_one(sql)) == {"n": 7}
    assert raw_hits == 2


@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        ([], PgJSON([])),
        ((1, 2), PgJSON((1, 2))),
        (True, PgJSON(True)),
        (42, PgJSON(42)),
        (3.5, PgJSON(3.5)),
        ({"a": (1, 2)}, PgJSON({"a": (1, 2)})),
        ('{"already": true}', '{"already": true}'),
        (None, None),
    ],
)
def test_postgres_json_cast_and_typed_parameter_coercion(raw_value: Any, expected: Any) -> None:
    """PostgreSQL JSON/JSONB casts and TypedParameter coercions wrap containers and scalars in PgJSON."""
    coerced = coerce_postgres_json_casts([raw_value, "plain"], {1: "JSONB"})
    assert coerced == [expected, "plain"]
    many_coerced = coerce_postgres_json_casts([[raw_value, "plain"]], {1: "JSON"}, is_many=True)
    assert many_coerced == [[expected, "plain"]]
    stmt_cfg = build_postgres_statement_config()
    type_map = stmt_cfg.parameter_config.type_coercion_map or {}
    unwrap = type_map[TypedParameter]
    assert unwrap(TypedParameter(raw_value, type(raw_value), semantic_name="JSONB")) == expected
