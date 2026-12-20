"""Unit tests for tenant isolation predicates, RLS session GUC helpers, and SQLSpec adapter bindings."""

import asyncio
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Literal

import pytest

from tests._support import settle
from tests.unit.db.adapters.postgres._doubles.ports import (
    FakeAsyncPostgresPool,
    FakeDirectClientFactory,
    FakePostgresCluster,
    FakeSyncPostgresPool,
)
from vertebra.db import TenantScopeConfig
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.adapters.postgres.core import PostgreSQLCore
from vertebra.db.driver import NotSupportedError
from vertebra.db.rls import AsyncTenantConnectionScope
from vertebra.extensions.sqlspec.adapters import (
    OracleAsyncDriver,
    OracleSyncDriver,
    PostgresAsyncConfig,
    PostgresAsyncDriver,
    PostgresSyncConfig,
    SQLiteAsyncConfig,
    SQLiteSyncConfig,
    TenantPredicate,
)
from vertebra.extensions.sqlspec.adapters.postgres import PostgresSyncDriver

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


def test_rls_planner_unfenced_predicate_and_session_guc() -> None:
    """Tenant fragments use ANSI casts while PostgreSQL owns session SQL."""
    scope = TenantScopeConfig(setting_name="app.tenant_id", tenant_column="org_id", parameter_cast="UUID")
    predicate = TenantPredicate(table_alias="o", tenant_value="tenant-123", config=scope)
    assert predicate.column_reference() == "o.org_id"
    assert predicate.to_sql_fragment() == "o.org_id = CAST(? AS UUID)"
    assert PostgreSQLCore.build_tenant_predicate_sql(predicate, param_index=2) == "o.org_id = $2::UUID"
    assert PostgreSQLCore.build_session_guc_sql("tenant-123", scope) == (
        "SELECT set_config($1, $2, $3)",
        ("app.tenant_id", "tenant-123", True),
    )
    plain = TenantPredicate(tenant_value="t1")
    assert plain.column_reference() == "tenant_id"
    assert plain.to_sql_fragment(":tenant_id") == "tenant_id = :tenant_id"
    assert PostgreSQLCore.build_tenant_predicate_sql(plain) == "tenant_id = $1"
    scope_cls: Any = TenantScopeConfig
    with pytest.raises(TypeError):
        scope_cls(guc_name="app.tenant_id")


@pytest.mark.parametrize("bad", ["o; DROP", "a.b", ""])
def test_tenant_scope_config_rejects_invalid_identifiers(bad: str) -> None:
    """Injected, qualified, and empty identifiers are rejected for tenant columns and parameter casts."""
    with pytest.raises(ValueError):
        TenantScopeConfig(tenant_column=bad)
    with pytest.raises(ValueError):
        TenantScopeConfig(parameter_cast=bad)


@pytest.mark.parametrize("bad", ["o; DROP", "a.b"])
def test_tenant_predicate_rejects_invalid_table_alias(bad: str) -> None:
    """Injected and qualified table aliases are rejected before SQL fragments are built."""
    with pytest.raises(ValueError):
        TenantPredicate(table_alias=bad, tenant_value="t1")


def test_postgres_sync_rls_predicate_binds_with_native_dollar_pool() -> None:
    """The SQLSpec RLS predicate binds its session setter with $1..$3 placeholders."""
    cluster = FakePostgresCluster()
    driver = SyncPostgreSQLDriver(
        pool=FakeSyncPostgresPool(cluster),
        client_factory=FakeDirectClientFactory(cluster),
    )
    try:
        adapter = PostgresSyncDriver(driver)
        assert adapter.apply_tenant_predicate(TenantPredicate(tenant_value="tenant-1")) == "tenant_id = $1"
        sql, parameters, _ = cluster.recorded_queries[0]
        assert sql.casefold() == "select set_config($1, $2, $3)"
        assert parameters == ("app.tenant_id", "tenant-1", True)
    finally:
        driver.close()


def test_postgres_sync_rls_predicate_propagates_session_setter_failure() -> None:
    """A refused RLS session setter propagates the original driver error after binding the statement."""
    cluster = FakePostgresCluster()
    failure = RuntimeError("external session setter refused")
    orig_execute_sql = cluster.execute_sql

    def _failing_execute(sql: str, parameters: Any, **kwargs: Any) -> Any:
        cluster.recorded_queries.append((sql, tuple(parameters or ()), kwargs.get("timeout")))
        raise failure

    _ = orig_execute_sql
    cluster.__dict__["execute_sql"] = _failing_execute
    driver = SyncPostgreSQLDriver(pool=FakeSyncPostgresPool(cluster))
    try:
        adapter = PostgresSyncDriver(driver)
        with pytest.raises(RuntimeError) as raised:
            adapter.apply_tenant_predicate(TenantPredicate(tenant_value="tenant-1"))
        assert raised.value is failure
        sql, parameters, _ = cluster.recorded_queries[0]
        assert sql.casefold() == "select set_config($1, $2, $3)"
        assert parameters == ("app.tenant_id", "tenant-1", True)
    finally:
        driver.close()


class _MockLeaseGrant:
    __slots__ = ("_broker", "generation", "slot_index")

    def __init__(self, broker: "_MockBroker | None" = None, slot_index: int = 0, generation: int = 1) -> None:
        self._broker = broker
        self.slot_index = slot_index
        self.generation = generation

    def release(self) -> None:
        if self._broker is not None:
            self._broker.release(self.slot_index, self.generation)


class _MockStatementEntry:
    __slots__ = ("compiled_sql", "param_count", "param_plan")

    def __init__(self, param_count: int, compiled_sql: bytes, param_plan: bytes) -> None:
        self.param_count = param_count
        self.compiled_sql = compiled_sql
        self.param_plan = param_plan


class _MockStatementCache:
    def __init__(self) -> None:
        self.entries: dict[tuple[int, bytes], _MockStatementEntry] = {}
        self.hits: int = 0
        self.misses: int = 0

    def lookup(self, dialect_tag: int, raw_sql: object) -> _MockStatementEntry | None:
        if not isinstance(raw_sql, bytes):
            msg = "raw_sql must be bytes"
            raise TypeError(msg)
        key = (dialect_tag, raw_sql)
        if key in self.entries:
            self.hits += 1
            return self.entries[key]
        self.misses += 1
        return None

    def insert(
        self,
        dialect_tag: int,
        raw_sql: object,
        param_count: int,
        compiled_sql: bytes,
        param_plan: bytes,
    ) -> bool:
        if not isinstance(raw_sql, bytes):
            msg = "raw_sql must be bytes"
            raise TypeError(msg)
        self.entries[(dialect_tag, raw_sql)] = _MockStatementEntry(param_count, compiled_sql, param_plan)
        return True


class _MockBroker:
    def __init__(self) -> None:
        self.acquired: int = 0
        self.released: int = 0
        self._statement_cache = _MockStatementCache()

    def acquire(
        self,
        *,
        bind_key: str | None = "default",
        worker_id: int | None = None,
    ) -> _MockLeaseGrant:
        _ = (bind_key, worker_id)
        self.acquired += 1
        return _MockLeaseGrant(self, slot_index=0, generation=self.acquired)

    def release(self, slot_index: int, generation: int) -> bool:
        _ = (slot_index, generation)
        self.released += 1
        return True

    def quarantine(self, lease: Any, /) -> None:
        _ = lease

    def statement_cache(self) -> _MockStatementCache:
        return self._statement_cache


class _OracleSessionPort:
    """Native port stub recording Oracle session calls for SQLSpec adapter tests."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    def execute(self, sql: str, parameters: Any = None) -> int:
        """Record the statement and its parameters and report zero affected rows."""
        self.calls.append((sql, parameters))
        return 0

    def close(self) -> None:
        """Release nothing; the stub holds no resources."""


class _AsyncOracleSessionPort:
    """Async native port stub recording Oracle session calls for SQLSpec adapter tests."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    async def execute(self, sql: str, parameters: Any = None) -> int:
        """Record the statement and its parameters and report zero affected rows."""
        self.calls.append((sql, parameters))
        return 0

    async def close(self) -> None:
        """Release nothing; the stub holds no resources."""


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_tenant_predicate_raises_when_guc_set_fails(mode: Literal["sync", "async"]) -> None:
    """A failing tenant GUC SET propagates instead of returning an unenforced predicate."""

    @asynccontextmanager
    async def _sync_cm(cm: Any) -> "AsyncIterator[Any]":
        with cm as value:
            yield value

    config_cls: Any = {"sync": SQLiteSyncConfig, "async": SQLiteAsyncConfig}[mode]
    config = config_cls(path=":memory:")
    predicate = TenantPredicate(table_alias="t", tenant_value="acme")
    try:
        session_cm = config.provide_session() if mode == "async" else _sync_cm(config.provide_session())
        async with session_cm as session:
            with pytest.raises(NotSupportedError):
                await settle(mode, session.apply_tenant_predicate(predicate))
    finally:
        await settle(mode, config.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("engine", ["postgres", "oracle"])
async def test_tenant_session_setting_preserves_failure_identity(
    mode: Literal["sync", "async"],
    engine: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Supported adapter session-setting errors escape unchanged across sync and async drivers."""
    native_cls: Any = {
        ("sync", "postgres"): SyncPostgreSQLDriver,
        ("async", "postgres"): AsyncPostgreSQLDriver,
        ("sync", "oracle"): _OracleSessionPort,
        ("async", "oracle"): _AsyncOracleSessionPort,
    }[(mode, engine)]
    adapter_cls: Any = {
        ("sync", "postgres"): PostgresSyncDriver,
        ("async", "postgres"): PostgresAsyncDriver,
        ("sync", "oracle"): OracleSyncDriver,
        ("async", "oracle"): OracleAsyncDriver,
    }[(mode, engine)]
    native = native_cls()
    failure = RuntimeError("session setting refused")

    def sync_fail(*args: object, **kwargs: object) -> int:
        raise failure

    async def async_fail(*args: object, **kwargs: object) -> int:
        raise failure

    monkeypatch.setattr(type(native), "execute", async_fail if mode == "async" else sync_fail)
    adapter = adapter_cls(native)
    try:
        with pytest.raises(RuntimeError) as raised:
            await settle(mode, adapter.apply_tenant_predicate(TenantPredicate(table_alias="t", tenant_value="acme")))
        assert raised.value is failure
    finally:
        await settle(mode, native.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("config_defaults", [False, True])
async def test_postgresql_tenant_session_prepares_numeric_binds(
    mode: Literal["sync", "async"],
    config_defaults: bool,
) -> None:
    """The native PostgreSQL port receives $N numeric binds and the exact session values."""
    native_cls: Any = {"sync": SyncPostgreSQLDriver, "async": AsyncPostgreSQLDriver}[mode]
    pool_cls: Any = {"sync": FakeSyncPostgresPool, "async": FakeAsyncPostgresPool}[mode]
    config_cls: Any = {"sync": PostgresSyncConfig, "async": PostgresAsyncConfig}[mode]
    adapter_cls: Any = {"sync": PostgresSyncDriver, "async": PostgresAsyncDriver}[mode]
    cluster = FakePostgresCluster()
    native = native_cls(
        PostgreSQLConfig(dsn="postgresql://localhost:5432/app"),
        pool=pool_cls(cluster),
    )
    config = config_cls(native.config, broker=_MockBroker(), share_pool=False)
    adapter = adapter_cls(native, statement_config=config.statement_config if config_defaults else None)
    try:
        result = await settle(
            mode, adapter.apply_tenant_predicate(TenantPredicate(table_alias="o", tenant_value="acme"))
        )
        assert result == "o.tenant_id = $1"
        assert len(cluster.recorded_queries) == 1
        sql, params, _ = cluster.recorded_queries[0]
        assert sql.casefold() == "select set_config($1, $2, $3)"
        assert params == ("app.tenant_id", "acme", True)
    finally:
        await settle(mode, native.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_tenant_predicate_sets_session_identifier_through_native_port(
    mode: Literal["sync", "async"],
) -> None:
    """Oracle SQLSpec drivers execute DBMS_SESSION.SET_IDENTIFIER against their native ports."""
    port_cls: Any = {"sync": _OracleSessionPort, "async": _AsyncOracleSessionPort}[mode]
    adapter_cls: Any = {"sync": OracleSyncDriver, "async": OracleAsyncDriver}[mode]
    port = port_cls()
    adapter = adapter_cls(port)
    assert await settle(
        mode, adapter.apply_tenant_predicate(TenantPredicate(table_alias="o", tenant_value="acme"))
    ) == ("o.tenant_id = :tenant_id")
    assert port.calls == [
        (
            "BEGIN DBMS_SESSION.SET_IDENTIFIER(:value); END;",
            {"value": "acme"},
        )
    ]


async def test_async_tenant_connection_scope_shields_exit_on_cancellation() -> None:
    """Cancelling inside AsyncTenantConnectionScope awaits exit_tenant_scope to completion before propagating."""
    entered = asyncio.Event()
    exit_started = asyncio.Event()
    allow_exit_finish = asyncio.Event()
    exit_completed = False
    evict_called = False

    class _SlowResetDriver:
        async def enter_tenant_scope(self, tenant_value: str, config: TenantScopeConfig) -> object:
            _ = (tenant_value, config)
            return None

        async def exit_tenant_scope(self, config: TenantScopeConfig) -> object:
            nonlocal exit_completed
            _ = config
            exit_started.set()
            await allow_exit_finish.wait()
            exit_completed = True
            return None

        async def evict_connection(self) -> object:
            nonlocal evict_called
            evict_called = True
            return None

    async def _run_scope() -> None:
        async with AsyncTenantConnectionScope(_SlowResetDriver(), "tenant-a"):
            entered.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(_run_scope())
    await entered.wait()
    task.cancel()
    await exit_started.wait()
    task.cancel()
    allow_exit_finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert exit_completed is True
    assert evict_called is False


async def test_async_tenant_connection_scope_shields_evict_when_reset_fails_under_cancel() -> None:
    """When exit_tenant_scope fails during cancellation, evict_connection still runs to completion under shield."""
    entered = asyncio.Event()
    evict_started = asyncio.Event()
    allow_evict_finish = asyncio.Event()
    evict_completed = False

    class _FailingResetDriver:
        async def enter_tenant_scope(self, tenant_value: str, config: TenantScopeConfig) -> object:
            _ = (tenant_value, config)
            return None

        async def exit_tenant_scope(self, config: TenantScopeConfig) -> object:
            _ = config
            raise RuntimeError("reset failed")

        async def evict_connection(self) -> object:
            nonlocal evict_completed
            evict_started.set()
            await allow_evict_finish.wait()
            evict_completed = True
            return None

    async def _run_scope() -> None:
        async with AsyncTenantConnectionScope(_FailingResetDriver(), "tenant-b"):
            entered.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(_run_scope())
    await entered.wait()
    task.cancel()
    await evict_started.wait()
    task.cancel()
    allow_evict_finish.set()
    with pytest.raises(RuntimeError, match="reset failed") as exc_info:
        await task
    assert isinstance(exc_info.value.__cause__, asyncio.CancelledError)
    assert evict_completed is True
