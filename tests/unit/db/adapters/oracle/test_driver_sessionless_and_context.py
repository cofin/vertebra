"""Unit tests for Oracle session context, tenant scope, SQLSpec compile stack, and sessionless lifecycle."""

import asyncio
import inspect
from collections.abc import Mapping, Sequence
from typing import Any, Literal, cast

import pytest
from sqlspec import StatementStack
from sqlspec.core.parameters import ParameterStyle

from tests._support import settle
from tests._support.sql_adapters.oracle import (
    AsyncDriverDouble,
    StubAsyncOracleClient,
    StubAsyncOraclePool,
    StubSyncOracleClient,
    StubSyncOraclePool,
    SyncDriverDouble,
    reserve_closed_local_port,
)
from vertebra.db.adapters.oracle import (
    AsyncOracleDriver,
    AsyncOraclePool,
    SyncOracleDriver,
    SyncOraclePool,
)
from vertebra.db.adapters.oracle import _native as _oracle
from vertebra.db.adapters.oracle.config import (
    OracleConfig,
)
from vertebra.db.adapters.oracle.core import OracleCore
from vertebra.db.driver import (
    ConnectionFailure,
    InterfaceError,
    OperationalError,
)
from vertebra.db.rls import AsyncTenantConnectionScope, SyncTenantConnectionScope, TenantPredicate, TenantScopeConfig
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncConfig,
    OracleAsyncDriver,
    OracleSyncConfig,
    OracleSyncDriver,
)
from vertebra.typing import ImproperConfigurationError


def test_sync_oracle_driver_session_context_only_tracked_when_flagged(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify track_session_context_sql runs only when cursor.touches_session_context is true."""
    stub = StubSyncOracleClient()
    stub.queued_results.extend(
        [
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1),
            _oracle.OracleQueryResult([], [], rowcount=2),
            _oracle.OracleQueryResult([], [], rowcount=0),
        ]
    )
    tracked_calls: list[tuple[str, Any]] = []
    original_track = OracleCore.track_session_context_sql

    def _spy_track(
        session_context: dict[tuple[str, str], str],
        sql: str,
        parameters: Any,
    ) -> None:
        tracked_calls.append((sql, parameters))
        original_track(session_context, sql, parameters)

    monkeypatch.setattr(OracleCore, "track_session_context_sql", staticmethod(_spy_track))

    driver = SyncOracleDriver(client=stub)
    assert driver.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
    assert driver.execute("UPDATE items SET n = 1") == 2
    assert tracked_calls == []

    driver.execute("BEGIN DBMS_SESSION.SET_IDENTIFIER(:value); END;", {"value": "tenant-42"})
    assert len(tracked_calls) == 1
    assert driver._session_context[("USERENV", "CLIENT_IDENTIFIER")] == "tenant-42"
    driver.close()


def test_async_oracle_driver_session_context_tracking_and_plain_dml(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify async execute tracks DBMS_SESSION.SET_IDENTIFIER and skips tracking on plain DML."""

    async def _run() -> None:
        stub = StubAsyncOracleClient()
        driver = AsyncOracleDriver(client=stub)

        await driver.execute(
            "BEGIN DBMS_SESSION.SET_IDENTIFIER(:value); END;",
            {"value": "tenant-42"},
        )
        assert driver._session_context[("USERENV", "CLIENT_IDENTIFIER")] == "tenant-42"

        track_calls: list[str] = []
        original_track = OracleCore.track_session_context_sql

        def _spy_track(session_context: dict[tuple[str, str], str], sql: str, params: Any) -> None:
            track_calls.append(sql)
            original_track(session_context, sql, params)

        monkeypatch.setattr(OracleCore, "track_session_context_sql", staticmethod(_spy_track))
        assert await driver.execute("UPDATE items SET n = 1") == 1
        assert track_calls == []
        await driver.close()

    asyncio.run(_run())


def test_oracle_core_build_session_and_clear_context_set_identifier_default() -> None:
    """Verify default USERENV namespace builds DBMS_SESSION.SET_IDENTIFIER and CLEAR_IDENTIFIER."""
    cfg = OracleConfig()
    assert cfg.context_namespace == "USERENV"
    assert cfg.context_package_proc is None
    assert cfg.context_clear_proc is None

    set_sql, set_params = OracleCore.build_session_context_sql("acme-42")
    assert set_sql == "BEGIN DBMS_SESSION.SET_IDENTIFIER(:value); END;"
    assert set_params == {"value": "acme-42"}

    clear_sql, clear_params = OracleCore.build_clear_context_sql()
    assert clear_sql == "BEGIN DBMS_SESSION.CLEAR_IDENTIFIER; END;"
    assert clear_params == {}


def test_oracle_core_build_session_and_clear_context_trusted_package() -> None:
    """Verify trusted context package procedures and custom namespaces build parameterized PL/SQL blocks."""
    scope_cfg = TenantScopeConfig(setting_name="app.tenant_id")
    set_sql, set_params = OracleCore.build_session_context_sql(
        "acme-42",
        scope_cfg,
        namespace="VERTEBRA_CTX",
        context_package_proc="APP_SEC.CTX_PKG.SET_ATTR",
    )
    assert set_sql == "BEGIN APP_SEC.CTX_PKG.SET_ATTR(:namespace, :attribute, :value); END;"
    assert set_params == {"namespace": "VERTEBRA_CTX", "attribute": "tenant_id", "value": "acme-42"}

    clear_sql, clear_params = OracleCore.build_clear_context_sql(
        scope_cfg,
        namespace="VERTEBRA_CTX",
        context_clear_proc="APP_SEC.CTX_PKG.CLEAR_ATTR",
    )
    assert clear_sql == "BEGIN APP_SEC.CTX_PKG.CLEAR_ATTR(:namespace, :attribute); END;"
    assert clear_params == {"namespace": "VERTEBRA_CTX", "attribute": "tenant_id"}

    direct_sql, direct_params = OracleCore.build_session_context_sql(
        "acme-42",
        scope_cfg,
        namespace="VERTEBRA_CTX",
    )
    assert direct_sql == "BEGIN DBMS_SESSION.SET_CONTEXT(:namespace, :attribute, :value); END;"
    assert direct_params == {"namespace": "VERTEBRA_CTX", "attribute": "tenant_id", "value": "acme-42"}

    direct_clear_sql, direct_clear_params = OracleCore.build_clear_context_sql(
        scope_cfg,
        namespace="VERTEBRA_CTX",
    )
    assert direct_clear_sql == "BEGIN DBMS_SESSION.CLEAR_CONTEXT(:namespace, NULL, :attribute); END;"
    assert direct_clear_params == {"namespace": "VERTEBRA_CTX", "attribute": "tenant_id"}


@pytest.mark.parametrize(
    "bad_proc",
    [
        "PKG.PROC; DROP USER system",
        "PKG.PROC()",
        "PKG.PROC -- comment",
        "123PKG.PROC",
    ],
)
def test_oracle_core_rejects_malicious_context_package_proc(bad_proc: str) -> None:
    """Verify PL/SQL injection in context_package_proc or context_clear_proc raises ValueError."""
    with pytest.raises(ValueError, match="Invalid"):
        OracleCore.build_session_context_sql("acme-42", context_package_proc=bad_proc)
    with pytest.raises(ValueError, match="Invalid"):
        OracleCore.build_clear_context_sql(context_clear_proc=bad_proc)


async def test_tenant_connection_scope_resets_on_rollback_and_evicts_on_reset_error() -> None:
    """Verify SyncTenantConnectionScope and AsyncTenantConnectionScope reset on rollback and evict on reset failure."""
    sync_ok = SyncDriverDouble(fail_reset=False)
    with pytest.raises(RuntimeError, match="rolled back body"), SyncTenantConnectionScope(sync_ok, "tenant-a"):
        raise RuntimeError("rolled back body")
    assert sync_ok.evicted is False
    assert [e[0] for e in sync_ok.events] == ["enter", "exit"]
    assert sync_ok.events[1][1] == ("BEGIN DBMS_SESSION.CLEAR_IDENTIFIER; END;", {})

    sync_bad = SyncDriverDouble(fail_reset=True)
    with pytest.raises(OperationalError, match="ORA-03113"), SyncTenantConnectionScope(sync_bad, "tenant-a"):
        pass
    assert sync_bad.evicted is True
    assert [e[0] for e in sync_bad.events] == ["enter", "exit", "evict"]

    async_ok = AsyncDriverDouble(fail_reset=False)
    with pytest.raises(RuntimeError, match="async body failure"):
        async with AsyncTenantConnectionScope(async_ok, "tenant-a"):
            raise RuntimeError("async body failure")
    assert async_ok.evicted is False
    assert [e[0] for e in async_ok.events] == ["enter", "exit"]

    async_bad = AsyncDriverDouble(fail_reset=True)
    with pytest.raises(OperationalError, match="ORA-03113"):
        async with AsyncTenantConnectionScope(async_bad, "tenant-a"):
            pass
    assert async_bad.evicted is True
    assert [e[0] for e in async_bad.events] == ["enter", "exit", "evict"]


async def test_sqlspec_oracle_drivers_declare_named_colon_and_compile_stack() -> None:
    """Verify OracleSyncDriver and OracleAsyncDriver declare NAMED_COLON and execute_stack uses pipeline()."""
    assert OracleSyncDriver._execution_parameter_style == ParameterStyle.NAMED_COLON
    assert OracleAsyncDriver._execution_parameter_style == ParameterStyle.NAMED_COLON

    cols = [_oracle.OracleColumn("ID", "NUMBER"), _oracle.OracleColumn("LABEL", "VARCHAR2")]
    sync_stub = StubSyncOracleClient()
    sync_stub.queued_pipeline.append(
        [
            _oracle.OraclePipelineOutcome("completed", _oracle.OracleQueryResult([], [], rowcount=1)),
            _oracle.OraclePipelineOutcome("completed", _oracle.OracleQueryResult(cols, [(7, "seven")], rowcount=1)),
        ]
    )
    with SyncOracleDriver(client=sync_stub) as native_sync:
        sync_adapter = OracleSyncDriver(native_sync)
        stmt = sync_adapter.prepare_statement("SELECT id, label FROM items WHERE id = ?", (7,))
        compiled_sql, compiled_params = stmt.compile()
        assert "?" not in compiled_sql
        assert ":" in compiled_sql
        assert compiled_params

        stack = (
            StatementStack()
            .push_execute("INSERT INTO items (id, label) VALUES (?, ?)", 7, "seven")
            .push_execute("SELECT id, label FROM items WHERE id = ?", 7)
        )
        stack_results = sync_adapter.execute_stack(stack)
        assert len(stack_results) == 2
        assert stack_results[0].rows_affected == 1
        assert stack_results[1].result is not None
        assert stack_results[1].result.data == [{"id": 7, "label": "seven"}]

    async_stub = StubAsyncOracleClient()
    async_stub.queued_pipeline.append(
        [
            _oracle.OraclePipelineOutcome("completed", _oracle.OracleQueryResult([], [], rowcount=1)),
            _oracle.OraclePipelineOutcome("completed", _oracle.OracleQueryResult(cols, [(9, "nine")], rowcount=1)),
        ]
    )
    async with AsyncOracleDriver(client=async_stub) as native_async:
        async_adapter = OracleAsyncDriver(native_async)
        astack = (
            StatementStack()
            .push_execute("INSERT INTO items (id, label) VALUES (?, ?)", 9, "nine")
            .push_execute("SELECT id, label FROM items WHERE id = ?", 9)
        )
        astack_results = await async_adapter.execute_stack(astack)
        assert len(astack_results) == 2
        assert astack_results[0].rows_affected == 1
        assert astack_results[1].result is not None
        assert astack_results[1].result.data == [{"id": 9, "label": "nine"}]


async def test_sqlspec_oracle_apply_tenant_predicate_and_driver_scope_dispatches() -> None:
    """Verify apply_tenant_predicate and driver tenant scope hooks issue SET_IDENTIFIER or trusted PL/SQL."""
    sync_stub = StubSyncOracleClient()
    with SyncOracleDriver(client=sync_stub) as sync_default:
        sync_adapter_default = OracleSyncDriver(sync_default)
        pred_sql = sync_adapter_default.apply_tenant_predicate(TenantPredicate(tenant_value="t-99"))
        assert pred_sql == "tenant_id = :tenant_id"
        default_execs = [payload for kind, payload in sync_stub.calls if kind == "execute"]
        assert default_execs[0]["sql"] == "BEGIN DBMS_SESSION.SET_IDENTIFIER(:value); END;"
        assert default_execs[0]["params"] == {"value": "t-99"}

        with SyncTenantConnectionScope(sync_default, "scoped-sync"):
            assert sync_default._session_context[("USERENV", "tenant_id")] == "scoped-sync"
        assert ("USERENV", "tenant_id") not in sync_default._session_context
        default_execs = [payload for kind, payload in sync_stub.calls if kind == "execute"]
        assert default_execs[2]["sql"] == "BEGIN DBMS_SESSION.CLEAR_IDENTIFIER; END;"

    trusted_cfg = OracleConfig(
        context_namespace="APP_CTX",
        context_package_proc="SEC_PKG.SET_CTX",
        context_clear_proc="SEC_PKG.CLEAR_CTX",
    )
    trusted_sync_stub = StubSyncOracleClient()
    with SyncOracleDriver(trusted_cfg, client=trusted_sync_stub) as sync_trusted:
        sync_adapter_trusted = OracleSyncDriver(sync_trusted)
        assert (
            sync_adapter_trusted.apply_tenant_predicate(TenantPredicate(tenant_value="t-tr"))
            == "tenant_id = :tenant_id"
        )
        trusted_execs = [payload for kind, payload in trusted_sync_stub.calls if kind == "execute"]
        assert trusted_execs[0]["sql"] == "BEGIN SEC_PKG.SET_CTX(:namespace, :attribute, :value); END;"
        with SyncTenantConnectionScope(sync_trusted, "scoped-trusted"):
            assert sync_trusted._session_context[("APP_CTX", "tenant_id")] == "scoped-trusted"
        trusted_execs = [payload for kind, payload in trusted_sync_stub.calls if kind == "execute"]
        assert trusted_execs[2]["sql"] == "BEGIN SEC_PKG.CLEAR_CTX(:namespace, :attribute); END;"

    trusted_async_stub = StubAsyncOracleClient()
    async with AsyncOracleDriver(trusted_cfg, client=trusted_async_stub) as async_trusted:
        async_adapter_trusted = OracleAsyncDriver(async_trusted)
        apred = await async_adapter_trusted.apply_tenant_predicate(TenantPredicate(tenant_value="async-tr"))
        assert apred == "tenant_id = :tenant_id"
        async with AsyncTenantConnectionScope(async_trusted, "async-scoped"):
            assert async_trusted._session_context[("APP_CTX", "tenant_id")] == "async-scoped"
        assert ("APP_CTX", "tenant_id") not in async_trusted._session_context
        async_execs = [payload for kind, payload in trusted_async_stub.calls if kind == "execute"]
        assert async_execs[2]["sql"] == "BEGIN SEC_PKG.CLEAR_CTX(:namespace, :attribute); END;"


class _SessionlessSyncClient(StubSyncOracleClient):
    """Sync stub client recording sessionless transaction, TXN_PRIORITY, and suspend_on_success calls."""

    def __init__(self, *, fail_execute: bool = False) -> None:
        super().__init__()
        self.sessionless_calls: list[tuple[str, Any]] = []
        self.txn_priorities: list[str] = []
        self.rollback_calls: int = 0
        self.fail_execute = fail_execute

    def rollback(self) -> None:
        self.rollback_calls += 1
        super().rollback()

    def begin_sessionless_transaction(
        self,
        transaction_id: bytes | None = None,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        self._ensure_open()
        resolved = transaction_id if transaction_id is not None else b"generated-txid-16"
        self.in_transaction = True
        self.sessionless_calls.append(("begin", (resolved, timeout, defer_round_trip)))
        return resolved

    def resume_sessionless_transaction(
        self,
        transaction_id: bytes,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        self._ensure_open()
        self.in_transaction = True
        self.sessionless_calls.append(("resume", (transaction_id, timeout, defer_round_trip)))
        return transaction_id

    def suspend_sessionless_transaction(self) -> None:
        self._ensure_open()
        self.in_transaction = False
        self.sessionless_calls.append(("suspend", None))

    def set_transaction_priority(self, priority: str) -> None:
        self._ensure_open()
        self.txn_priorities.append(priority)
        self.calls.append(("set_transaction_priority", priority))

    def execute(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        out_binds: Any = None,
        fetch_decimals: bool = False,
        enable_lowercase_column_names: bool | None = None,
        suspend_on_success: bool = False,
    ) -> _oracle.OracleQueryResult:
        if self.fail_execute:
            raise OperationalError("ORA-00942: table or view does not exist")
        self.calls.append(
            (
                "execute",
                {
                    "sql": sql,
                    "params": params,
                    "out_binds": out_binds,
                    "fetch_decimals": fetch_decimals,
                    "enable_lowercase_column_names": enable_lowercase_column_names,
                    "suspend_on_success": suspend_on_success,
                },
            )
        )
        if suspend_on_success:
            self.in_transaction = False
        return self._pop_result(enable_lowercase_column_names)


class _SessionlessAsyncClient(StubAsyncOracleClient):
    """Async stub client recording sessionless transaction, TXN_PRIORITY, and suspend_on_success calls."""

    def __init__(self, *, fail_execute: bool = False) -> None:
        super().__init__()
        self._sync = _SessionlessSyncClient(fail_execute=fail_execute)

    @property
    def sessionless_calls(self) -> list[tuple[str, Any]]:
        """Recorded sessionless operations on the underlying sync stub."""
        return cast("_SessionlessSyncClient", self._sync).sessionless_calls

    @property
    def txn_priorities(self) -> list[str]:
        """Recorded transaction priority changes on the underlying sync stub."""
        return cast("_SessionlessSyncClient", self._sync).txn_priorities

    @property
    def rollback_calls(self) -> int:
        """Number of rollback calls observed on the underlying sync stub."""
        return cast("_SessionlessSyncClient", self._sync).rollback_calls

    async def rollback(self) -> None:
        self._sync.rollback()

    async def begin_sessionless_transaction(
        self,
        transaction_id: bytes | None = None,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        return cast("_SessionlessSyncClient", self._sync).begin_sessionless_transaction(
            transaction_id, timeout=timeout, defer_round_trip=defer_round_trip
        )

    async def resume_sessionless_transaction(
        self,
        transaction_id: bytes,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        return cast("_SessionlessSyncClient", self._sync).resume_sessionless_transaction(
            transaction_id, timeout=timeout, defer_round_trip=defer_round_trip
        )

    async def suspend_sessionless_transaction(self) -> None:
        cast("_SessionlessSyncClient", self._sync).suspend_sessionless_transaction()

    async def set_transaction_priority(self, priority: str) -> None:
        cast("_SessionlessSyncClient", self._sync).set_transaction_priority(priority)

    async def execute(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        out_binds: Any = None,
        fetch_decimals: bool = False,
        enable_lowercase_column_names: bool | None = None,
        suspend_on_success: bool = False,
    ) -> _oracle.OracleQueryResult:
        return cast("_SessionlessSyncClient", self._sync).execute(
            sql,
            params,
            out_binds=out_binds,
            fetch_decimals=fetch_decimals,
            enable_lowercase_column_names=enable_lowercase_column_names,
            suspend_on_success=suspend_on_success,
        )


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_native_client_sessionless_and_priority_validation(mode: Literal["sync", "async"]) -> None:
    """Verify native SyncOracleClient/AsyncOracleClient sessionless validation and deferred state."""
    closed_port = reserve_closed_local_port()
    client: Any = (
        _oracle.SyncOracleClient(host="127.0.0.1", port=closed_port, service_name="FREEPDB1", user="hr", password="pw")
        if mode == "sync"
        else _oracle.AsyncOracleClient(
            host="127.0.0.1", port=closed_port, service_name="FREEPDB1", user="hr", password="pw"
        )
    )
    assert "suspend_on_success" in inspect.signature(client.execute).parameters

    try:
        generated = await settle(mode, client.begin_sessionless_transaction(defer_round_trip=True))
        assert isinstance(generated, bytes)
        assert len(generated) == 16
        assert bool(client.in_transaction) is True

        await settle(mode, client.suspend_sessionless_transaction())
        assert bool(client.in_transaction) is False

        resumed = await settle(
            mode,
            client.resume_sessionless_transaction("tx-resume-1", timeout=0, defer_round_trip=True),
        )
        assert resumed == b"tx-resume-1"
        assert bool(client.in_transaction) is True

        await settle(mode, client.set_transaction_priority("medium"))
        with pytest.raises(ConnectionFailure):
            await settle(mode, client.commit())
        with pytest.raises(ConnectionFailure):
            await settle(mode, client.rollback())
        await settle(mode, client.suspend_sessionless_transaction())
        assert bool(client.in_transaction) is False

        await settle(mode, client.begin_sessionless_transaction(b"tx-noop-commit", defer_round_trip=True))
        await settle(mode, client.commit())
        assert bool(client.in_transaction) is False

        for bad_txid in ("", b"", "x" * 65):
            with pytest.raises(InterfaceError, match="transaction_id"):
                await settle(mode, client.begin_sessionless_transaction(bad_txid))
            with pytest.raises(InterfaceError, match="transaction_id"):
                await settle(mode, client.resume_sessionless_transaction(bad_txid))

        with pytest.raises(InterfaceError, match="timeout"):
            await settle(mode, client.begin_sessionless_transaction(b"tx-ok", timeout=0))
        with pytest.raises(InterfaceError, match="timeout"):
            await settle(mode, client.resume_sessionless_transaction(b"tx-ok", timeout=-1))
        with pytest.raises(InterfaceError, match="priority"):
            await settle(mode, client.set_transaction_priority("URGENT"))
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_driver_sessionless_lifecycle_priority_and_pool_release_without_rollback(
    mode: Literal["sync", "async"],
) -> None:
    """Verify pooled Sync/AsyncOracleDriver sessionless begin/resume/suspend, TXN_PRIORITY, and suspend_on_success."""
    stub_client: _SessionlessSyncClient | _SessionlessAsyncClient = (
        _SessionlessSyncClient() if mode == "sync" else _SessionlessAsyncClient()
    )
    stub_client.queued_results.extend(
        [
            _oracle.OracleQueryResult([], [], rowcount=3),
            _oracle.OracleQueryResult([], [], rowcount=2),
        ]
    )
    raw_pool: StubSyncOraclePool | StubAsyncOraclePool = (
        StubSyncOraclePool(min_size=0, max_size=2) if mode == "sync" else StubAsyncOraclePool(min_size=0, max_size=2)
    )
    raw_pool._idle.append(cast("Any", stub_client))
    pool: SyncOraclePool | AsyncOraclePool = (
        SyncOraclePool(native_pool=raw_pool) if mode == "sync" else AsyncOraclePool(native_pool=raw_pool)
    )
    driver: SyncOracleDriver | AsyncOracleDriver = (
        SyncOracleDriver(pool=pool) if mode == "sync" else AsyncOracleDriver(pool=pool)
    )

    assert "suspend_on_success" in inspect.signature(driver.execute).parameters

    await settle(mode, driver.set_transaction_priority("low"))
    txid = await settle(mode, driver.begin_sessionless_transaction("tx-pooled-1", timeout=45, defer_round_trip=True))
    assert txid == b"tx-pooled-1"
    assert bool(driver.in_transaction) is True
    assert pool.borrowed_size == 1
    assert stub_client.txn_priorities == ["LOW"]

    await settle(mode, driver.suspend_sessionless_transaction())
    assert bool(driver.in_transaction) is False
    assert pool.borrowed_size == 0
    assert pool.idle_size == 1
    assert stub_client.rollback_calls == 0

    resumed_id = await settle(mode, driver.resume_sessionless_transaction(txid, timeout=15, defer_round_trip=False))
    assert resumed_id == b"tx-pooled-1"
    assert bool(driver.in_transaction) is True
    assert pool.borrowed_size == 1

    affected = await settle(mode, driver.execute("UPDATE items SET n = n + 1", suspend_on_success=True))
    assert affected == 3
    assert bool(driver.in_transaction) is False
    assert pool.borrowed_size == 0
    assert pool.idle_size == 1
    assert stub_client.rollback_calls == 0
    assert stub_client.sessionless_calls == [
        ("begin", (b"tx-pooled-1", 45, True)),
        ("suspend", None),
        ("resume", (b"tx-pooled-1", 15, False)),
    ]
    assert (
        "execute",
        {
            "sql": "UPDATE items SET n = n + 1",
            "params": None,
            "out_binds": None,
            "fetch_decimals": False,
            "enable_lowercase_column_names": True,
            "suspend_on_success": True,
        },
    ) in stub_client.calls

    with pytest.raises(InterfaceError, match="priority"):
        await settle(mode, driver.set_transaction_priority("URGENT"))

    await settle(mode, driver.close())
    await settle(mode, pool.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_driver_unpooled_sessionless_and_priority_lifecycle(mode: Literal["sync", "async"]) -> None:
    """Verify unpooled Sync/AsyncOracleDriver sessionless lifecycle, priority, and suspend_on_success."""
    stub_client: _SessionlessSyncClient | _SessionlessAsyncClient = (
        _SessionlessSyncClient() if mode == "sync" else _SessionlessAsyncClient()
    )
    stub_client.queued_results.append(_oracle.OracleQueryResult([], [], rowcount=4))
    driver: SyncOracleDriver | AsyncOracleDriver = (
        SyncOracleDriver(client=stub_client) if mode == "sync" else AsyncOracleDriver(client=stub_client)
    )

    await settle(mode, driver.set_transaction_priority("HIGH"))
    assert stub_client.txn_priorities == ["HIGH"]

    txid = await settle(mode, driver.begin_sessionless_transaction())
    assert txid == b"generated-txid-16"
    assert bool(driver.in_transaction) is True

    affected = await settle(mode, driver.execute("DELETE FROM items WHERE id = 1", suspend_on_success=True))
    assert affected == 4
    assert bool(driver.in_transaction) is False

    await settle(mode, driver.resume_sessionless_transaction(txid))
    assert bool(driver.in_transaction) is True
    await settle(mode, driver.suspend_sessionless_transaction())
    assert bool(driver.in_transaction) is False
    assert stub_client.rollback_calls == 0

    await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_driver_suspend_on_success_preserves_pinned_lease_on_error(
    mode: Literal["sync", "async"],
) -> None:
    """Verify failed execute(..., suspend_on_success=True) keeps the sessionless transaction pinned for rollback."""
    stub_client: _SessionlessSyncClient | _SessionlessAsyncClient = (
        _SessionlessSyncClient(fail_execute=True) if mode == "sync" else _SessionlessAsyncClient(fail_execute=True)
    )
    raw_pool: StubSyncOraclePool | StubAsyncOraclePool = (
        StubSyncOraclePool(min_size=0, max_size=1) if mode == "sync" else StubAsyncOraclePool(min_size=0, max_size=1)
    )
    raw_pool._idle.append(cast("Any", stub_client))
    pool: SyncOraclePool | AsyncOraclePool = (
        SyncOraclePool(native_pool=raw_pool) if mode == "sync" else AsyncOraclePool(native_pool=raw_pool)
    )
    driver: SyncOracleDriver | AsyncOracleDriver = (
        SyncOracleDriver(pool=pool) if mode == "sync" else AsyncOracleDriver(pool=pool)
    )

    await settle(mode, driver.begin_sessionless_transaction(b"tx-fail-1"))
    with pytest.raises(OperationalError, match="ORA-00942"):
        await settle(mode, driver.execute("UPDATE missing_tbl SET n = 1", suspend_on_success=True))

    assert bool(driver.in_transaction) is True
    assert pool.borrowed_size == 1
    assert stub_client.rollback_calls == 0

    await settle(mode, driver.rollback())
    assert bool(driver.in_transaction) is False
    assert pool.borrowed_size == 0
    assert stub_client.rollback_calls == 1

    await settle(mode, driver.close())
    await settle(mode, pool.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_driver_suspend_on_success_tracks_session_context(
    mode: Literal["sync", "async"],
) -> None:
    """Verify execute_dml(..., suspend_on_success=True) updates session context tracking."""
    stub_client: _SessionlessSyncClient | _SessionlessAsyncClient = (
        _SessionlessSyncClient() if mode == "sync" else _SessionlessAsyncClient()
    )
    stub_client.queued_results.extend(
        [
            _oracle.OracleQueryResult([], [], rowcount=1),
            _oracle.OracleQueryResult([], [], rowcount=1),
        ]
    )
    driver: SyncOracleDriver | AsyncOracleDriver = (
        SyncOracleDriver(client=stub_client) if mode == "sync" else AsyncOracleDriver(client=stub_client)
    )

    await settle(mode, driver.begin_sessionless_transaction(b"tx-ctx-1"))
    await settle(
        mode,
        driver.execute(
            "BEGIN DBMS_SESSION.SET_IDENTIFIER(:identifier); END;",
            {"identifier": "tenant-42"},
            suspend_on_success=True,
        ),
    )
    assert driver._session_context[("USERENV", "CLIENT_IDENTIFIER")] == "tenant-42"

    await settle(mode, driver.begin_sessionless_transaction(b"tx-ctx-2"))
    await settle(
        mode,
        driver.execute(
            "BEGIN DBMS_SESSION.CLEAR_IDENTIFIER; END;",
            suspend_on_success=True,
        ),
    )
    assert ("USERENV", "CLIENT_IDENTIFIER") not in driver._session_context
    await settle(mode, driver.close())


async def test_oracle_session_callback_variants_and_sqlspec_hooks() -> None:
    """Verify 1-arg, 2-arg, sync/async, and PL/SQL `session_callback` plus SQLSpec `on_connection_create`."""
    events: list[tuple[str, Any]] = []

    class _SyncConn:
        def __init__(self) -> None:
            self.executed: list[str] = []

        def execute(self, sql: str, params: Any = None) -> int:
            _ = params
            self.executed.append(sql)
            return 0

        def cursor(self) -> Any:
            return self

        def callproc(self, name: str, params: Any = None) -> list[Any]:
            self.executed.append(f"CALLPROC {name} {params!r}")
            return []

        def close(self) -> None:
            return None

    sync_conn: Any = _SyncConn()
    SyncOraclePool.invoke_session_callback(lambda conn: events.append(("1arg", conn)), sync_conn, "tag-a")
    SyncOraclePool.invoke_session_callback(
        lambda conn, tag: events.append(("2arg", (conn, tag))),
        sync_conn,
        "tag-b",
    )
    SyncOraclePool.invoke_session_callback("app.session_pkg.init_ctx", sync_conn, "tag-c")
    assert events[0] == ("1arg", sync_conn)
    assert events[1] == ("2arg", (sync_conn, "tag-b"))
    assert any("app.session_pkg.init_ctx" in stmt for stmt in sync_conn.executed)

    async def _async_cb(conn: Any, tag: str | None) -> None:
        events.append(("async_2arg", (conn, tag)))

    with pytest.raises(ImproperConfigurationError):
        SyncOraclePool.invoke_session_callback(_async_cb, sync_conn, "tag-x")

    await AsyncOraclePool.invoke_session_callback(_async_cb, sync_conn, "tag-d")
    assert events[-1] == ("async_2arg", (sync_conn, "tag-d"))

    hook_calls: list[Any] = []
    cb_calls: list[Any] = []
    sync_cfg = OracleSyncConfig(
        dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
        share_pool=False,
        connection_instance=sync_conn,
        session_callback=cb_calls.append,
        driver_features={"on_connection_create": hook_calls.append},
    )
    with sync_cfg.provide_connection() as first_conn:
        assert cast("object", first_conn) is cast("object", sync_conn)
    with sync_cfg.provide_connection() as second_conn:
        assert cast("object", second_conn) is cast("object", sync_conn)
    assert len(hook_calls) == 1
    assert len(cb_calls) == 1

    async_hook_calls: list[Any] = []
    async_cb_calls: list[Any] = []
    async_cfg = OracleAsyncConfig(
        dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
        share_pool=False,
        connection_instance=sync_conn,
        session_callback=async_cb_calls.append,
        driver_features={"on_connection_create": async_hook_calls.append},
    )
    async with async_cfg.provide_connection() as first_aconn:
        assert cast("object", first_aconn) is cast("object", sync_conn)
    async with async_cfg.provide_connection() as second_aconn:
        assert cast("object", second_aconn) is cast("object", sync_conn)
    assert len(async_hook_calls) == 1
    assert len(async_cb_calls) == 1


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("use_pool", [False, True])
async def test_oracle_session_callback_runs_before_query_set_session_attrs(
    mode: Literal["sync", "async"],
    use_pool: bool,
) -> None:
    """Verify config session attrs flush before session_callback and query set_session_attrs overrides apply after."""
    callback_snapshots: list[tuple[dict[str, str | None] | None, dict[str, str | None]]] = []

    def _sync_cb(conn: Any, tag: str | None) -> None:
        _ = tag
        staged = dict(conn.pending_session_attrs) if conn.pending_session_attrs is not None else None
        conn.execute("BEGIN init_ctx(); END;")
        callback_snapshots.append((staged, dict(conn.active_session_attrs)))

    async def _async_cb(conn: Any, tag: str | None) -> None:
        _ = tag
        staged = dict(conn.pending_session_attrs) if conn.pending_session_attrs is not None else None
        await conn.execute("BEGIN init_ctx(); END;")
        callback_snapshots.append((staged, dict(conn.active_session_attrs)))

    cfg = OracleConfig(
        client_identifier="cfg-cid",
        module="cfg-mod",
        action="cfg-act",
        ecid="cfg-ecid",
        session_callback=_sync_cb if mode == "sync" else _async_cb,
    )

    pool: SyncOraclePool | AsyncOraclePool | None = None
    raw_pool: StubSyncOraclePool | StubAsyncOraclePool | None = None
    client: StubSyncOracleClient | StubAsyncOracleClient
    driver: SyncOracleDriver | AsyncOracleDriver

    if use_pool:
        if mode == "sync":
            raw_sync = StubSyncOraclePool(min_size=0, max_size=2)
            pool = SyncOraclePool(cfg, native_pool=raw_sync)
            driver = SyncOracleDriver(cfg, pool=pool)
            raw_pool = raw_sync
        else:
            raw_async = StubAsyncOraclePool(min_size=0, max_size=2)
            pool = AsyncOraclePool(cfg, native_pool=raw_async)
            driver = AsyncOracleDriver(cfg, pool=pool)
            raw_pool = raw_async
    elif mode == "sync":
        client = StubSyncOracleClient()
        driver = SyncOracleDriver(cfg, client=client)
    else:
        client = StubAsyncOracleClient()
        driver = AsyncOracleDriver(cfg, client=client)

    driver.set_session_attrs(module="query-mod", action="query-act")
    if not use_pool:
        await settle(mode, cast("Any", driver).connect())

    target_client = client if not use_pool else None
    if target_client is not None:
        target_client.queued_results.append(
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1)
        )
    else:
        assert pool is not None
        assert raw_pool is not None
        assert len(raw_pool.created_clients) == 0

    if use_pool:
        assert raw_pool is not None
        assert await settle(mode, driver.execute("UPDATE items SET n = 1")) == 1
        target_client = raw_pool.created_clients[0]
    else:
        assert await settle(mode, driver.select("SELECT 1 AS a FROM dual")) == [{"a": 1}]

    assert len(callback_snapshots) == 1
    cb_pending, cb_active = callback_snapshots[0]
    assert cb_pending == {
        "client_identifier": "cfg-cid",
        "module": "cfg-mod",
        "action": "cfg-act",
        "ecid": "cfg-ecid",
    }
    assert cb_active == {
        "client_identifier": "cfg-cid",
        "module": "cfg-mod",
        "action": "cfg-act",
        "ecid": "cfg-ecid",
    }
    assert target_client is not None
    assert target_client.active_session_attrs == {
        "client_identifier": "cfg-cid",
        "module": "query-mod",
        "action": "query-act",
        "ecid": "cfg-ecid",
    }
    await settle(mode, driver.close())
    if pool is not None:
        await settle(mode, pool.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_driver_ecid_staging_and_untagged_pool_reset(mode: Literal["sync", "async"]) -> None:
    """Verify `set_session_attrs(ecid=...)` propagates and clears on untagged pool release without clobbering peers."""
    raw_pool: StubSyncOraclePool | StubAsyncOraclePool = (
        StubSyncOraclePool(min_size=0, max_size=1) if mode == "sync" else StubAsyncOraclePool(min_size=0, max_size=1)
    )
    pool: SyncOraclePool | AsyncOraclePool = (
        SyncOraclePool(native_pool=raw_pool) if mode == "sync" else AsyncOraclePool(native_pool=raw_pool)
    )
    driver: SyncOracleDriver | AsyncOracleDriver = (
        SyncOracleDriver(pool=pool) if mode == "sync" else AsyncOracleDriver(pool=pool)
    )

    driver.set_session_attrs(module="orders-svc", ecid="trace-ecid-001")
    await settle(mode, driver.execute("UPDATE items SET n = 1"))
    client = raw_pool.created_clients[0]
    assert client.active_session_attrs["module"] == "orders-svc"
    assert client.active_session_attrs["ecid"] == "trace-ecid-001"
    assert client.active_session_attrs["client_identifier"] is None
    assert client.pending_session_attrs == {
        "client_identifier": None,
        "module": "",
        "action": None,
        "ecid": "",
    }

    driver.set_session_attrs(ecid="trace-ecid-002")
    await settle(mode, driver.execute("UPDATE items SET n = 2"))
    assert client.active_session_attrs["ecid"] == "trace-ecid-002"
    assert client.active_session_attrs["module"] is None

    await settle(mode, driver.execute("UPDATE items SET n = 3"))
    assert client.active_session_attrs["ecid"] is None
    assert client.active_session_attrs["module"] is None
    assert client.active_session_attrs["action"] is None

    await settle(mode, driver.close())
    await settle(mode, pool.close())
