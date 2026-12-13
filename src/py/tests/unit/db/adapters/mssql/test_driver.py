"""Unit tests for MSSQL sync and async drivers, loopback wire execution, and leases."""

from __future__ import annotations

import asyncio
import gc
import sys
from typing import Any, Literal, cast
from unittest.mock import AsyncMock, Mock

import msgspec
import pyarrow as pa
import pytest

import vertebra._mssql as mssql_native
from tests.unit.db._doubles import AsyncRecordingBroker, RecordingBroker, settle
from tests.unit.db.adapters.mssql._doubles import _LoopbackTdsServer
from vertebra._vertebra import (
    DatabaseError,
    IntegrityError,
    NotFoundError,
    OperationalError,
    PoolExhaustedError,
    ProgrammingError,
    QueryCancelledError,
    SerializationFailure,
)
from vertebra.db import (
    ArrowCursor,
)
from vertebra.db.adapters.mssql import (
    AsyncMSSQLDriver,
    MSSQLConfig,
    MSSQLCore,
    SyncMSSQLDriver,
    rewrite_mssql_placeholders,
)
from vertebra.db.driver import AZURE_MSSQL_SCOPE, AzureEntraTokenProvider
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import reset_dependency_cache


class _MssqlItemRow(msgspec.Struct, frozen=True, gc=False):
    """Typed row struct for verifying `schema_type` vectorcall hydration on MSSQL drivers."""

    id: int
    label: str


def test_mssql_native_module_metadata_and_placeholder_rewriter() -> None:
    """Verify `vertebra._mssql` metadata attributes and `@P1` placeholder rewriting."""
    assert mssql_native.GIL_USED is False
    assert isinstance(mssql_native.FREE_THREADED, bool)

    sql = "SELECT '?', [a?b], \"c$1\" FROM items WHERE id = ? AND status = $2"
    rewritten, count = rewrite_mssql_placeholders(sql)
    assert rewritten == "SELECT '?', [a?b], \"c$1\" FROM items WHERE id = @P1 AND status = @P2"
    assert count == 2
    assert MSSQLCore.rewrite_placeholders(sql) == (rewritten, 2)


@pytest.mark.parametrize(
    ("sql", "expected_sql", "expected_count"),
    [
        (
            "INSERT INTO t (a, b, c, d) VALUES (@P1, @p2, @P1, ?)",
            "INSERT INTO t (a, b, c, d) VALUES (@P1, @P2, @P1, @P3)",
            3,
        ),
        (
            "SELECT '@P9', \"@P8\", [@P7], @@P6, @P1a, @P0, @P1_col, @P1@x FROM t WHERE a = @P2 AND b = @P1",
            "SELECT '@P9', \"@P8\", [@P7], @@P6, @P1a, @P0, @P1_col, @P1@x FROM t WHERE a = @P2 AND b = @P1",
            2,
        ),
        (
            "SELECT a@P1 FROM t -- @P3\n/* @P4 */",
            "SELECT a@P1 FROM t -- @P3\n/* @P4 */",
            0,
        ),
    ],
)
def test_mssql_placeholder_rewriter_counts_existing_at_p_placeholders(
    sql: str,
    expected_sql: str,
    expected_count: int,
) -> None:
    """Verify the native MSSQL placeholder rewriter counts `@P<n>` placeholders and honors boundaries."""
    assert MSSQLCore.rewrite_placeholders(sql) == (expected_sql, expected_count)


def test_mssql_drivers_fail_loud_when_native_extension_blocked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify `SyncMSSQLDriver` and `AsyncMSSQLDriver` raise `MissingDependencyError` when `vertebra._mssql` is blocked."""
    monkeypatch.setitem(sys.modules, "vertebra._mssql", None)
    reset_dependency_cache("vertebra._mssql")
    try:
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[mssql\]"):
            SyncMSSQLDriver()
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[mssql\]"):
            AsyncMSSQLDriver()
    finally:
        reset_dependency_cache("vertebra._mssql")


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_dml_normalizes_rowcounts(mode: Literal["sync", "async"]) -> None:
    """SQL Server returns no insert ID, and unknown counts cannot indicate successful writes."""
    client = Mock(closed=False)
    client.execute = (Mock if mode == "sync" else AsyncMock)(side_effect=[3, -1])
    driver = SyncMSSQLDriver(client=client) if mode == "sync" else AsyncMSSQLDriver(client=client)
    update = "UPDATE items SET label = ?"
    assert await settle(mode, driver.execute_dml(update, ("done",))) == (3, None)
    client.execute.assert_called_once_with(update, ("done",))
    ddl = "DROP TABLE items"
    assert await settle(mode, driver.execute_dml(ddl)) == (0, None)
    client.execute.assert_called_with(ddl, ())
    client.closed = True
    with pytest.raises(OperationalError, match="closed"):
        await settle(mode, driver.execute_dml(ddl))
    assert client.execute.call_count == 2


def test_sync_mssql_driver_loopback_execution_arrow_and_transactions() -> None:
    """Verify `SyncMSSQLDriver` end-to-end TDS execution, transactions, savepoints, VTBARROW, and BulkLoad."""
    server = _LoopbackTdsServer()
    driver = SyncMSSQLDriver(server.dsn)
    try:
        assert driver.ping() is True
        assert driver.select_value("SELECT 1", value_type=int) == 1

        rows = driver.select("SELECT_ITEMS WHERE id = ?", (1,))
        assert rows == [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}]

        typed_rows = driver.select("SELECT_ITEMS", schema_type=_MssqlItemRow)
        assert typed_rows == [_MssqlItemRow(id=1, label="alpha"), _MssqlItemRow(id=2, label="beta")]

        assert driver.select_one("SELECT_ITEMS") == {"id": 1, "label": "alpha"}
        assert driver.select_one_or_none("SELECT_EMPTY") is None
        with pytest.raises(NotFoundError):
            driver.select_one("SELECT_EMPTY")

        items_with_total, total = driver.select_with_total("SELECT_ITEMS")
        assert total == 2
        assert len(items_with_total) == 2

        assert driver.execute("INSERT INTO items (id, label) VALUES (?, ?)", (1, "alpha")) == 1
        assert driver.execute_dml("INSERT INTO items (id, label) VALUES (?, ?)", (6, "six")) == (1, None)
        assert driver.execute_many("INSERT INTO items (id, label) VALUES (?, ?)", [(1, "a"), (2, "b")]) == 2

        with driver.transaction():
            driver.savepoint("sp_nested")
            driver.rollback_to_savepoint("sp_nested")
            driver.release_savepoint("sp_nested")
            driver.execute("INSERT INTO items (id, label) VALUES (?, ?)", (3, "c"))

        cursor = driver.select_to_arrow("SELECT_ITEMS")
        assert isinstance(cursor, ArrowCursor)
        assert cursor.used_shm is True
        assert cursor.row_count == 2
        assert cursor.to_pylist() == [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}]
        cursor.close()

        batches = list(driver.stream_arrow_batches("SELECT_ITEMS", batch_size=1))
        assert len(batches) == 2
        assert batches[0].row_count + batches[1].row_count == 2
        batches[0].close()
        batches[1].close()

        ingested = driver.load_from_arrow(
            "dbo.items",
            [{"id": 10, "label": "ten"}, {"id": 20, "label": "twenty"}],
            columns=["id", "label"],
        )
        assert ingested == 2
        assert 0x07 in server.received_packet_types

        stats = driver.lease_stats()
        assert stats["total_acquired"] >= 1
        assert stats["active_leases"] == 0
        cache_stats = driver.statement_cache_stats()
        assert cache_stats is not None
        assert cache_stats["capacity"] >= 1
    finally:
        driver.close()
        server.close()


@pytest.mark.parametrize(
    ("marker_sql", "expected_exc", "expected_sqlstate"),
    [
        ("RAISE_DUP", IntegrityError, "23505"),
        ("RAISE_DEADLOCK", SerializationFailure, "40001"),
        ("RAISE_LOCK_TIMEOUT", QueryCancelledError, "57014"),
        ("RAISE_SYNTAX", ProgrammingError, "42P01"),
    ],
)
def test_sync_mssql_driver_maps_tds_error_numbers_to_database_error_hierarchy(
    marker_sql: str,
    expected_exc: type[DatabaseError],
    expected_sqlstate: str,
) -> None:
    """Verify TDS `TokenError` numbers map to canonical `DatabaseError` subclasses and SQLSTATEs."""
    server = _LoopbackTdsServer()
    driver = SyncMSSQLDriver(server.dsn)
    try:
        with pytest.raises(expected_exc) as exc_info:
            driver.execute(marker_sql)
        assert isinstance(exc_info.value, DatabaseError)
        assert exc_info.value.sqlstate == expected_sqlstate
    finally:
        driver.close()
        server.close()


@pytest.mark.anyio
async def test_async_mssql_driver_loopback_execution_arrow_and_cancel() -> None:
    """Verify `AsyncMSSQLDriver` executes via the Tokio completion ring and attaches its own loop drainer."""
    server = _LoopbackTdsServer()
    driver = AsyncMSSQLDriver(server.dsn)
    try:
        assert await driver.ping() is True
        assert await driver.select_value("SELECT 1", value_type=int) == 1

        rows = await driver.select("SELECT_ITEMS WHERE id = ?", (1,))
        assert rows == [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}]

        typed_rows = await driver.select("SELECT_ITEMS", schema_type=_MssqlItemRow)
        assert typed_rows == [_MssqlItemRow(id=1, label="alpha"), _MssqlItemRow(id=2, label="beta")]

        async with driver.transaction():
            await driver.savepoint("sp_async")
            await driver.rollback_to_savepoint("sp_async")
            await driver.release_savepoint("sp_async")
            assert await driver.execute("INSERT INTO items (id, label) VALUES (?, ?)", (5, "five")) == 1
            assert await driver.execute_dml("INSERT INTO items (id, label) VALUES (?, ?)", (6, "six")) == (1, None)

        cursor = await driver.select_to_arrow("SELECT_ITEMS")
        assert cursor.used_shm is True
        assert cursor.to_pylist() == [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}]
        cursor.close()

        table = pa.Table.from_pydict({"id": [100, 200], "label": ["one", "two"]})
        loaded = await driver.load_from_arrow("dbo.items", table, columns=["id", "label"])
        assert loaded == 2
    finally:
        await driver.close()
        server.close()


def test_mssql_clean_break_surface_and_zero_row_colmetadata() -> None:
    """Verify client secret redaction and 0-row COLMETADATA preservation."""
    server = _LoopbackTdsServer()
    driver = SyncMSSQLDriver(server.dsn)
    try:
        assert "[REDACTED]" in repr(driver._client)
        assert "Passw0rd" not in repr(driver._client)

        rows, cols = driver.execute_with_description("SELECT_EMPTY")
        assert rows == []
        assert cols == ("id", "label")
    finally:
        driver.close()
        server.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_driver_azure_entra_token_wire_and_reconnect_refresh(mode: str) -> None:
    """Verify Sync and Async MSSQL drivers pass `FEDAUTH` tokens on `LOGIN7` and refresh via `set_aad_token`."""
    now = [1000.0]
    issued: list[str] = []
    seen_scopes: list[str] = []

    def _sync_fetch(scope: str) -> dict[str, Any]:
        seen_scopes.append(scope)
        tok = f"test-token-placeholder-mssql-{len(issued) + 1}"
        issued.append(tok)
        return {"access_token": tok, "expires_in": 600}

    async def _async_fetch(scope: str) -> dict[str, Any]:
        await asyncio.sleep(0)
        return _sync_fetch(scope)

    provider = AzureEntraTokenProvider(
        tenant_id="contoso.onmicrosoft.com",
        client_id="mssql-client",
        client_secret="test-client-secret-placeholder",
        refresh_margin_seconds=120.0,
        clock=lambda: now[0],
        fetcher=_async_fetch if mode == "async" else _sync_fetch,
    )

    reject_stale = {"active": False}

    def _reject_stale(login_payload: bytes) -> bool:
        if not reject_stale["active"] or not issued:
            return False
        return issued[0].encode("utf-16-le") in login_payload

    server = _LoopbackTdsServer(reject_login_predicate=_reject_stale)
    cfg = MSSQLConfig.from_url(
        f"mssql://entra_user@127.0.0.1:{server.port}/master?encrypt=not_supported",
        token_provider=provider,
    )

    try:
        if mode == "sync":
            driver = SyncMSSQLDriver(cfg)
            try:
                assert driver.config.token_provider.scope == AZURE_MSSQL_SCOPE
                initial_client = driver._client
                assert len(issued) == 1

                now[0] = 1485.0
                assert driver.select_value("SELECT 1", value_type=int) == 1
                assert driver._client is initial_client
                assert len(issued) == 2
                assert issued[1].encode("utf-16-le") in server.received_logins[0]
            finally:
                driver.close()

            issued.clear()
            now[0] = 1000.0
            cfg.token_provider.invalidate()
            driver2 = SyncMSSQLDriver(cfg)
            try:
                initial_client2 = driver2._client
                reject_stale["active"] = True
                assert driver2.select_value("SELECT 1", value_type=int) == 1
                assert driver2._client is initial_client2
                assert len(issued) == 2
                assert issued[0].encode("utf-16-le") in server.received_logins[1]
                assert issued[1].encode("utf-16-le") in server.received_logins[2]
            finally:
                driver2.close()
        else:
            async_driver = AsyncMSSQLDriver(cfg)
            try:
                assert async_driver.config.token_provider.scope == AZURE_MSSQL_SCOPE
                initial_async_client = async_driver._client
                await async_driver.connect()
                assert len(issued) == 1

                now[0] = 1485.0
                assert await async_driver.select_value("SELECT 1", value_type=int) == 1
                assert async_driver._client is initial_async_client
                assert len(issued) == 2
                assert issued[1].encode("utf-16-le") in server.received_logins[0]
            finally:
                await async_driver.close()

            issued.clear()
            now[0] = 1000.0
            cfg.token_provider.invalidate()
            async_driver2 = AsyncMSSQLDriver(cfg)
            try:
                initial_async_client2 = async_driver2._client
                reject_stale["active"] = True
                assert await async_driver2.select_value("SELECT 1", value_type=int) == 1
                assert async_driver2._client is initial_async_client2
                assert len(issued) == 2
                assert issued[0].encode("utf-16-le") in server.received_logins[1]
                assert issued[1].encode("utf-16-le") in server.received_logins[2]
            finally:
                await async_driver2.close()
    finally:
        server.close()
    assert all(s == AZURE_MSSQL_SCOPE for s in seen_scopes)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("mode", "broker_cls"),
    [
        pytest.param("sync", RecordingBroker, id="sync-sync_broker"),
        pytest.param("async", RecordingBroker, id="async-sync_broker"),
        pytest.param("async", AsyncRecordingBroker, id="async-async_broker"),
    ],
)
@pytest.mark.parametrize("scenario", ["no_broker", "one_lease", "refused", "dropped"])
async def test_mssql_driver_checkout_lease_lifecycle(
    mode: Literal["sync", "async"],
    broker_cls: type[RecordingBroker] | type[AsyncRecordingBroker],
    scenario: str,
) -> None:
    """Verify sync and async MSSQL drivers acquire one broker lease at connect and release at close or GC drop."""
    driver_cls: Any = {"sync": SyncMSSQLDriver, "async": AsyncMSSQLDriver}[mode]
    server = _LoopbackTdsServer()
    try:
        if scenario == "no_broker":
            unused_broker = broker_cls()
            driver = driver_cls(server.dsn, broker=None)
            await settle(mode, driver.connect())
            for _ in range(10):
                assert await settle(mode, driver.select("SELECT 1 AS a")) == [{"a": 1}]
            await settle(mode, driver.close())
            assert len(unused_broker.acquire_calls) == 0
            assert len(unused_broker.release_calls) == 0
        elif scenario == "one_lease":
            broker = broker_cls()
            driver = driver_cls(server.dsn, broker=broker)
            await settle(mode, driver.connect())
            assert len(broker.acquire_calls) == 1
            assert len(broker.release_calls) == 0
            for _ in range(10):
                assert await settle(mode, driver.select("SELECT 1 AS a")) == [{"a": 1}]
            assert len(broker.acquire_calls) == 1
            assert len(broker.release_calls) == 0
            await settle(mode, driver.close())
            assert len(broker.acquire_calls) == 1
            assert len(broker.release_calls) == 1
        elif scenario == "refused":
            broker = broker_cls(refuse=True)
            driver = driver_cls(server.dsn, broker=broker)
            with pytest.raises(PoolExhaustedError):
                await settle(mode, driver.connect())
            assert len(broker.acquire_calls) == 1
            assert len(broker.release_calls) == 0
            broker.refuse = False
            await settle(mode, driver.connect())
            assert await settle(mode, driver.select("SELECT 1 AS a")) == [{"a": 1}]
            await settle(mode, driver.close())
            assert len(broker.release_calls) == 1
        else:
            broker = broker_cls()
            dropped_driver: Any = driver_cls(server.dsn, broker=broker)
            await settle(mode, dropped_driver.connect())
            assert len(broker.acquire_calls) == 1
            assert await settle(mode, dropped_driver.select("SELECT 1 AS a")) == [{"a": 1}]
            del dropped_driver
            gc.collect()
            assert len(broker.release_calls) == 1
    finally:
        server.close()


def test_mssql_driver_base_mro_slots_and_shared_members() -> None:
    """Sync and async MSSQL drivers report matching dialect and initial routing state."""
    cfg = MSSQLConfig(host="127.0.0.1", port=1433, database="master")
    sync_drv = SyncMSSQLDriver(cfg)
    async_drv = AsyncMSSQLDriver(cfg)
    try:
        assert sync_drv.dialect == "mssql"
        assert async_drv.dialect == "mssql"
        assert sync_drv.routing_destination is None
        assert async_drv.routing_destination is None
    finally:
        sync_drv.close()
        asyncio.run(async_drv.close())


@pytest.mark.anyio
async def test_mssql_driver_close_calls_release_lease_and_close_directly() -> None:
    """Sync and async MSSQL drivers invoke `release_lease` and `close` directly on the native client."""
    sync_events: list[str] = []
    async_events: list[str] = []

    class _RecordingSyncClient:
        closed = False
        in_transaction = False
        routing_destination: tuple[str, int] | None = ("routed.internal", 1435)

        def release_lease(self) -> None:
            sync_events.append("release_lease")

        def close(self) -> None:
            self.closed = True
            sync_events.append("close")

        def lease_stats(self) -> dict[str, int]:
            return {"active_leases": 0}

        def statement_cache_stats(self) -> dict[str, int] | None:
            return {"capacity": 16}

    class _RecordingAsyncClient:
        closed = False
        in_transaction = False
        routing_destination: tuple[str, int] | None = ("routed-async.internal", 1436)

        def release_lease(self) -> None:
            async_events.append("release_lease")

        async def close(self) -> None:
            self.closed = True
            async_events.append("close")

        def lease_stats(self) -> dict[str, int]:
            return {"active_leases": 1}

        def statement_cache_stats(self) -> dict[str, int] | None:
            return None

    cfg = MSSQLConfig(host="127.0.0.1", port=1433, database="master")
    sync_driver = SyncMSSQLDriver(
        cfg,
        broker=RecordingBroker(),
        client=cast("Any", _RecordingSyncClient()),
    )
    assert sync_driver.routing_destination == ("routed.internal", 1435)
    assert sync_driver.lease_stats() == {"active_leases": 0}
    assert sync_driver.statement_cache_stats() == {"capacity": 16}
    sync_driver.close()
    assert sync_events == ["release_lease", "close"]

    sync_driver._client = None
    sync_driver.close()
    assert sync_events == ["release_lease", "close"]

    async_driver = AsyncMSSQLDriver(
        cfg,
        broker=AsyncRecordingBroker(),
        client=cast("Any", _RecordingAsyncClient()),
    )
    assert async_driver.routing_destination == ("routed-async.internal", 1436)
    assert async_driver.lease_stats() == {"active_leases": 1}
    assert async_driver.statement_cache_stats() is None
    await async_driver.close()
    assert async_events == ["release_lease", "close"]

    async_driver._client = None
    await async_driver.close()
    assert async_events == ["release_lease", "close"]


@pytest.mark.anyio
async def test_mssql_driver_aad_token_refresh_and_invalidate_probe_parity() -> None:
    """Expired AAD tokens refresh via direct `set_aad_token` and optional `token_provider.invalidate` on both drivers."""
    sync_tokens: list[str | None] = []
    async_tokens: list[str | None] = []
    invalidations: list[str] = []

    class _ProviderWithInvalidate:
        def __init__(self, tag: str) -> None:
            self._tag = tag
            self._seq = 0
            self._cached: str | None = None

        def invalidate(self) -> None:
            invalidations.append(self._tag)
            self._cached = None

        def resolve_sync(self, *, force_refresh: bool = False) -> str:
            if force_refresh or self._cached is None:
                self._seq += 1
                self._cached = f"{self._tag}-tok-{self._seq}"
            return self._cached

        async def resolve_async(self, *, force_refresh: bool = False) -> str:
            return self.resolve_sync(force_refresh=force_refresh)

    class _ProviderWithoutInvalidate:
        def __init__(self, tag: str) -> None:
            self._tag = tag
            self._seq = 0
            self._cached: str | None = None

        def resolve_sync(self, *, force_refresh: bool = False) -> str:
            if force_refresh or self._cached is None:
                self._seq += 1
                self._cached = f"{self._tag}-tok-{self._seq}"
            return self._cached

        async def resolve_async(self, *, force_refresh: bool = False) -> str:
            return self.resolve_sync(force_refresh=force_refresh)

    class _AuthRetrySyncClient:
        closed = False
        in_transaction = False
        routing_destination: tuple[str, int] | None = None

        def __init__(self) -> None:
            self.attempts = 0

        def set_aad_token(self, token: str | None = None) -> None:
            sync_tokens.append(token)

        def ping(self) -> bool:
            self.attempts += 1
            if self.attempts == 1:
                raise OperationalError("Login failed for user 'entra_user' (18456)")
            return True

        def close(self) -> None:
            self.closed = True

    class _AuthRetryAsyncClient:
        closed = False
        in_transaction = False
        routing_destination: tuple[str, int] | None = None

        def __init__(self) -> None:
            self.attempts = 0

        def set_aad_token(self, token: str | None = None) -> None:
            async_tokens.append(token)

        async def ping(self) -> bool:
            self.attempts += 1
            if self.attempts == 1:
                raise OperationalError("Login failed for user 'entra_user' (18456)")
            return True

        async def close(self) -> None:
            self.closed = True

    sync_cfg = MSSQLConfig(
        host="127.0.0.1",
        port=1433,
        database="master",
        token_provider=_ProviderWithInvalidate("sync"),
    )
    sync_driver = SyncMSSQLDriver(sync_cfg, client=cast("Any", _AuthRetrySyncClient()))
    try:
        assert sync_driver.ping() is True
    finally:
        sync_driver.close()

    async_cfg = MSSQLConfig(
        host="127.0.0.1",
        port=1433,
        database="master",
        token_provider=_ProviderWithInvalidate("async"),
    )
    async_driver = AsyncMSSQLDriver(async_cfg, client=cast("Any", _AuthRetryAsyncClient()))
    try:
        assert await async_driver.ping() is True
    finally:
        await async_driver.close()

    assert sync_tokens == ["sync-tok-1", "sync-tok-2"]
    assert async_tokens == ["async-tok-1", "async-tok-2"]
    assert invalidations == ["sync", "async"]

    sync_tokens.clear()
    async_tokens.clear()
    sync_no_inv_cfg = MSSQLConfig(
        host="127.0.0.1",
        port=1433,
        database="master",
        token_provider=_ProviderWithoutInvalidate("sync-no-inv"),
    )
    sync_no_inv_driver = SyncMSSQLDriver(sync_no_inv_cfg, client=cast("Any", _AuthRetrySyncClient()))
    try:
        assert sync_no_inv_driver.ping() is True
    finally:
        sync_no_inv_driver.close()

    async_no_inv_cfg = MSSQLConfig(
        host="127.0.0.1",
        port=1433,
        database="master",
        token_provider=_ProviderWithoutInvalidate("async-no-inv"),
    )
    async_no_inv_driver = AsyncMSSQLDriver(async_no_inv_cfg, client=cast("Any", _AuthRetryAsyncClient()))
    try:
        assert await async_no_inv_driver.ping() is True
    finally:
        await async_no_inv_driver.close()

    assert sync_tokens == ["sync-no-inv-tok-1", "sync-no-inv-tok-2"]
    assert async_tokens == ["async-no-inv-tok-1", "async-no-inv-tok-2"]


def test_mssql_tds_framing_and_placeholder_rewriter() -> None:
    """Verify single-pass @P1 placeholder rewriting skips string literals, quoted identifiers, and comments."""
    sql = (
        "SELECT 'a?b''$1', \"col?name\", [col$2?], * FROM t "
        "WHERE a = ? AND b = $2 -- ? $3 comment\n AND /* ? $4 */ c = ?"
    )
    rewritten, count = rewrite_mssql_placeholders(sql)
    assert rewritten == (
        "SELECT 'a?b''$1', \"col?name\", [col$2?], * FROM t "
        "WHERE a = @P1 AND b = @P2 -- ? $3 comment\n AND /* ? $4 */ c = @P3"
    )
    assert count == 3
