"""Unit tests for MSSQL sync and async drivers, loopback wire execution, and leases."""

import asyncio
import datetime
import gc
import inspect
import socket
import struct
import uuid
import weakref
from decimal import Decimal
from typing import Any, Literal, Self, cast
from unittest.mock import AsyncMock, Mock

import msgspec
import pyarrow as pa
import pytest

import vertebra.db.adapters.mssql._native as mssql_native
from tests._support import settle
from tests._support.broker import AsyncRecordingBroker, RecordingBroker
from tests._support.sql_adapters.mssql import LoopbackTdsServer
from vertebra._vertebra import (
    DatabaseError,
    IntegrityError,
    InterfaceError,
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
from vertebra.db.cloud import AZURE_MSSQL_SCOPE, AzureEntraTokenProvider


class _MssqlItemRow(msgspec.Struct, frozen=True, gc=False):
    """Typed row struct for verifying `schema_type` vectorcall hydration on MSSQL drivers."""

    id: int
    label: str


def test_mssql_native_module_metadata_and_placeholder_rewriter() -> None:
    """Verify `vertebra.db.adapters.mssql._native` metadata attributes and `@P1` placeholder rewriting."""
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
    server = LoopbackTdsServer()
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

        cursor = driver.select_to_arrow("SELECT_ITEMS", threshold_rows=2)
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
    server = LoopbackTdsServer()
    driver = SyncMSSQLDriver(server.dsn)
    try:
        with pytest.raises(expected_exc) as exc_info:
            driver.execute(marker_sql)
        assert isinstance(exc_info.value, DatabaseError)
        assert exc_info.value.sqlstate == expected_sqlstate
    finally:
        driver.close()
        server.close()


async def test_async_mssql_driver_loopback_execution_arrow_and_cancel() -> None:
    """Verify `AsyncMSSQLDriver` executes via the Tokio completion ring and attaches its own loop drainer."""
    server = LoopbackTdsServer()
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

        cursor = await driver.select_to_arrow("SELECT_ITEMS", threshold_rows=2)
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
    server = LoopbackTdsServer()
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

    server = LoopbackTdsServer(reject_login_predicate=_reject_stale)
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
    server = LoopbackTdsServer()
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


class _HeaderTrackingSocket:
    """Socket proxy recording TDS 8-byte packet headers read by `LoopbackTdsServer`."""

    def __init__(self, conn: socket.socket, headers: list[tuple[int, int]]) -> None:
        self._conn = conn
        self._headers = headers
        self._header_buf = bytearray()
        self._body_remaining = 0

    def recv(self, bufsize: int) -> bytes:
        chunk = self._conn.recv(bufsize)
        if not chunk:
            return chunk
        idx = 0
        while idx < len(chunk):
            if self._body_remaining > 0:
                take = min(self._body_remaining, len(chunk) - idx)
                self._body_remaining -= take
                idx += take
            else:
                need = 8 - len(self._header_buf)
                take = min(need, len(chunk) - idx)
                self._header_buf.extend(chunk[idx : idx + take])
                idx += take
                if len(self._header_buf) == 8:
                    pkt_type, status, total_len = struct.unpack(">BBH", self._header_buf[:4])
                    self._headers.append((pkt_type, status))
                    self._body_remaining = max(0, total_len - 8)
                    self._header_buf.clear()
        return chunk

    def sendall(self, data: bytes) -> None:
        self._conn.sendall(data)

    def __enter__(self) -> Self:
        self._conn.__enter__()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self._conn.__exit__(exc_type, exc_val, exc_tb)


class _HeaderRecordingLoopbackTdsServer(LoopbackTdsServer):
    """Loopback TDS server recording `(pkt_type, status)` headers for every incoming packet."""

    def __init__(self) -> None:
        self.received_packet_headers: list[tuple[int, int]] = []
        super().__init__()

    def _handle_client(self, conn: socket.socket) -> None:
        proxy = _HeaderTrackingSocket(conn, self.received_packet_headers)
        super()._handle_client(cast("socket.socket", proxy))


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_client_reset_session_arms_tds_resetconnection_bit(
    mode: Literal["sync", "async"],
) -> None:
    """Verify `reset_session()` arms `RESETCONNECTION` (`0x08`) on the next query packet and clears it afterward."""
    server = _HeaderRecordingLoopbackTdsServer()
    client: mssql_native.SyncMSSQLClient | mssql_native.AsyncMSSQLClient = (
        mssql_native.SyncMSSQLClient(server.dsn) if mode == "sync" else mssql_native.AsyncMSSQLClient(server.dsn)
    )

    def _tx_active() -> bool:
        return bool(client.in_transaction)

    try:
        await settle(mode, client.reset_session())
        assert _tx_active() is False

        await settle(mode, client.connect())
        assert await settle(mode, client.execute("SELECT 1")) == 1

        await settle(mode, client.begin())
        assert _tx_active() is True
        await settle(mode, client.reset_session())
        assert _tx_active() is False

        assert await settle(mode, client.execute("SELECT 1")) == 1
        assert _tx_active() is False
        assert await settle(mode, client.execute("SELECT 1")) == 1

        query_headers = [
            (pkt_type, status) for pkt_type, status in server.received_packet_headers if pkt_type in (0x01, 0x03)
        ]
        assert len(query_headers) == 3
        assert (query_headers[0][1] & 0x08) == 0
        assert (query_headers[1][1] & 0x08) == 0x08
        assert (query_headers[2][1] & 0x08) == 0
    finally:
        await settle(mode, client.close())
        server.close()

    with pytest.raises(DatabaseError, match="closed"):
        await settle(mode, client.reset_session())


async def test_mssql_repeated_close_direct_executemany_and_incremental_streaming() -> None:
    """Repeated close() releases lease once, execute_many avoids Sequence copy, and stream_arrow_batches is lazy."""
    sync_events: list[str] = []
    async_events: list[str] = []
    sync_seen_params: list[Any] = []
    async_seen_params: list[Any] = []
    sync_emitted = 0
    async_emitted = 0

    class _FakeSyncCursor:
        rowcount = 2

        def executemany(self, sql: str, params: Any) -> "_FakeSyncCursor":
            _ = sql
            sync_seen_params.append(params)
            return self

        def close(self) -> None:
            return None

    class _FakeSyncClient:
        closed = False
        in_transaction = False

        def cursor(self, *, lazy_begin: bool = False) -> _FakeSyncCursor:
            _ = lazy_begin
            return _FakeSyncCursor()

        def stream_arrow_batches(self, sql: str, params: Any, batch_size: int) -> Any:
            _ = (sql, params, batch_size)

            def _gen() -> Any:
                nonlocal sync_emitted
                for idx in range(3):
                    sync_emitted += 1
                    yield ArrowCursor(b"", rows=((idx,),), columns=("id",))

            return _gen()

        def release_lease(self) -> None:
            sync_events.append("release_lease")

        def close(self) -> None:
            self.closed = True
            sync_events.append("close")

    class _FakeAsyncCursor:
        rowcount = 2

        async def executemany(self, sql: str, params: Any) -> "_FakeAsyncCursor":
            _ = sql
            async_seen_params.append(params)
            return self

        async def close(self) -> None:
            return None

    class _FakeAsyncClient:
        closed = False
        in_transaction = False

        def cursor(self, *, lazy_begin: bool = False) -> _FakeAsyncCursor:
            _ = lazy_begin
            return _FakeAsyncCursor()

        async def stream_arrow_batches(self, sql: str, params: Any, batch_size: int) -> Any:
            _ = (sql, params, batch_size)

            def _gen() -> Any:
                nonlocal async_emitted
                for idx in range(3):
                    async_emitted += 1
                    yield ArrowCursor(b"", rows=((idx,),), columns=("id",))

            return _gen()

        def release_lease(self) -> None:
            async_events.append("release_lease")

        async def close(self) -> None:
            self.closed = True
            async_events.append("close")

    cfg = MSSQLConfig(host="127.0.0.1", port=1433, database="master")
    param_tuple = ((1,), (2,))

    sync_drv = SyncMSSQLDriver(cfg, broker=RecordingBroker(), client=cast("Any", _FakeSyncClient()))
    assert sync_drv.execute_many("INSERT INTO t VALUES (@p1)", param_tuple) == 2
    assert sync_seen_params[0] is param_tuple
    stream = sync_drv.stream_arrow_batches("SELECT id FROM t", batch_size=1)
    first = next(stream)
    assert first.to_pylist() == [{"id": 0}]
    assert sync_emitted == 1
    sync_drv.close()
    sync_drv.close()
    assert sync_events == ["release_lease", "close"]

    async_drv = AsyncMSSQLDriver(cfg, broker=AsyncRecordingBroker(), client=cast("Any", _FakeAsyncClient()))
    assert await async_drv.execute_many("INSERT INTO t VALUES (@p1)", param_tuple) == 2
    assert async_seen_params[0] is param_tuple
    astream = async_drv.stream_arrow_batches("SELECT id FROM t", batch_size=1)
    afirst = await anext(astream)
    assert afirst.to_pylist() == [{"id": 0}]
    assert async_emitted == 1
    await async_drv.close()
    await async_drv.close()
    assert async_events == ["release_lease", "close"]


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_execute_many_empty_and_single_pass_iterator_auth_retry(
    mode: Literal["sync", "async"],
) -> None:
    """`execute_many` skips empty iterators and materializes single-pass iterators once across auth retries."""

    class _TokenProvider:
        def __init__(self) -> None:
            self.token = "tok-1"
            self.invalidations = 0

        def invalidate(self) -> None:
            self.invalidations += 1

        def resolve_sync(self, *, force_refresh: bool = False) -> str:
            if force_refresh:
                self.token = "tok-2"
            return self.token

        async def resolve_async(self, *, force_refresh: bool = False) -> str:
            return self.resolve_sync(force_refresh=force_refresh)

    seen_batches: list[list[Any]] = []
    tokens_applied: list[str] = []
    attempts = 0

    class _Cursor:
        def __init__(self) -> None:
            self.rowcount = 0

        def _run(self, params: Any) -> Any:
            nonlocal attempts
            attempts += 1
            batch = list(params)
            seen_batches.append(batch)
            if attempts == 1:
                raise OperationalError("Login failed for user (18456)")
            self.rowcount = len(batch)
            return self

        def executemany(self, _sql: str, params: Any) -> Any:
            if mode == "async":

                async def _coro() -> Any:
                    return self._run(params)

                return _coro()
            return self._run(params)

        def close(self) -> Any:
            if mode == "async":

                async def _coro() -> None:
                    return None

                return _coro()
            return None

    class _Client:
        closed = False
        in_transaction = False

        def set_aad_token(self, token: str) -> None:
            tokens_applied.append(token)

        def cursor(self, *, lazy_begin: bool = False) -> _Cursor:
            _ = lazy_begin
            return _Cursor()

        def close(self) -> Any:
            self.closed = True
            if mode == "async":

                async def _coro() -> None:
                    return None

                return _coro()
            return None

    provider = _TokenProvider()
    cfg = MSSQLConfig(host="127.0.0.1", port=1433, database="master", token_provider=provider)
    driver_cls: Any = SyncMSSQLDriver if mode == "sync" else AsyncMSSQLDriver
    driver = driver_cls(cfg, client=cast("Any", _Client()))
    try:
        assert await settle(mode, driver.execute_many("INSERT INTO t VALUES (@p1)", cast("Any", iter(())))) == 0
        assert attempts == 0

        single_pass = ((idx,) for idx in (10, 20, 30))
        affected = await settle(mode, driver.execute_many("INSERT INTO t VALUES (@p1)", cast("Any", single_pass)))
        assert affected == 3
        assert attempts == 2
        assert seen_batches == [[(10,), (20,), (30,)], [(10,), (20,), (30,)]]
        assert provider.invalidations == 1
        assert tokens_applied[-1] == "tok-2"
    finally:
        await settle(mode, driver.close())


class _MssqlTypedParameter:
    """Minimal TypedParameter stand-in for testing Rust slow-path `.value` unwrapping."""

    def __init__(self, value: Any) -> None:
        self.value = value


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_cursor_wire_matrix_and_concurrent_guard(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async MSSQL cursors across DDL, DML, OUTPUT, binds, multi-set, errors, and in-flight guard."""
    server = LoopbackTdsServer()
    client: Any = (
        mssql_native.SyncMSSQLClient(server.dsn) if mode == "sync" else mssql_native.AsyncMSSQLClient(server.dsn)
    )
    cursor_cls: type[Any] = mssql_native.SyncMSSQLCursor if mode == "sync" else mssql_native.AsyncMSSQLCursor
    try:
        cur = client.cursor()
        assert isinstance(cur, cursor_cls)

        assert await settle(mode, cur.execute("SELECT 1 AS a, N'x' AS b")) is cur
        assert cur.description == (
            ("a", "int", None, None, None, None, None),
            ("b", "nvarchar", None, None, None, None, None),
        )
        assert cur.rowcount == 1
        assert await settle(mode, cur.fetchall()) == [(1, "x")]
        assert await settle(mode, cur.fetchone()) is None

        await settle(mode, cur.execute("CREATE TABLE #t (id INT)"))
        ddl_desc = cur.description
        assert ddl_desc is None
        assert await settle(mode, cur.fetchone()) is None
        assert await settle(mode, cur.fetchall()) == []

        await settle(mode, cur.execute("INSERT INTO #three (v) VALUES (1), (2), (3)"))
        ins_desc = cur.description
        assert ins_desc is None
        assert cur.rowcount == 3

        await settle(mode, cur.execute("INSERT INTO #t (id) OUTPUT inserted.id VALUES (101), (102)"))
        out_desc = cur.description
        assert out_desc == (("id", "int", None, None, None, None, None),)
        assert cur.rowcount == 2
        assert await settle(mode, cur.fetchall()) == [(101,), (102,)]

        await settle(mode, cur.execute("SELECT 'output' AS output"))
        str_desc = cur.description
        assert str_desc == (("output", "nvarchar", None, None, None, None, None),)
        assert await settle(mode, cur.fetchall()) == [("output",)]

        await settle(mode, cur.execute("SELECT 1 WHERE 1 = 0"))
        empty_desc = cur.description
        assert empty_desc is not None
        assert cur.rowcount == 0
        assert await settle(mode, cur.fetchall()) == []

        await settle(mode, cur.execute("SELECT ? + ?", (1, 2)))
        assert server.has_wire_text("SELECT @P1 + @P2")
        assert await settle(mode, cur.fetchall()) == [(3,)]

        await settle(mode, cur.execute("SELECT ? + ?", (_MssqlTypedParameter(1), _MssqlTypedParameter(2))))
        assert await settle(mode, cur.fetchall()) == [(3,)]

        await settle(mode, cur.execute("SELECT @a + @b", {"a": 1, "b": 2}))
        assert await settle(mode, cur.fetchall()) == [(3,)]

        await settle(mode, cur.execute("SELECT_MULTI"))
        multi_desc = cur.description
        assert multi_desc == (("first_id", "int", None, None, None, None, None),)
        assert cur.rowcount == 2
        cur.arraysize = 1
        assert await settle(mode, cur.fetchmany(0)) == []
        assert await settle(mode, cur.fetchmany()) == [(10,)]
        assert await settle(mode, cur.fetchall()) == [(20,)]

        assert (
            await settle(
                mode, cur.executemany("INSERT INTO #lazy_t VALUES (?)", [(1,), (2,), (_MssqlTypedParameter(3),)])
            )
            is cur
        )
        many_desc = cur.description
        assert many_desc is None
        assert cur.rowcount == 3

        await settle(mode, cur.execute("SELECT 1 AS a, N'x' AS b"))
        before_dup_desc = cur.description
        assert before_dup_desc is not None
        with pytest.raises(IntegrityError):
            await settle(mode, cur.execute("RAISE_DUP"))
        dup_desc = cur.description
        assert dup_desc is None
        assert cur.rowcount == -1
        dup_lastrowid = cur.lastrowid
        assert dup_lastrowid is None

        await settle(mode, cur.execute("SELECT 1 AS a, N'x' AS b"))
        with pytest.raises(ProgrammingError):
            await settle(mode, cur.execute("SELEC 1"))
        syntax_desc = cur.description
        assert syntax_desc is None
        assert cur.rowcount == -1

        if mode == "async":
            inflight_task = cur.execute("SLOW_CURSOR_HOLD")
            assert await asyncio.to_thread(server.slow_started.wait, 5.0)
            with pytest.raises(InterfaceError, match="cursor is already executing"):
                await cur.execute("SELECT 1")
            with pytest.raises(InterfaceError, match="cursor is already executing"):
                await cur.executemany("INSERT INTO #lazy_t VALUES (?)", [(1,)])
            server.release_slow.set()
            await inflight_task
            assert await cur.fetchall() == [(1,)]

        await settle(mode, cur.close())
    finally:
        server.release_slow.set()
        await settle(mode, client.close())
        server.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_cursor_lazy_begin_rollback_commit_and_fail_begin(mode: Literal["sync", "async"]) -> None:
    """Verify `lazy_begin=True` opens transactions on demand, rolls back rows, re-opens, and clears on begin failure."""
    server = LoopbackTdsServer()
    client: Any = (
        mssql_native.SyncMSSQLClient(server.dsn) if mode == "sync" else mssql_native.AsyncMSSQLClient(server.dsn)
    )
    try:
        default_cur = client.cursor()
        await settle(mode, default_cur.execute("INSERT INTO #lazy_t VALUES (1)"))
        in_tx = client.in_transaction
        assert in_tx is False
        assert server.received_tx_requests == []
        await settle(mode, default_cur.close())

        lazy_cur = client.cursor(lazy_begin=True)
        await settle(mode, lazy_cur.execute("INSERT INTO #lazy_t VALUES (2)"))
        in_tx = client.in_transaction
        assert in_tx is True
        assert server.received_tx_requests == [5]
        await settle(mode, lazy_cur.execute("SELECT COUNT(*) AS cnt FROM #lazy_t"))
        assert await settle(mode, lazy_cur.fetchone()) == (2,)
        await settle(mode, client.rollback())
        in_tx = client.in_transaction
        assert in_tx is False
        check_cur = client.cursor()
        await settle(mode, check_cur.execute("SELECT COUNT(*) AS cnt FROM #lazy_t"))
        assert await settle(mode, check_cur.fetchone()) == (1,)
        await settle(mode, check_cur.close())

        await settle(mode, lazy_cur.execute("INSERT INTO #lazy_t VALUES (3)"))
        in_tx = client.in_transaction
        assert in_tx is True
        await settle(mode, client.commit())
        in_tx = client.in_transaction
        assert in_tx is False

        await settle(mode, lazy_cur.executemany("INSERT INTO #lazy_t VALUES (?)", [(4,), (5,)]))
        in_tx = client.in_transaction
        assert in_tx is True
        await settle(mode, client.commit())
        in_tx = client.in_transaction
        assert in_tx is False
        assert server.received_tx_requests.count(5) == 3

        await settle(mode, lazy_cur.execute("SELECT 1 AS a, N'x' AS b"))
        lazy_desc = lazy_cur.description
        assert lazy_desc is not None
        await settle(mode, client.commit())
        server.fail_begin = True
        with pytest.raises(DatabaseError):
            await settle(mode, lazy_cur.execute("INSERT INTO #lazy_t VALUES (6)"))
        after_fail_desc = lazy_cur.description
        assert after_fail_desc is None
        assert lazy_cur.rowcount == -1
        await settle(mode, lazy_cur.close())
    finally:
        await settle(mode, client.close())
        server.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_client_lease_lifecycle(mode: Literal["sync", "async"]) -> None:
    """Verify MSSQL native client lease attach, idempotent release, replacement, close, and GC drop."""
    server = LoopbackTdsServer()
    client_cls: Any = mssql_native.SyncMSSQLClient if mode == "sync" else mssql_native.AsyncMSSQLClient
    try:
        calls: list[str] = []
        client = client_cls(server.dsn)
        client.attach_lease(lambda: calls.append("first"))
        client.release_lease()
        client.release_lease()
        assert calls == ["first"]

        client.attach_lease(lambda: calls.append("second"))
        client.attach_lease(lambda: calls.append("third"))
        assert calls == ["first", "second"]
        await settle(mode, client.close())
        assert calls == ["first", "second", "third"]

        gc_calls: list[int] = []
        gc_client: Any = client_cls(server.dsn)
        gc_client.attach_lease(lambda: gc_calls.append(1))
        del gc_client
        gc.collect()
        assert gc_calls == [1]
    finally:
        server.close()


async def test_async_mssql_cursor_ready_fetch_and_state_errors() -> None:
    """Verify `AsyncMSSQLCursor` completed awaitables, call-time close effect, and fetchmany await errors."""
    server = LoopbackTdsServer()
    client = mssql_native.AsyncMSSQLClient(server.dsn)
    try:
        cur = client.cursor()
        await cur.execute("SELECT 1 AS a, N'x' AS b")
        step = cur.fetchall().__await__()
        with pytest.raises(StopIteration) as exc_info:
            next(step)
        assert exc_info.value.value == [(1, "x")]

        with pytest.raises(ProgrammingError):
            await cur.fetchmany(-1)

        cur.close()
        pending_one = cur.fetchone()
        pending_many = cur.fetchmany()
        with pytest.raises(InterfaceError):
            await pending_one
        with pytest.raises(InterfaceError):
            await pending_many
    finally:
        await client.close()
        server.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_driver_native_cursor_query_matrix(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async MSSQL drivers route query methods, `cursor()`, `lazy_begin`, and closed checks natively."""
    driver_cls: Any = SyncMSSQLDriver if mode == "sync" else AsyncMSSQLDriver
    cursor_cls: Any = mssql_native.SyncMSSQLCursor if mode == "sync" else mssql_native.AsyncMSSQLCursor
    server = LoopbackTdsServer()
    driver = driver_cls(server.dsn)
    try:
        await settle(mode, driver.connect())

        cur = driver.cursor()
        assert isinstance(cur, cursor_cls)
        await settle(mode, cur.close())

        lazy_cur = driver.cursor(lazy_begin=True)
        await settle(mode, lazy_cur.execute("INSERT INTO #lazy_t VALUES (1)"))
        in_tx = driver.in_transaction
        assert in_tx is True
        await settle(mode, driver.rollback())
        in_tx = driver.in_transaction
        assert in_tx is False
        await settle(mode, lazy_cur.close())

        assert await settle(mode, driver.select("SELECT 1 AS a")) == [{"a": 1}]
        assert await settle(mode, driver.execute_with_description("SELECT 1 AS a, 2 AS b")) == ([(1, 2)], ("a", "b"))
        assert await settle(mode, driver.execute_tuples("SELECT 1 AS a, 2 AS b")) == [(1, 2)]
        assert await settle(mode, driver.execute("UPDATE two_rows SET v = 1")) == 2
        assert await settle(mode, driver.select("SELECT ? AS a", (5,))) == [{"a": 5}]
        assert await settle(mode, driver.execute_many("INSERT INTO #lazy_t VALUES (?)", [(1,), (2,), (3,)])) == 3

        assert await settle(mode, driver.select_one("SELECT 1 AS a")) == {"a": 1}
        assert await settle(mode, driver.select_one_or_none("SELECT_EMPTY")) is None
        assert await settle(mode, driver.select_value("SELECT 1 AS a", value_type=int)) == 1
        assert await settle(mode, driver.select_with_total("SELECT 1 AS a")) == ([{"a": 1}], 1)

        with pytest.raises(NotFoundError):
            await settle(mode, driver.select_value("SELECT_EMPTY"))
        with pytest.raises(IntegrityError):
            await settle(mode, driver.execute("RAISE_DUP"))

        await settle(mode, driver.close())
        with pytest.raises(OperationalError, match="closed"):
            driver.cursor()
        with pytest.raises(OperationalError, match="closed"):
            await settle(mode, driver.execute("SELECT 1"))
    finally:
        if not driver.closed:
            await settle(mode, driver.close())
        server.close()


async def test_async_mssql_driver_cursor_resolves_initial_entra_token_without_connect() -> None:
    """`AsyncMSSQLDriver.cursor()` resolves the initial Entra token on first execute without prior `connect()`."""
    seen_tokens: list[str | None] = []
    executed: list[tuple[str, Any]] = []

    class _FakeAsyncCursor:
        arraysize = 1
        description = (("ok", None, None, None, None, None, None),)
        rowcount = 1
        lastrowid = None

        async def execute(self, sql: str, params: Any = None) -> "_FakeAsyncCursor":
            executed.append((sql, params))
            return self

        async def executemany(self, sql: str, seq: Any) -> "_FakeAsyncCursor":
            executed.append((sql, list(seq)))
            return self

        async def fetchone(self) -> tuple[Any, ...] | None:
            return (1,)

        async def fetchall(self) -> list[tuple[Any, ...]]:
            return [(1,)]

        async def close(self) -> None:
            return None

    class _FakeAsyncClient:
        closed = False
        in_transaction = False

        def set_aad_token(self, token: str | None = None) -> None:
            seen_tokens.append(token)

        def cursor(self, *, lazy_begin: bool = False) -> _FakeAsyncCursor:
            _ = lazy_begin
            return _FakeAsyncCursor()

        async def close(self) -> None:
            self.closed = True

    async def _fetch_token(_scope: str) -> str:
        return "entra-initial-token"

    provider = AzureEntraTokenProvider(fetcher=_fetch_token)
    cfg = MSSQLConfig(host="127.0.0.1", port=1433, database="master", token_provider=provider)
    driver = AsyncMSSQLDriver(cfg, client=cast("Any", _FakeAsyncClient()))
    try:
        cur = driver.cursor()
        assert weakref.ref(cur)() is cur
        assert seen_tokens == []
        await cur.execute("SELECT 1 AS ok")
        assert seen_tokens == ["entra-initial-token"]
        assert executed == [("SELECT 1 AS ok", None)]
        assert await cur.fetchone() == (1,)
        await cur.close()
    finally:
        await driver.close()


def test_mssql_native_clients_and_cursors_support_weakref() -> None:
    """Sync and async MSSQL native clients and cursors support `weakref.ref` and `WeakSet`."""
    refs: weakref.WeakSet[Any] = weakref.WeakSet()
    sync_client = mssql_native.SyncMSSQLClient("mssql://sa:pw@127.0.0.1:1433/master")
    async_client = mssql_native.AsyncMSSQLClient("mssql://sa:pw@127.0.0.1:1433/master")
    sync_cursor = sync_client.cursor()
    async_cursor = async_client.cursor()
    refs.add(sync_client)
    refs.add(async_client)
    refs.add(sync_cursor)
    refs.add(async_cursor)
    assert len(refs) == 4
    assert weakref.ref(sync_client)() is sync_client
    assert weakref.ref(async_cursor)() is async_cursor
    sync_cursor.close()
    sync_client.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_cursor_nextset_advances_multi_result_sets(mode: Literal["sync", "async"]) -> None:
    """Verify `nextset()` steps through buffered `SELECT_MULTI` result sets and clears state when exhausted."""
    client_cls: Any = mssql_native.SyncMSSQLClient if mode == "sync" else mssql_native.AsyncMSSQLClient
    server = LoopbackTdsServer()
    client = client_cls(server.dsn)
    try:
        cur: Any = client.cursor()
        await settle(mode, cur.execute("SELECT_MULTI"))
        assert cur.description == (("first_id", "int", None, None, None, None, None),)
        assert cur.rowcount == 2
        assert await settle(mode, cur.fetchall()) == [(10,), (20,)]

        assert await settle(mode, cur.nextset()) is True
        assert cur.description == (("second_id", "int", None, None, None, None, None),)
        assert cur.rowcount == 1
        assert await settle(mode, cur.fetchall()) == [(99,)]

        assert await settle(mode, cur.nextset()) is False
        assert cur.description is None
        assert cur.rowcount == -1
        assert await settle(mode, cur.fetchall()) == []

        await settle(mode, cur.execute("SELECT_MULTI"))
        await settle(mode, cur.execute("SELECT 1 AS a"))
        assert await settle(mode, cur.fetchall()) == [(1,)]
        assert await settle(mode, cur.nextset()) is False

        await settle(mode, cur.close())
        with pytest.raises(InterfaceError):
            await settle(mode, cur.nextset())
    finally:
        await settle(mode, client.close())
        server.close()


@pytest.mark.parametrize(
    ("kwargs", "used_shm"),
    [({}, False), ({"threshold_rows": 3}, False), ({"threshold_rows": 2}, True), ({"threshold_rows": 0}, True)],
)
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_select_to_arrow_honors_threshold_rows(
    mode: Literal["sync", "async"], kwargs: dict[str, int], used_shm: bool
) -> None:
    """Results below ``threshold_rows`` stay inline and larger results use shared memory."""
    server = LoopbackTdsServer()
    driver: Any = SyncMSSQLDriver(server.dsn) if mode == "sync" else AsyncMSSQLDriver(server.dsn)
    try:
        with await settle(mode, driver.select_to_arrow("SELECT_ITEMS", **kwargs)) as cursor:
            assert isinstance(cursor, ArrowCursor)
            assert cursor.used_shm is used_shm
            assert cursor.row_count == 2
            assert cursor.columns == ["id", "label"]
            assert cursor.to_pylist() == [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}]
    finally:
        await settle(mode, driver.close())
        server.close()


@pytest.mark.parametrize(
    ("native_cls", "driver_cls"),
    [(mssql_native.SyncMSSQLClient, SyncMSSQLDriver), (mssql_native.AsyncMSSQLClient, AsyncMSSQLDriver)],
)
def test_mssql_stream_arrow_batches_native_and_driver_defaults_match(native_cls: Any, driver_cls: Any) -> None:
    """The native client and the Python driver use the same default ``batch_size``."""
    native_default = inspect.signature(native_cls.stream_arrow_batches).parameters["batch_size"].default
    driver_default = inspect.signature(driver_cls.stream_arrow_batches).parameters["batch_size"].default
    assert native_default == driver_default == 65_536


@pytest.mark.parametrize("threshold_rows", [0, 10])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_driver_typed_arrow_export_decimal_time_uuid(
    mode: Literal["sync", "async"],
    threshold_rows: int,
) -> None:
    """Verify MSSQL TDS Decimaln, Timen(7), and Guid export as typed Arrow Decimal128, Time64(ns), and arrow.uuid."""
    u1 = uuid.UUID("01020304-0506-0708-090a-0b0c0d0e0f10")
    u2 = uuid.UUID("f1e2d3c4-b5a6-9788-7766-554433221100")
    server = LoopbackTdsServer()
    driver: Any = SyncMSSQLDriver(server.dsn) if mode == "sync" else AsyncMSSQLDriver(server.dsn)
    try:
        with await settle(mode, driver.select_to_arrow("SELECT_TYPED_ARROW", threshold_rows=threshold_rows)) as cursor:
            assert isinstance(cursor, ArrowCursor)
            assert cursor.used_shm is (threshold_rows == 0)
            assert cursor.row_count == 3
            assert cursor.columns == ["amount", "event_time", "item_id"]

            table = cursor.to_pyarrow()
            amount_field = table.schema.field("amount")
            assert amount_field.type == pa.decimal128(9, 4)
            assert table["amount"].to_pylist() == [Decimal("12345.6789"), Decimal("-9876.5432"), None]

            time_field = table.schema.field("event_time")
            assert time_field.type == pa.time64("ns")
            assert table["event_time"].cast(pa.int64()).to_pylist() == [
                45_296_123_456_700,
                86_399_999_999_900,
                None,
            ]
            assert table["event_time"].to_pylist() == [
                datetime.time(12, 34, 56, 123456),
                datetime.time(23, 59, 59, 999999),
                None,
            ]

            uuid_field = table.schema.field("item_id")
            assert uuid_field.type == pa.uuid()
            assert uuid_field.type.storage_type == pa.binary(16)
            assert uuid_field.type.extension_name == "arrow.uuid"
            assert table["item_id"].to_pylist() == [u1, u2, None]
            assert table["item_id"].combine_chunks().storage.to_pylist() == [u1.bytes, u2.bytes, None]

            stream_table = pa.ipc.open_stream(pa.py_buffer(cursor.buffer_view())).read_all()
            assert stream_table.schema == table.schema
            assert stream_table.equals(table)
            assert stream_table["item_id"].to_pylist() == [u1, u2, None]
    finally:
        await settle(mode, driver.close())
        server.close()
