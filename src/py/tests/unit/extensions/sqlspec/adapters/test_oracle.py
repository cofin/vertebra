"""Unit tests for Vertebra SQLSpec Oracle adapter, sessions, cache-hit, and event stores."""

import asyncio
import contextlib
import inspect
import threading
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Generator, Iterator, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, cast

import pytest
from sqlspec.core.parameters import TypedParameter
from sqlspec.core.statement import StatementConfig
from sqlspec.data_dictionary import VersionInfo
from sqlspec.exceptions import DialectNotSupportedError as SQLSpecDialectNotSupportedError
from sqlspec.exceptions import MigrationError, UniqueViolationError

import vertebra.db.adapters.oracle._native as _oracle_native
from tests._support import enter_context, settle
from tests._support.sql import CountingAsyncCursor, CountingSyncCursor, TrackingStream
from tests._support.sql_adapters.oracle import (
    StubAsyncOracleClient,
    StubAsyncOracleCursor,
    StubAsyncOraclePool,
    StubSyncOracleClient,
    StubSyncOracleCursor,
    StubSyncOraclePool,
    reserve_closed_local_port,
)
from vertebra._vertebra import IntegrityError as NativeIntegrityError
from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse
from vertebra.db.adapters.oracle import AsyncOracleDriver, OracleConfig, SyncOracleDriver
from vertebra.db.adapters.oracle.notify import (
    AsyncOracleNotificationSource,
    OracleNotifyConfig,
)
from vertebra.db.driver import NotificationEvent
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncConfig,
    OracleAsyncEventsBackend,
    OracleConnectionParams,
    OracleDriverFeatures,
    OracleEventQueueStore,
    OraclePoolParams,
    OracleSessionContextConfig,
    OracleSyncConfig,
    OracleSyncEventsBackend,
    build_duality_etag_update_sql,
    extract_duality_view_etag,
    inject_duality_view_etag,
)
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncDriver as SQLSpecOracleAsyncDriver,
)
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleSyncDriver as SQLSpecOracleSyncDriver,
)
from vertebra.extensions.sqlspec.adapters.oracle.core import build_oracle_statement_config
from vertebra.extensions.sqlspec.adapters.oracle.driver import (
    _execute_accepts_suspend_on_success,
    _oracle_cache_hit_callables,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver
from vertebra.extensions.sqlspec.driver import _helpers as helpers_mod
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, decode_msgpack


class _FakeOracleCursor:
    """Minimal sync Oracle cursor double backed by `_FakeOracleClient`."""

    def __init__(self, client: "_FakeOracleClient") -> None:
        self._client = client
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = -1
        self.lastrowid: Any = None
        self.out_binds: dict[str, Any] = {}
        self._rows: list[tuple[Any, ...]] = []

    def execute(self, sql: str, params: Any = None, *, out_binds: Any = None) -> int:
        _ = out_binds
        upper = sql.lstrip().upper()
        if upper.startswith(("SELECT", "WITH")):
            self._client.executed.append((sql, params, {"select": True}))
            cols = list(self._client.rows[0].keys()) if self._client.rows else []
            self.description = tuple((col, None, None, None, None, None, None) for col in cols)
            self._rows = [tuple(row.get(col) for col in cols) for row in self._client.rows]
            self.rowcount = -1
            return 0
        self._client.executed.append((sql, params, {}))
        self.description = None
        self._rows = []
        self.rowcount = 1
        return 1

    def executemany(self, sql: str, parameter_sets: Any) -> int:
        batch = list(parameter_sets)
        self._client.executed.append((sql, batch, {"many": True}))
        self.description = None
        self._rows = []
        self.rowcount = len(batch)
        return len(batch)

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows = self._rows
        self._rows = []
        return rows

    def close(self) -> None:
        return None


class _FakeOracleSessionlessCursor(_FakeOracleCursor):
    """Fake Oracle cursor accepting `suspend_on_success` for 26ai sessionless tests."""

    def execute(
        self,
        sql: str,
        params: Any = None,
        *,
        suspend_on_success: bool = False,
        out_binds: Any = None,
    ) -> int:
        if suspend_on_success:
            _ = out_binds
            self._client.executed.append((sql, params, {"suspend_on_success": True}))
            self.description = None
            self._rows = []
            self.rowcount = 1
            return 1
        return super().execute(sql, params, out_binds=out_binds)


class _FakeAsyncOracleCursor:
    """Async Oracle cursor double delegating to `_FakeOracleCursor`."""

    def __init__(self, client: "_FakeAsyncOracleClient") -> None:
        self._sync = _FakeOracleCursor(client._sync)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._sync, name)

    async def execute(self, sql: str, params: Any = None, *, out_binds: Any = None) -> int:
        return self._sync.execute(sql, params, out_binds=out_binds)

    async def executemany(self, sql: str, parameter_sets: Any) -> int:
        return self._sync.executemany(sql, parameter_sets)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return self._sync.fetchall()

    async def close(self) -> None:
        return None


class _FakeAsyncOracleSessionlessCursor(_FakeAsyncOracleCursor):
    """Async fake Oracle cursor accepting `suspend_on_success` for 26ai sessionless tests."""

    def __init__(self, client: "_FakeAsyncOracleClient") -> None:
        self._sync = _FakeOracleSessionlessCursor(client._sync)

    async def execute(
        self, sql: str, params: Any = None, *, suspend_on_success: bool = False, out_binds: Any = None
    ) -> int:
        return cast("_FakeOracleSessionlessCursor", self._sync).execute(
            sql, params, suspend_on_success=suspend_on_success, out_binds=out_binds
        )


class _FakeOracleClient:
    """In-memory fake Oracle connection double for SQLSpec adapter session and 26ai lifecycle tests."""

    def __init__(self, *, rows: list[dict[str, Any]] | None = None, supports_sessionless: bool = True) -> None:
        self.executed: list[tuple[str, Any, dict[str, Any]]] = []
        self.rows: list[dict[str, Any]] = list(rows) if rows is not None else []
        self.in_transaction: bool = False
        self.rollbacks: int = 0
        self.commits: int = 0
        self.closed: bool = False
        self.transaction_priority: Any = None
        self.client_identifier: str | None = None
        self.sessionless_calls: list[tuple[str, Any]] = []
        self._supports_sessionless = supports_sessionless

    def begin(self) -> None:
        self.in_transaction = True

    def commit(self) -> None:
        self.in_transaction = False
        self.commits += 1

    def rollback(self) -> None:
        self.in_transaction = False
        self.rollbacks += 1

    def execute(self, sql: str, params: Any = None) -> int:
        self.executed.append((sql, params, {}))
        return 1

    def select(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self.executed.append((sql, params, {"select": True}))
        return list(self.rows)

    def query_with_columns(self, sql: str, params: Any = None) -> tuple[list[dict[str, Any]], list[str]]:
        self.executed.append((sql, params, {"select": True}))
        cols = list(self.rows[0].keys()) if self.rows else []
        return list(self.rows), cols

    @contextlib.contextmanager
    def checkout_cursor(self) -> Any:
        cursor = _FakeOracleCursor(self)
        try:
            yield cursor
        finally:
            cursor.close()

    def close(self) -> None:
        self.closed = True


class _FakeOracleSessionlessClient(_FakeOracleClient):
    """Fake Oracle connection exposing native 26ai sessionless transaction methods."""

    @contextlib.contextmanager
    def checkout_cursor(self) -> Any:
        cursor = _FakeOracleSessionlessCursor(self)
        try:
            yield cursor
        finally:
            cursor.close()

    def execute(self, sql: str, params: Any = None, *, suspend_on_success: bool = False) -> int:
        self.executed.append((sql, params, {"suspend_on_success": suspend_on_success}))
        return 1

    def begin_sessionless_transaction(
        self,
        transaction_id: bytes | None = None,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        txid = transaction_id if transaction_id is not None else b"generated-txid"
        self.in_transaction = True
        self.sessionless_calls.append(("begin", (txid, timeout, defer_round_trip)))
        return txid

    def resume_sessionless_transaction(
        self,
        transaction_id: bytes,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        self.in_transaction = True
        self.sessionless_calls.append(("resume", (transaction_id, timeout, defer_round_trip)))
        return transaction_id

    def suspend_sessionless_transaction(self) -> None:
        self.in_transaction = False
        self.sessionless_calls.append(("suspend", None))


class _FakeAsyncOracleClient:
    """Async fake Oracle connection delegating to `_FakeOracleClient`."""

    def __init__(self, *, rows: list[dict[str, Any]] | None = None, supports_sessionless: bool = True) -> None:
        self._sync = _FakeOracleClient(rows=rows, supports_sessionless=supports_sessionless)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._sync, name)

    def __setattr__(self, name: str, value: Any) -> None:
        if name == "_sync":
            super().__setattr__(name, value)
        else:
            setattr(self._sync, name, value)

    async def begin(self) -> None:
        self._sync.begin()

    async def commit(self) -> None:
        self._sync.commit()

    async def rollback(self) -> None:
        self._sync.rollback()

    async def execute(self, sql: str, params: Any = None) -> int:
        return self._sync.execute(sql, params)

    async def select(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        return self._sync.select(sql, params)

    async def query_with_columns(self, sql: str, params: Any = None) -> tuple[list[dict[str, Any]], list[str]]:
        return self._sync.query_with_columns(sql, params)

    @contextlib.asynccontextmanager
    async def checkout_cursor(self) -> Any:
        cursor = _FakeAsyncOracleCursor(self)
        try:
            yield cursor
        finally:
            await cursor.close()

    async def close(self) -> None:
        self._sync.close()


class _FakeAsyncOracleSessionlessClient(_FakeAsyncOracleClient):
    """Async fake Oracle connection exposing native 26ai sessionless transaction methods."""

    @contextlib.asynccontextmanager
    async def checkout_cursor(self) -> Any:
        cursor = _FakeAsyncOracleSessionlessCursor(self)
        try:
            yield cursor
        finally:
            await cursor.close()

    async def execute(self, sql: str, params: Any = None, *, suspend_on_success: bool = False) -> int:
        self.executed.append((sql, params, {"suspend_on_success": suspend_on_success}))
        return 1

    async def begin_sessionless_transaction(
        self, transaction_id: bytes | None = None, *, timeout: int = 60, defer_round_trip: bool = True
    ) -> bytes:
        txid = transaction_id if transaction_id is not None else b"async-generated-txid"
        self.in_transaction = True
        self.sessionless_calls.append(("begin", (txid, timeout, defer_round_trip)))
        return txid

    async def resume_sessionless_transaction(
        self, transaction_id: bytes, *, timeout: int = 60, defer_round_trip: bool = True
    ) -> bytes:
        self.in_transaction = True
        self.sessionless_calls.append(("resume", (transaction_id, timeout, defer_round_trip)))
        return transaction_id

    async def suspend_sessionless_transaction(self) -> None:
        self.in_transaction = False
        self.sessionless_calls.append(("suspend", None))


@pytest.mark.parametrize("raise_on_exit", [False, True], ids=["clean-exit", "error-exit"])
async def test_oracle_session_isolation_cleanup_hook_and_reset_on_release(
    mode: Literal["sync", "async"],
    raise_on_exit: bool,
) -> None:
    """OracleSyncConfig and OracleAsyncConfig isolate sessions, close streams, apply hooks, rollback, reset, and mark closed."""
    hook = OracleSessionContextConfig(
        client_identifier="tenant-user-42",
        contexts={"APP_CTX": {"TENANT_ID": "acme"}},
        reset_package=True,
        reset_on_release=True,
    )
    features: OracleDriverFeatures = {"reset_session_on_release": True, "session_context_hook": hook}
    conn_params: OracleConnectionParams = {
        "host": "ora.internal",
        "port": 1521,
        "service_name": "FREEPDB1",
        "user": "app_user",
        "password": "test-token-placeholder",
        "stmtcachesize": 128,
    }
    pool_params: OraclePoolParams = {"min_size": 1, "max_size": 5}
    conn: Any = _FakeAsyncOracleClient() if mode == "async" else _FakeOracleClient()
    cfg_cls: type[Any] = OracleAsyncConfig if mode == "async" else OracleSyncConfig
    driver_cls: type[Any] = SQLSpecOracleAsyncDriver if mode == "async" else SQLSpecOracleSyncDriver

    cfg = cfg_cls(
        conn_params,
        pool_config=pool_params,
        connection_instance=conn,
        share_pool=False,
        driver_features=features,
    )
    assert cfg.driver_config.statement_cache_size == 128
    assert cfg.driver_config.pool_max_size == 5

    stream = TrackingStream()
    with pytest.raises(RuntimeError, match="oracle session error") if raise_on_exit else contextlib.nullcontext():
        async with enter_context(mode, cfg.provide_session()) as d1, enter_context(mode, cfg.provide_session()) as d2:
            assert d1 is not d2
            assert isinstance(d1, driver_cls)
            d1._register_open_stream(stream)
            await settle(mode, d1.begin())
            assert conn.in_transaction is True
            if raise_on_exit:
                raise RuntimeError("oracle session error")

    assert stream.closed_errors == [raise_on_exit]
    assert d1.connection is not conn and d2.connection is not conn
    assert not cast("bool", conn.in_transaction) and conn.rollbacks >= 1
    sql_log = [sql for sql, _, _ in conn.executed]
    for marker in (
        "DBMS_SESSION.SET_IDENTIFIER",
        "DBMS_SESSION.SET_CONTEXT",
        "DBMS_SESSION.CLEAR_IDENTIFIER",
        "DBMS_SESSION.CLEAR_CONTEXT",
        "DBMS_SESSION.RESET_PACKAGE",
    ):
        assert any(marker in sql for sql in sql_log)

    async with enter_context(mode, cfg.provide_connection()) as leased:
        assert cast("Any", leased) is conn
        await settle(mode, leased.begin())
    assert not cast("bool", conn.in_transaction) and conn.client_identifier is None
    await settle(mode, cfg.close())


async def test_oracle_replicas_routing_session_and_fallback(mode: Literal["sync", "async"]) -> None:
    """OracleSyncConfig and OracleAsyncConfig route replica reads and primary writes cleanly."""
    client_cls: type[Any] = _FakeAsyncOracleClient if mode == "async" else _FakeOracleClient
    cfg_cls: type[Any] = OracleAsyncConfig if mode == "async" else OracleSyncConfig
    primary_conn = client_cls()
    replica_conn = client_cls(rows=[{"id": 42}])
    replica_cfg = cfg_cls(
        "oracle://scott:test-token-placeholder@replica.internal:1521/FREEPDB1",
        connection_instance=replica_conn,
        share_pool=False,
        is_replica=True,
    )
    primary_cfg = cfg_cls(
        "oracle://scott:test-token-placeholder@primary.internal:1521/FREEPDB1",
        connection_instance=primary_conn,
        share_pool=False,
        replicas=[replica_cfg],
    )
    assert primary_cfg.has_replicas is True
    async with enter_context(mode, primary_cfg.provide_replica_session()) as rep_driver:
        assert await settle(mode, rep_driver.select("SELECT id FROM orders_view")) == [{"id": 42}]
    assert len(primary_conn.executed) == 0

    routing = primary_cfg.provide_routing_session()
    assert await settle(mode, routing.select("SELECT id FROM orders_view")) == [{"id": 42}]
    await settle(mode, routing.execute("INSERT INTO orders_view (id) VALUES (:1)", 7))
    assert any("INSERT INTO orders_view" in sql for sql, _, _ in primary_conn.executed)
    await settle(mode, primary_cfg.close())


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ({"_metadata": {"etag": "ABC123"}}, "ABC123"),
        ({"DATA": {"_metadata": {"etag": "DEF456"}, "name": "order"}}, "DEF456"),
        ({"data": '{"_metadata": {"etag": "GHI789"}}'}, "GHI789"),
        ('{"_metadata": {"etag": "JKL012"}}', "JKL012"),
        (b'{"data": {"_metadata": {"etag": "MNO345"}}}', "MNO345"),
        ({"id": 1}, None),
        ("not-json", None),
    ],
)
def test_oracle_duality_view_etag_extract_inject_and_update_sql(
    payload: Mapping[str, Any] | str | bytes,
    expected: str | None,
) -> None:
    """Oracle 26ai Duality View helpers extract, inject, and validate optimistic-concurrency UPDATE SQL."""
    assert extract_duality_view_etag(payload) == expected

    doc: dict[str, Any] = {"orderId": 10, "_metadata": {"asof": "123"}}
    injected = inject_duality_view_etag(doc, "ETAG99")
    assert injected["_metadata"] == {"asof": "123", "etag": "ETAG99"}
    assert "_metadata" in doc and "etag" not in doc["_metadata"]

    sql = build_duality_etag_update_sql("APP.ORDERS_DV", id_column="ORDER_ID", data_column="DOC", etag_param="etag")
    assert sql == (
        "UPDATE APP.ORDERS_DV SET DOC = :data WHERE ORDER_ID = :id AND JSON_VALUE(DOC, '$._metadata.etag') = :etag"
    )
    with pytest.raises(ImproperConfigurationError):
        build_duality_etag_update_sql("ORDERS_DV; DROP TABLE users")
    with pytest.raises(ImproperConfigurationError):
        build_duality_etag_update_sql("ORDERS_DV", id_column="ID = 1 OR 1=1")


async def test_oracle_26ai_sessionless_transaction_priority_and_unsupported_error(
    mode: Literal["sync", "async"],
) -> None:
    """Sessionless transactions, suspend_on_success, transaction priority, and DialectNotSupportedError behave cleanly."""
    conn: Any = _FakeAsyncOracleSessionlessClient() if mode == "async" else _FakeOracleSessionlessClient()
    driver_cls: type[Any] = SQLSpecOracleAsyncDriver if mode == "async" else SQLSpecOracleSyncDriver
    driver = driver_cls(conn)

    await settle(mode, driver.set_transaction_priority("HIGH"))
    assert conn.transaction_priority == "HIGH"
    with pytest.raises(ImproperConfigurationError):
        await settle(mode, driver.set_transaction_priority("CRITICAL"))

    async with enter_context(mode, driver.sessionless_transaction("tx-order-1", timeout=30)) as txid:
        assert txid == b"tx-order-1"
        assert driver.sessionless_transaction_id == b"tx-order-1"
        await settle(mode, driver.execute("INSERT INTO orders VALUES (:id)", id=1))
    assert driver.sessionless_transaction_id is None
    assert [op for op, _ in conn.sessionless_calls] == ["begin", "suspend"]

    with pytest.raises(RuntimeError, match="boom"):
        async with enter_context(
            mode, driver.sessionless_transaction("tx-order-1", resume=True, rollback_on_error=True)
        ):
            raise RuntimeError("boom")
    assert conn.rollbacks == 1 and driver.sessionless_transaction_id is None

    await settle(mode, driver.begin_sessionless_transaction("tx-order-2"))
    await settle(mode, driver.execute("UPDATE orders SET status = :s", s="done", suspend_on_success=True))
    assert conn.executed[-1][2]["suspend_on_success"] is True
    assert driver.sessionless_transaction_id is None

    with pytest.raises(ImproperConfigurationError):
        await settle(mode, driver.begin_sessionless_transaction("x" * 65))
    with pytest.raises(ImproperConfigurationError):
        await settle(mode, driver.begin_sessionless_transaction("tx-ok", timeout=0))

    unsupported = driver_cls(_FakeAsyncOracleClient() if mode == "async" else _FakeOracleClient())
    with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
        await settle(mode, unsupported.begin_sessionless_transaction("tx-unsupported"))
    with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
        await settle(mode, unsupported.resume_sessionless_transaction("tx-unsupported"))
    with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
        await settle(mode, unsupported.suspend_sessionless_transaction())
    with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
        await settle(mode, unsupported.execute("UPDATE orders SET status = :s", s="done", suspend_on_success=True))


class _CountingOracleSyncCursor(CountingSyncCursor):
    """Proxy around a sync Oracle cursor counting native execute and fetchall calls."""

    def __init__(self, inner: Any, counts: dict[str, int]) -> None:
        super().__init__(inner, counts)

    def execute(self, sql: str, params: Any = (), *, out_binds: Any = None) -> Any:
        if out_binds is not None:
            self._bump("execute")
            assert self._inner is not None
            return self._inner.execute(sql, params, out_binds=out_binds)
        return super().execute(sql, params)

    @property
    def out_binds(self) -> Any:
        assert self._inner is not None
        return self._inner.out_binds


class _CountingOracleAsyncCursor(CountingAsyncCursor):
    """Proxy around an async Oracle cursor counting native execute and fetchall calls."""

    def __init__(self, inner: Any, counts: dict[str, int]) -> None:
        super().__init__(inner, counts)

    async def execute(self, sql: str, params: Any = (), *, out_binds: Any = None) -> Any:
        if out_binds is not None:
            self._bump("execute")
            return await self._inner.execute(sql, params, out_binds=out_binds)
        return await super().execute(sql, params)

    @property
    def out_binds(self) -> Any:
        return self._inner.out_binds


class _CountingOracleDriverProxyBase:
    """Shared proxy state wrapping an Oracle driver with `checkout_cursor()` call counting."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self.config = inner.config
        self.counts: dict[str, int] = {}
        self.checkout_calls: int = 0
        self.execute_with_description = inner.execute_with_description
        self.execute_dml = inner.execute_dml

    @property
    def _last_out_binds(self) -> Any:
        return self._inner.out_binds

    @_last_out_binds.setter
    def _last_out_binds(self, value: Any) -> None:
        self._inner._last_out_binds = value

    @property
    def out_binds(self) -> Any:
        return self._last_out_binds


class _CountingOracleSyncDriverProxy(_CountingOracleDriverProxyBase):
    """Proxy around `SyncOracleDriver` wrapping `checkout_cursor()` with call counting."""

    @contextlib.contextmanager
    def checkout_cursor(self, *, lazy_begin: bool = False) -> Generator[_CountingOracleSyncCursor]:
        self.checkout_calls += 1
        with self._inner.checkout_cursor(lazy_begin=lazy_begin) as cur:
            yield _CountingOracleSyncCursor(cur, self.counts)


class _CountingOracleAsyncDriverProxy(_CountingOracleDriverProxyBase):
    """Proxy around `AsyncOracleDriver` wrapping `checkout_cursor()` with call counting."""

    @contextlib.asynccontextmanager
    async def checkout_cursor(self, *, lazy_begin: bool = False) -> AsyncGenerator[_CountingOracleAsyncCursor]:
        self.checkout_calls += 1
        async with self._inner.checkout_cursor(lazy_begin=lazy_begin) as cur:
            yield _CountingOracleAsyncCursor(cur, self.counts)


class _OracleMatrixStubClient(StubSyncOracleClient):
    """Stub Oracle client servicing SELECT, UPDATE, execute_many, RETURNING INTO, and ORA-00001."""

    def query(
        self,
        sql: str,
        params: Any = None,
        *,
        fetch_decimals: bool = False,
        enable_lowercase_column_names: bool | None = None,
        out_binds: Any = None,
    ) -> _oracle_native.OracleQueryResult:
        _ = (fetch_decimals, enable_lowercase_column_names, out_binds)
        self.calls.append(("query", {"sql": sql, "params": params}))
        if "FROM dual" in sql:
            return _oracle_native.OracleQueryResult(
                [_oracle_native.OracleColumn("A", "NUMBER")],
                [(1,)],
                rowcount=1,
            )
        return _oracle_native.OracleQueryResult([], [], rowcount=0)

    def execute(
        self,
        sql: str,
        params: Any = None,
        *,
        out_binds: Any = None,
        fetch_decimals: bool = False,
        enable_lowercase_column_names: bool | None = None,
    ) -> _oracle_native.OracleQueryResult:
        _ = (fetch_decimals, enable_lowercase_column_names)
        self.calls.append(("execute", {"sql": sql, "params": params, "out_binds": out_binds}))
        if "DUP_FAIL" in sql:
            raise NativeIntegrityError("ORA-00001: unique constraint violated")
        if "RETURNING" in sql.upper():
            return _oracle_native.OracleQueryResult([], [], rowcount=1, out_binds={"id": 42})
        if sql.strip().upper().startswith("UPDATE"):
            return _oracle_native.OracleQueryResult([], [], rowcount=2)
        return _oracle_native.OracleQueryResult([], [], rowcount=1)


async def test_oracle_sqlspec_single_call_rows_dml_many_returning_and_errors(mode: Literal["sync", "async"]) -> None:
    """Cache hits avoid cursors on SELECT and retain cursor semantics for batched writes and OUT binds."""
    session, proxy, _ = _build_oracle_cache_hit_fixture(mode, client_factory=_OracleMatrixStubClient)

    assert await settle(mode, session.select("SELECT 1 AS a FROM dual")) == [{"a": 1}]
    proxy.counts.clear()
    assert await settle(mode, session.select("SELECT 1 AS a FROM dual")) == [{"a": 1}]
    assert proxy.counts == {}

    typed_res = await settle(
        mode, session.execute("UPDATE items SET name = :name", name=TypedParameter("updated", str))
    )
    assert typed_res.rows_affected == 2

    many_res = await settle(
        mode,
        session.execute_many(
            "INSERT INTO items (id, name) VALUES (:id, :name)",
            [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}, {"id": 3, "name": "c"}],
        ),
    )
    assert many_res.rows_affected == 3

    out_var = _oracle_native.OracleOutBindVar("NUMBER")
    ret_res = await settle(
        mode,
        session.execute(
            "INSERT INTO items (name) VALUES (:name) RETURNING id INTO :id",
            {"name": "alpha", "id": out_var},
        ),
    )
    assert ret_res.all() == [{"id": 42}]
    assert out_var.getvalue() == 42
    assert proxy.out_binds == {"id": 42}

    with pytest.raises(UniqueViolationError):
        await settle(mode, session.execute("INSERT INTO DUP_FAIL (id) VALUES (:id)", id=1))


async def test_oracle_sqlspec_pooled_session_checks_out_and_returns_one_client_per_statement(
    mode: Literal["sync", "async"],
) -> None:
    """Verify two statements on a pooled Oracle SQLSpec session each check out and return one client."""

    class _CountingSyncPool(StubSyncOraclePool):
        def __init__(self) -> None:
            super().__init__(min_size=1, max_size=4)
            self.acquire_count = 0

        def acquire(self, **kwargs: Any) -> Any:
            self.acquire_count += 1
            return super().acquire(**kwargs)

    class _CountingAsyncPool(StubAsyncOraclePool):
        def __init__(self) -> None:
            super().__init__(min_size=1, max_size=4)
            self.acquire_count = 0

        async def acquire(self, **kwargs: Any) -> Any:
            self.acquire_count += 1
            return await super().acquire(**kwargs)

    if mode == "sync":
        pool: Any = _CountingSyncPool()
        client: Any = _OracleMatrixStubClient()
        native_cls: type[Any] = SyncOracleDriver
        session_cls: type[Any] = SQLSpecOracleSyncDriver
    else:
        pool = _CountingAsyncPool()
        client = StubAsyncOracleClient()
        client._sync = _OracleMatrixStubClient()
        native_cls = AsyncOracleDriver
        session_cls = SQLSpecOracleAsyncDriver
    pool._idle = [client]
    pool.created_clients = [client]
    session = session_cls(native_cls(OracleConfig(), pool=pool))

    assert await settle(mode, session.select("SELECT 1 AS a FROM dual")) == [{"a": 1}]
    assert pool.borrowed_size == 0 and pool.acquire_count == 1
    assert await settle(mode, session.select("SELECT 1 AS a FROM dual")) == [{"a": 1}]
    assert pool.borrowed_size == 0 and pool.acquire_count == 2


class _NoCheckoutCursorOracleConnection:
    """Minimal connection double omitting `checkout_cursor`."""


def _build_oracle_cache_hit_fixture(
    mode: str,
    *,
    client_factory: Callable[[], StubSyncOracleClient] | None = None,
    statement_config: StatementConfig | None = None,
) -> tuple[Any, Any, Any]:
    """Build `(adapter, proxy, stub_client)` for sync or async Oracle cache-hit tests."""
    if mode == "sync":
        client = client_factory() if client_factory is not None else StubSyncOracleClient()
        native = SyncOracleDriver(OracleConfig(), client=client)
        proxy: Any = _CountingOracleSyncDriverProxy(native)
        adapter: Any = SQLSpecOracleSyncDriver(proxy, statement_config=statement_config)
        return adapter, proxy, client
    async_client = StubAsyncOracleClient()
    if client_factory is not None:
        async_client._sync = client_factory()
    async_native = AsyncOracleDriver(OracleConfig(), client=async_client)
    async_proxy: Any = _CountingOracleAsyncDriverProxy(async_native)
    async_adapter: Any = SQLSpecOracleAsyncDriver(async_proxy, statement_config=statement_config)
    return async_adapter, async_proxy, async_client


def _wrap_oracle_cache_hit_state(adapter: Any, mode: str) -> dict[str, int]:
    """Wrap the first two callables in `adapter._cache_hit_state` to count cached invocations."""
    counts = {"fetch": 0, "dml": 0}
    orig_fetch, orig_dml, mapper, *rest = adapter._cache_hit_state
    is_async = mode == "async"

    def _wrap(fn: Any, key: str) -> Any:
        if is_async:

            async def _async(*args: Any, **kwargs: Any) -> Any:
                counts[key] += 1
                return await fn(*args, **kwargs)

            return _async

        def _sync(*args: Any, **kwargs: Any) -> Any:
            counts[key] += 1
            return fn(*args, **kwargs)

        return _sync

    runner = BaseAsyncDriver._run_cached_statement if is_async else BaseSyncDriver._run_cached_statement
    adapter.set_cached_statement_executor(
        runner, state=(_wrap(orig_fetch, "fetch"), _wrap(orig_dml, "dml"), mapper, *rest)
    )
    return counts


@pytest.mark.parametrize(
    ("sql", "expected_key", "other_key"),
    [
        ("SELECT 1 AS a FROM dual", "fetch", "dml"),
        ("UPDATE t SET a = 2", "dml", "fetch"),
    ],
    ids=["select", "update"],
)
async def test_oracle_cache_hit_makes_one_native_call_without_checkout(
    mode: Literal["sync", "async"],
    sql: str,
    expected_key: str,
    other_key: str,
) -> None:
    """A cached query or write invokes its native method without checking out a cursor."""
    adapter, proxy, client = _build_oracle_cache_hit_fixture(mode, client_factory=_OracleMatrixStubClient)
    counts = _wrap_oracle_cache_hit_state(adapter, mode)

    await settle(mode, adapter.execute(sql))
    before_checkouts = proxy.checkout_calls
    client.calls.clear()
    counts["fetch"] = counts["dml"] = 0

    await settle(mode, adapter.execute(sql))
    assert counts[expected_key] == 1 and counts[other_key] == 0
    assert proxy.checkout_calls == before_checkouts
    operation = "fetch_rows" if expected_key == "fetch" else "execute_dml"
    assert [name for name, _ in client.calls].count(operation) == 1


@pytest.mark.parametrize(
    ("sql", "result_factory"),
    [
        (
            "SELECT 1 AS a FROM dual",
            lambda: _oracle_native.OracleQueryResult([_oracle_native.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1),
        ),
        (
            "SELECT a FROM empty_items",
            lambda: _oracle_native.OracleQueryResult([_oracle_native.OracleColumn("A", "NUMBER")], [], rowcount=0),
        ),
        ("UPDATE t SET a = 2", lambda: _oracle_native.OracleQueryResult([], [], rowcount=2)),
        (
            "INSERT INTO t (a) VALUES (1)",
            lambda: _oracle_native.OracleQueryResult([], [], rowcount=1, lastrowid="AAAR3sAAEAAAACXAAB"),
        ),
    ],
    ids=["select", "empty_select", "update", "insert"],
)
async def test_oracle_cache_hit_result_matches_method_path(
    mode: Literal["sync", "async"],
    sql: str,
    result_factory: Callable[[], _oracle_native.OracleQueryResult],
) -> None:
    """Verify cached executor results match the method path across select, empty select, update, and insert."""
    exec_adapter, _, exec_client = _build_oracle_cache_hit_fixture(mode)
    method_adapter, _, method_client = _build_oracle_cache_hit_fixture(mode)
    method_adapter.set_cached_statement_executor(None)
    counts = _wrap_oracle_cache_hit_state(exec_adapter, mode)

    exec_client.queued_results.extend([result_factory(), result_factory()])
    method_client.queued_results.extend([result_factory(), result_factory()])

    await settle(mode, exec_adapter.execute(sql))
    await settle(mode, method_adapter.execute(sql))
    counts["fetch"] = counts["dml"] = 0

    exec_res = await settle(mode, exec_adapter.execute(sql))
    method_res = await settle(mode, method_adapter.execute(sql))

    assert counts["fetch"] + counts["dml"] == 1
    assert exec_res.all() == method_res.all() and exec_res.column_names == method_res.column_names
    assert (
        exec_res.rows_affected == method_res.rows_affected and exec_res.last_inserted_id == method_res.last_inserted_id
    )
    if sql.startswith("INSERT"):
        assert exec_res.last_inserted_id == "AAAR3sAAEAAAACXAAB"


async def test_oracle_cache_hit_records_out_binds(mode: Literal["sync", "async"]) -> None:
    """Verify cached runs update `connection._last_out_binds` to cursor `out_binds` and clear it to `None`."""
    adapter, proxy, client = _build_oracle_cache_hit_fixture(mode)
    counts = _wrap_oracle_cache_hit_state(adapter, mode)
    first_sql, second_sql = "UPDATE out_bind_tbl SET a = 1", "UPDATE out_bind_tbl SET a = 2"
    client.queued_results.extend(
        [
            _oracle_native.OracleQueryResult([], [], rowcount=1, out_binds={"out": 99}),
            _oracle_native.OracleQueryResult([], [], rowcount=1, out_binds=None),
            _oracle_native.OracleQueryResult([], [], rowcount=1, out_binds={"out": 99}),
            _oracle_native.OracleQueryResult([], [], rowcount=1, out_binds=None),
        ]
    )
    await settle(mode, adapter.execute(first_sql))
    await settle(mode, adapter.execute(second_sql))
    counts["fetch"] = counts["dml"] = 0

    await settle(mode, adapter.execute(first_sql))
    assert counts["dml"] == 1 and proxy._last_out_binds == {"out": 99}
    await settle(mode, adapter.execute(second_sql))
    assert counts["dml"] == 2 and proxy._last_out_binds is None


async def test_oracle_cached_out_vars_require_cursors(mode: Literal["sync", "async"]) -> None:
    """An OUT descriptor on a cached statement still populates the variable and the connection."""
    adapter, proxy, _ = _build_oracle_cache_hit_fixture(mode, client_factory=_OracleMatrixStubClient)
    sql = "INSERT INTO items (name) VALUES (:name) RETURNING id INTO :id"
    _, run_dml, *_ = adapter._cache_hit_state
    out = _oracle_native.OracleOutBindVar("NUMBER")
    rowcount, _ = await settle(mode, run_dml(sql, {"name": "b", "id": out}))
    assert proxy.checkout_calls == 1 and rowcount == 1 and out.getvalue() == 42 and proxy.out_binds == {"id": 42}
    await settle(mode, adapter.execute("SELECT 1 AS a FROM dual"))
    proxy._last_out_binds = {"id": 99}
    before = proxy.checkout_calls
    await settle(mode, adapter.execute("SELECT 1 AS a FROM dual"))
    assert proxy.checkout_calls == before and proxy.out_binds is None


async def test_oracle_execute_response_and_sessionless_options(mode: Literal["sync", "async"]) -> None:
    """Response options leave ordinary bind names available and reject incompatible sessionless requests."""
    adapter, proxy, client = _build_oracle_cache_hit_fixture(mode, client_factory=_OracleMatrixStubClient)
    sql = "SELECT 1 AS a FROM dual"
    json = await settle(mode, adapter.execute(sql, return_format="json_bytes", response_status=201))
    packed = await settle(mode, adapter.execute(sql, return_format="msgpack_bytes", response_status=202))
    assert isinstance(json, RawJsonResponse) and isinstance(packed, RawMsgPackResponse)
    assert (json.status, packed.status) == (201, 202) and decode_json(json) == decode_msgpack(packed) == [{"a": 1}]
    await settle(mode, adapter.execute("SELECT :response_status AS a FROM dual", response_status=22))
    assert client.calls[-1][1]["params"] == {"response_status": 22}
    before = proxy.checkout_calls
    client.calls.clear()
    with pytest.raises(ValueError, match="return_format cannot be combined"):
        await settle(mode, adapter.execute(sql, return_format="json_bytes", suspend_on_success=True))
    with pytest.raises(ValueError, match="json_decode_mode"):
        await settle(mode, adapter.execute(sql, json_decode_mode="bad", suspend_on_success=True))
    assert proxy.checkout_calls == before and client.calls == []


async def test_oracle_cache_hit_not_registered_with_execution_args(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Oracle adapters route cached runs through with_cursor when `statement_config.execution_args` is non-empty."""
    config = build_oracle_statement_config().replace(execution_args={"out_binds": {"out": "NUMBER"}})
    adapter, _, _ = _build_oracle_cache_hit_fixture(
        mode, client_factory=_OracleMatrixStubClient, statement_config=config
    )
    adapter_cls = type(adapter)
    with_cursor_calls = 0
    orig_with_cursor = adapter_cls.with_cursor

    def _counted_with_cursor(self: Any, connection: Any) -> Any:
        nonlocal with_cursor_calls
        with_cursor_calls += 1
        return orig_with_cursor(self, connection)

    monkeypatch.setattr(adapter_cls, "with_cursor", _counted_with_cursor)
    first = await settle(mode, adapter.execute("SELECT 1 AS a FROM dual"))
    with_cursor_calls = 0
    second = await settle(mode, adapter.execute("SELECT 1 AS a FROM dual"))
    assert with_cursor_calls == 1 and first.all() == [{"a": 1}] and second.all() == [{"a": 1}]


async def test_oracle_cache_hit_not_registered_without_checkout_cursor(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Oracle adapters route cached runs through with_cursor when the connection lacks `checkout_cursor` at init."""
    conn: Any = _NoCheckoutCursorOracleConnection()
    adapter_cls: type[Any] = SQLSpecOracleSyncDriver if mode == "sync" else SQLSpecOracleAsyncDriver
    adapter: Any = adapter_cls(conn)
    _, proxy, _ = _build_oracle_cache_hit_fixture(mode, client_factory=_OracleMatrixStubClient)
    conn.checkout_cursor = proxy.checkout_cursor

    with_cursor_calls = 0
    orig_with_cursor = adapter_cls.with_cursor

    def _counted_with_cursor(self: Any, connection: Any) -> Any:
        nonlocal with_cursor_calls
        with_cursor_calls += 1
        return orig_with_cursor(self, connection)

    monkeypatch.setattr(adapter_cls, "with_cursor", _counted_with_cursor)
    await settle(mode, adapter.execute("SELECT 1 AS a FROM dual"))
    with_cursor_calls = 0
    cached = await settle(mode, adapter.execute("SELECT 1 AS a FROM dual"))
    assert with_cursor_calls == 1 and cached.all() == [{"a": 1}]


async def test_oracle_cache_hit_errors_match_method_path(mode: Literal["sync", "async"]) -> None:
    """Verify native errors on a cached statement map identically to the method path and preserve `__cause__`."""
    exec_adapter, exec_proxy, exec_client = _build_oracle_cache_hit_fixture(mode)
    method_adapter, _, method_client = _build_oracle_cache_hit_fixture(mode)
    method_adapter.set_cached_statement_executor(None)
    counts = _wrap_oracle_cache_hit_state(exec_adapter, mode)

    exec_native_err = NativeIntegrityError("ORA-00001: unique constraint violated")
    method_native_err = NativeIntegrityError("ORA-00001: unique constraint violated")
    sql = "INSERT INTO err_tbl (id) VALUES (1)"
    exec_client.queued_results.extend([_oracle_native.OracleQueryResult([], [], rowcount=1), exec_native_err])
    method_client.queued_results.extend([_oracle_native.OracleQueryResult([], [], rowcount=1), method_native_err])

    await settle(mode, exec_adapter.execute(sql))
    await settle(mode, method_adapter.execute(sql))
    before_checkouts = exec_proxy.checkout_calls
    counts["fetch"] = counts["dml"] = 0

    with pytest.raises(UniqueViolationError) as exec_exc_info:
        await settle(mode, exec_adapter.execute(sql))
    with pytest.raises(UniqueViolationError) as method_exc_info:
        await settle(mode, method_adapter.execute(sql))

    assert type(exec_exc_info.value) is type(method_exc_info.value)
    assert exec_exc_info.value.__cause__ is exec_native_err
    assert counts["dml"] == 1 and exec_proxy.checkout_calls == before_checkouts


async def test_oracle_suspend_on_success_skips_executor(mode: Literal["sync", "async"]) -> None:
    """Verify `execute(..., suspend_on_success=True)` bypasses the cache-hit executor."""
    adapter: Any = (
        SQLSpecOracleSyncDriver(_FakeOracleSessionlessClient())
        if mode == "sync"
        else SQLSpecOracleAsyncDriver(_FakeAsyncOracleSessionlessClient())
    )
    counts = _wrap_oracle_cache_hit_state(adapter, mode)
    sql = "UPDATE sessionless_orders SET status = 'done'"
    await settle(mode, adapter.execute(sql, suspend_on_success=True))
    await settle(mode, adapter.execute(sql, suspend_on_success=True))
    assert counts["fetch"] == 0 and counts["dml"] == 0


@pytest.mark.parametrize("hook_name", ["with_cursor", "resolve_last_inserted_id"])
async def test_oracle_subclass_overriding_watched_hook_declines_executor(
    mode: Literal["sync", "async"], hook_name: str
) -> None:
    """Verify subclasses of OracleSyncDriver/OracleAsyncDriver overriding a watched hook invoke it on a cached execute."""
    base_cls: type[Any] = SQLSpecOracleSyncDriver if mode == "sync" else SQLSpecOracleAsyncDriver
    override_calls = 0

    def _override(self: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal override_calls
        override_calls += 1
        return getattr(base_cls, hook_name)(self, *args, **kwargs)

    sub_cls = type(f"SubOracle_{mode}_{hook_name}", (base_cls,), {hook_name: _override})
    if hook_name == "resolve_last_inserted_id":
        _, proxy, client = _build_oracle_cache_hit_fixture(mode)
        client.queued_results.extend(
            [
                _oracle_native.OracleQueryResult([], [], rowcount=1, lastrowid="AAAR3sAAEAAAACXAAB"),
                _oracle_native.OracleQueryResult([], [], rowcount=1, lastrowid="AAAR3sAAEAAAACXAAB"),
            ]
        )
        sql = "INSERT INTO t (a) VALUES (1)"
    else:
        _, proxy, _ = _build_oracle_cache_hit_fixture(mode, client_factory=_OracleMatrixStubClient)
        sql = "SELECT 1 AS a FROM dual"

    adapter = sub_cls(proxy)
    await settle(mode, adapter.execute(sql))
    override_calls = 0
    await settle(mode, adapter.execute(sql))
    assert override_calls == 1


def test_oracle_event_queue_store_native_backend_targets() -> None:
    """Verify OracleEventQueueStore validates and expands aq / txeventq native targets."""
    default_cfg = OracleSyncConfig(
        dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
        share_pool=False,
        extension_config={"events": {"backend": "aq"}},
    )
    assert OracleEventQueueStore(default_cfg).native_backend_targets("poll_queue") == ()
    assert OracleEventQueueStore(default_cfg).native_backend_targets("aq") == ("SQLSPEC_EVENTS_QUEUE",)

    templated_cfg = OracleSyncConfig(
        dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
        share_pool=False,
        extension_config={
            "events": {
                "backend": "txeventq",
                "aq_queue": "vtb_q_{channel}",
                "aq_channels": ["orders", "alerts", "orders"],
            }
        },
    )
    assert OracleEventQueueStore(templated_cfg).native_backend_targets("txeventq") == (
        "VTB_Q_ORDERS",
        "VTB_Q_ALERTS",
    )

    missing_channels_cfg = OracleSyncConfig(
        dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
        share_pool=False,
        extension_config={"events": {"backend": "aq", "aq_queue": "vtb_q_{channel}"}},
    )
    with pytest.raises(MigrationError, match="aq_channels"):
        OracleEventQueueStore(missing_channels_cfg).native_backend_targets("aq")

    qualified_queue_cfg = OracleSyncConfig(
        dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
        share_pool=False,
        extension_config={"events": {"backend": "aq", "aq_queue": "schema.bad_queue"}},
    )
    with pytest.raises(MigrationError, match="bare unquoted"):
        OracleEventQueueStore(qualified_queue_cfg).native_backend_targets("aq")

    old_oracle_cfg = OracleSyncConfig(
        dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
        share_pool=False,
        extension_config={"events": {"backend": "aq"}},
    )
    old_oracle_cfg._oracle_version_cache.set(VersionInfo(19, 3, 0))
    with pytest.raises(MigrationError, match="Oracle 21c"):
        OracleEventQueueStore(old_oracle_cfg).native_backend_targets("aq")


class _RealDriverSessionlessStubCursor(StubSyncOracleCursor):
    """Sync cursor double exposing `suspend_on_success` matching native `SyncOracleCursor`."""

    def __init__(self, owner: "_RealDriverSessionlessSyncClient", **kwargs: Any) -> None:
        super().__init__(owner, **kwargs)
        self._owner = owner

    def execute(
        self, sql: str, params: Any = (), *, out_binds: Any = None, suspend_on_success: bool = False
    ) -> "_RealDriverSessionlessStubCursor":
        _ = out_binds
        self._owner.executed.append((sql, params, suspend_on_success))
        self.rowcount = 1
        if suspend_on_success:
            self._owner.in_transaction = False
        return self


class _RealDriverSessionlessAsyncStubCursor(StubAsyncOracleCursor):
    """Async cursor double exposing `suspend_on_success` matching native `AsyncOracleCursor`."""

    def __init__(self, sync_cursor: _RealDriverSessionlessStubCursor) -> None:
        super().__init__(sync_cursor)
        self._sessionless_cursor = sync_cursor

    async def execute(
        self, sql: str, params: Any = (), *, out_binds: Any = None, suspend_on_success: bool = False
    ) -> "_RealDriverSessionlessAsyncStubCursor":
        self._sessionless_cursor.execute(sql, params, out_binds=out_binds, suspend_on_success=suspend_on_success)
        return self


class _RealDriverSessionlessSyncClient(StubSyncOracleClient):
    """Sync client double backing real `SyncOracleDriver` sessionless/priority tests."""

    def __init__(self) -> None:
        super().__init__()
        self.executed: list[tuple[str, Any, bool]] = []
        self.priorities: list[str] = []
        self.sessionless_ops: list[tuple[str, Any]] = []

    def cursor(self, **kwargs: Any) -> _RealDriverSessionlessStubCursor:
        return _RealDriverSessionlessStubCursor(self, **kwargs)

    def set_transaction_priority(self, priority: str) -> None:
        self.priorities.append(priority)

    def begin_sessionless_transaction(
        self, transaction_id: bytes | None = None, *, timeout: int = 60, defer_round_trip: bool = True
    ) -> bytes:
        txid = transaction_id or b"generated-txid"
        self.in_transaction = True
        self.sessionless_ops.append(("begin", (txid, timeout, defer_round_trip)))
        return txid

    def resume_sessionless_transaction(
        self, transaction_id: bytes, *, timeout: int = 60, defer_round_trip: bool = True
    ) -> bytes:
        self.in_transaction = True
        self.sessionless_ops.append(("resume", (transaction_id, timeout, defer_round_trip)))
        return transaction_id

    def suspend_sessionless_transaction(self) -> None:
        self.in_transaction = False
        self.sessionless_ops.append(("suspend", None))


class _RealDriverSessionlessAsyncClient(StubAsyncOracleClient):
    """Async client double backing real `AsyncOracleDriver` sessionless/priority tests."""

    def __init__(self) -> None:
        super().__init__()
        self._sessionless_sync = _RealDriverSessionlessSyncClient()
        self._sync = self._sessionless_sync

    def cursor(self, **kwargs: Any) -> _RealDriverSessionlessAsyncStubCursor:
        return _RealDriverSessionlessAsyncStubCursor(self._sessionless_sync.cursor(**kwargs))

    async def set_transaction_priority(self, priority: str) -> None:
        self._sessionless_sync.set_transaction_priority(priority)

    async def begin_sessionless_transaction(self, *args: Any, **kwargs: Any) -> bytes:
        return self._sessionless_sync.begin_sessionless_transaction(*args, **kwargs)

    async def resume_sessionless_transaction(self, *args: Any, **kwargs: Any) -> bytes:
        return self._sessionless_sync.resume_sessionless_transaction(*args, **kwargs)

    async def suspend_sessionless_transaction(self) -> None:
        self._sessionless_sync.suspend_sessionless_transaction()


async def test_oracle_sqlspec_detects_native_suspend_on_success_and_priority(mode: Literal["sync", "async"]) -> None:
    """SQLSpec Oracle drivers detect native suspend_on_success and set_transaction_priority on real drivers."""
    native_cfg = OracleConfig(
        host="127.0.0.1",
        port=reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
    )
    native_cls: type[Any] = AsyncOracleDriver if mode == "async" else SyncOracleDriver
    sqlspec_cls: type[Any] = SQLSpecOracleAsyncDriver if mode == "async" else SQLSpecOracleSyncDriver

    real_driver = native_cls(native_cfg)
    try:
        async with enter_context(mode, real_driver.checkout_cursor()) as native_cursor:
            assert _execute_accepts_suspend_on_success(real_driver) is True
            assert _execute_accepts_suspend_on_success(native_cursor) is True
    finally:
        await settle(mode, real_driver.close())

    stub: Any = _RealDriverSessionlessAsyncClient() if mode == "async" else _RealDriverSessionlessSyncClient()
    sync_view = stub._sessionless_sync if mode == "async" else stub
    driver = native_cls(OracleConfig(), client=stub)
    sqlspec_driver = sqlspec_cls(driver)
    assert _execute_accepts_suspend_on_success(driver) is True
    if mode == "async":
        assert callable(getattr(driver, "set_transaction_priority", None))
        await driver.set_transaction_priority("MEDIUM")
    await settle(mode, sqlspec_driver.set_transaction_priority("HIGH"))
    assert sync_view.priorities == (["MEDIUM", "HIGH"] if mode == "async" else ["HIGH"])

    txid = await settle(mode, sqlspec_driver.begin_sessionless_transaction(f"tx-real-{mode}"))
    assert txid == f"tx-real-{mode}".encode()
    await settle(mode, sqlspec_driver.execute("UPDATE orders SET status = :s", s="done", suspend_on_success=True))
    assert sync_view.executed[-1][2] is True
    assert sqlspec_driver.sessionless_transaction_id is None


class _InMemoryOracleEventTableState:
    """In-memory Oracle event queue table double for table-backed ack and nack tests."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.commits: int = 0
        self.rollbacks: int = 0
        self.executed: list[tuple[str, dict[str, Any] | None]] = []

    def select_pending(self, channel: str) -> dict[str, Any] | None:
        now = datetime.now(UTC)
        for row in sorted(self.rows, key=lambda r: r["available_at"]):
            if row["channel"] == channel and row["status"] == "pending" and row["available_at"] <= now:
                return dict(row)
        return None

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> int:
        self.executed.append((sql, params))
        bind = params or {}
        upper = sql.lstrip().upper()
        if upper.startswith("INSERT INTO"):
            now = datetime.now(UTC)
            self.rows.append(
                {
                    "event_id": bind["event_id"],
                    "channel": bind["channel"],
                    "payload_json": bind["payload_json"],
                    "metadata_json": bind["metadata_json"],
                    "status": "pending",
                    "attempts": 0,
                    "available_at": now,
                    "created_at": now,
                }
            )
            return 1
        if "SET STATUS = 'LEASED'" in upper:
            ev_id = bind["event_id"]
            for row in self.rows:
                if row["event_id"] == ev_id and row["status"] == "pending":
                    row["status"] = "leased"
                    row["attempts"] += 1
                    return 1
            return 0
        if "SET STATUS = 'ACKED'" in upper:
            ev_id = bind["event_id"]
            for row in self.rows:
                if row["event_id"] == ev_id:
                    row["status"] = "acked"
                    return 1
            return 0
        if "SET STATUS = 'PENDING'" in upper:
            ev_id = bind["event_id"]
            backoff = float(bind.get("backoff_seconds", 0.0))
            next_available = datetime.now(UTC) + timedelta(seconds=backoff)
            for row in self.rows:
                if row["event_id"] == ev_id:
                    row["status"] = "pending"
                    row["available_at"] = next_available
                    return 1
            return 0
        return 0


class _InMemoryOracleTableEventsConfig:
    """Sync or async config double providing sessions against `_InMemoryOracleEventTableState`."""

    def __init__(
        self,
        state: _InMemoryOracleEventTableState,
        extension_config: dict[str, Any] | None = None,
        *,
        asynchronous: bool = False,
    ) -> None:
        self._state = state
        self.extension_config: dict[str, Any] = extension_config or {}
        self._asynchronous = asynchronous

    def provide_session(self, *_args: Any, **_kwargs: Any) -> Any:
        state = self._state
        if not self._asynchronous:

            class _SyncDriver:
                def select_one_or_none(self, sql: str, params: dict[str, Any] | None = None) -> dict[str, Any] | None:
                    state.executed.append((sql, params))
                    return state.select_pending((params or {})["channel"])

                def execute(self, sql: str, params: dict[str, Any] | None = None) -> int:
                    return state.execute(sql, params)

                def commit(self) -> None:
                    state.commits += 1

                def rollback(self) -> None:
                    state.rollbacks += 1

            @contextlib.contextmanager
            def _sync_ctx() -> Iterator[_SyncDriver]:
                yield _SyncDriver()

            return _sync_ctx()

        class _AsyncDriver:
            async def select_one_or_none(self, sql: str, params: dict[str, Any] | None = None) -> dict[str, Any] | None:
                state.executed.append((sql, params))
                return state.select_pending((params or {})["channel"])

            async def execute(self, sql: str, params: dict[str, Any] | None = None) -> int:
                return state.execute(sql, params)

            async def commit(self) -> None:
                state.commits += 1

            async def rollback(self) -> None:
                state.rollbacks += 1

        @contextlib.asynccontextmanager
        async def _async_ctx() -> AsyncIterator[_AsyncDriver]:
            yield _AsyncDriver()

        return _async_ctx()


class _TxAQSyncSource:
    """Sync transactional AQ source double tracking commit, rollback, and publish_aq calls."""

    def __init__(self, *, transactional: bool = True, expose_publish: bool = False) -> None:
        self.queue: deque[NotificationEvent] = deque()
        self.commits = 0
        self.rollbacks = 0
        self.publish_calls: list[tuple[str, bytes | str]] = []
        self.publish_aq_calls: list[tuple[str, bytes | str]] = []
        self._transactional = transactional
        if transactional:
            self.session: Any = _SyncTxSession(self)
        if expose_publish:
            self.publish: Any = self._publish_impl

    def _enqueue(self, channel: str, payload: bytes | str) -> None:
        raw = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        self.queue.append(NotificationEvent(channel=channel, payload=raw))

    def _publish_impl(self, channel: str, payload: bytes | str) -> None:
        self.publish_calls.append((channel, payload))
        self._enqueue(channel, payload)

    def publish_aq(self, queue_name: str, payload: bytes | str) -> str:
        self.publish_aq_calls.append((queue_name, payload))
        self._enqueue(queue_name, payload)
        return "MSG0001"

    def subscribe(self, channels: Any) -> None:
        _ = channels

    def listen(self) -> Iterator[NotificationEvent]:
        while self.queue:
            yield self.queue.popleft()


class _SyncTxSession:
    """Sync transactional session double counting commit and rollback calls."""

    def __init__(self, owner: "_TxAQSyncSource") -> None:
        self._owner = owner

    def commit(self) -> None:
        self._owner.commits += 1

    def rollback(self) -> None:
        self._owner.rollbacks += 1


class _TxAQAsyncSource:
    """Async transactional AQ source double delegating to `_TxAQSyncSource`."""

    def __init__(self, *, transactional: bool = True, expose_publish: bool = False) -> None:
        self._sync = _TxAQSyncSource(transactional=False, expose_publish=False)
        if transactional:
            self.session: Any = _AsyncTxSession(self._sync)
        if expose_publish:
            self.publish: Any = self._publish_impl

    def __getattr__(self, name: str) -> Any:
        return getattr(self._sync, name)

    async def _publish_impl(self, channel: str, payload: bytes | str) -> None:
        self._sync._publish_impl(channel, payload)

    async def publish_aq(self, queue_name: str, payload: bytes | str) -> str:
        return self._sync.publish_aq(queue_name, payload)

    async def subscribe(self, channels: Any) -> None:
        _ = channels

    async def listen(self) -> AsyncIterator[NotificationEvent]:
        while self._sync.queue:
            yield self._sync.queue.popleft()
            await asyncio.sleep(0)


class _AsyncTxSession:
    """Async transactional session double delegating to `_TxAQSyncSource`."""

    def __init__(self, owner: _TxAQSyncSource) -> None:
        self._owner = owner

    async def commit(self) -> None:
        self._owner.commits += 1

    async def rollback(self) -> None:
        self._owner.rollbacks += 1


async def test_oracle_table_events_ack_and_nack_transactional_redelivery(mode: Literal["sync", "async"]) -> None:
    """Table-backed nack resets status to pending without double-incrementing attempts or buffering locally."""
    state = _InMemoryOracleEventTableState()
    backoff_state = _InMemoryOracleEventTableState()
    is_async = mode == "async"
    backend_cls: type[Any] = OracleAsyncEventsBackend if is_async else OracleSyncEventsBackend

    cfg = _InMemoryOracleTableEventsConfig(state, asynchronous=is_async)
    worker_a = backend_cls(cfg)
    worker_b = backend_cls(cfg)
    try:
        event_id = await settle(mode, worker_a.publish("orders", {"order_id": 10}, {"trace": "t1"}))
        claimed_a = await settle(mode, worker_a.dequeue("orders", poll_interval=0.01))
        assert claimed_a is not None and claimed_a.event_id == event_id and claimed_a.attempts == 1
        assert state.rows[0]["status"] == "leased" and state.rows[0]["attempts"] == 1

        await settle(mode, worker_a.nack(event_id))
        assert not hasattr(worker_a, "_buffers")
        assert state.rows[0]["status"] == "pending" and state.rows[0]["attempts"] == 1
        await settle(mode, worker_a.nack(event_id))
        await settle(mode, worker_a.nack("unknown-event-id"))

        claimed_b = await settle(mode, worker_b.dequeue("orders", poll_interval=0.01))
        assert claimed_b is not None and claimed_b.event_id == event_id
        assert claimed_b.payload == {"order_id": 10} and claimed_b.metadata == {"trace": "t1"}
        assert claimed_b.attempts == 2
        assert state.rows[0]["status"] == "leased" and state.rows[0]["attempts"] == 2

        await settle(mode, worker_b.ack(event_id))
        assert state.rows[0]["status"] == "acked"
        await settle(mode, worker_b.ack("unknown-event-id"))
        assert state.rows[0]["status"] == "acked"
        assert await settle(mode, worker_a.dequeue("orders", poll_interval=0.0)) is None

        backoff_worker = backend_cls(
            _InMemoryOracleTableEventsConfig(
                backoff_state, extension_config={"events": {"retry_backoff_seconds": 5.0}}, asynchronous=is_async
            )
        )
        try:
            backoff_id = await settle(mode, backoff_worker.publish("orders", {"order_id": 20}))
            assert await settle(mode, backoff_worker.dequeue("orders", poll_interval=0.01)) is not None
            await settle(mode, backoff_worker.nack(backoff_id))
            assert backoff_state.rows[0]["status"] == "pending" and backoff_state.rows[0]["attempts"] == 1
            last_sql, last_params = backoff_state.executed[-1]
            assert "NUMTODSINTERVAL" in last_sql
            assert last_params is not None and last_params["backoff_seconds"] == 5.0
            assert await settle(mode, backoff_worker.dequeue("orders", poll_interval=0.0)) is None
        finally:
            await settle(mode, backoff_worker.shutdown())
    finally:
        await settle(mode, worker_a.shutdown())
        await settle(mode, worker_b.shutdown())


async def test_oracle_aq_events_ack_commit_and_nack_rollback_or_reenqueue(mode: Literal["sync", "async"]) -> None:
    """AQ ack commits transactional sessions; nack rolls back or re-enqueues with incremented attempts."""
    notify_cfg = OracleNotifyConfig(poll_timeout=0.05)
    cfg_cls: type[Any] = OracleAsyncConfig if mode == "async" else OracleSyncConfig
    src_cls: type[Any] = _TxAQAsyncSource if mode == "async" else _TxAQSyncSource
    backend_cls: type[Any] = OracleAsyncEventsBackend if mode == "async" else OracleSyncEventsBackend
    cfg = cfg_cls(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)

    tx_source = src_cls(transactional=True, expose_publish=True)
    tx_backend = backend_cls(cfg, source=cast("Any", tx_source))
    try:
        ev1 = await settle(mode, tx_backend.publish("orders", {"step": 1}))
        msg1 = await settle(mode, tx_backend.dequeue("orders", poll_interval=0.2))
        assert msg1 is not None and msg1.event_id == ev1
        await settle(mode, tx_backend.ack("unknown-event-id"))
        await settle(mode, tx_backend.nack("unknown-event-id"))
        assert tx_source.commits == 0 and tx_source.rollbacks == 0

        await settle(mode, tx_backend.nack(ev1))
        assert tx_source.rollbacks == 1 and len(tx_source.publish_calls) == 1

        ev2 = await settle(mode, tx_backend.publish("orders", {"step": 2}))
        msg2 = await settle(mode, tx_backend.dequeue("orders", poll_interval=0.2))
        assert msg2 is not None and msg2.event_id == ev2
        await settle(mode, tx_backend.ack(ev2))
        assert tx_source.commits == 1
        await settle(mode, tx_backend.ack(ev2))
        assert tx_source.commits == 1
    finally:
        await settle(mode, tx_backend.shutdown())

    if mode == "sync":
        shared_source: Any = _TxAQSyncSource(transactional=False, expose_publish=True)
        src1, src2 = shared_source, shared_source
    else:
        c1, c2 = StubAsyncOracleClient(), StubAsyncOracleClient()
        c2._sync.aq_queues = c1._sync.aq_queues
        src1 = AsyncOracleNotificationSource(AsyncOracleDriver(OracleConfig(), client=c1), config=notify_cfg)
        src2 = AsyncOracleNotificationSource(AsyncOracleDriver(OracleConfig(), client=c2), config=notify_cfg)
    consumer1, consumer2 = backend_cls(cfg, source=cast("Any", src1)), backend_cls(cfg, source=cast("Any", src2))
    try:
        ev_aq = await settle(mode, consumer1.publish("orders", {"order_id": 42}, {"origin": "aq"}))
        first = await settle(mode, consumer1.dequeue("orders", poll_interval=0.2))
        assert first is not None and first.event_id == ev_aq and first.attempts == 1
        await settle(mode, consumer1.nack(ev_aq))
        assert not hasattr(consumer1, "_buffers")
    finally:
        await settle(mode, consumer1.shutdown())
    try:
        redelivered = await settle(mode, consumer2.dequeue("orders", poll_interval=0.2))
        assert redelivered is not None and redelivered.event_id == ev_aq
        assert redelivered.payload == {"order_id": 42} and redelivered.metadata == {"origin": "aq"}
        assert redelivered.attempts == 2
        await settle(mode, consumer2.ack(ev_aq))
    finally:
        await settle(mode, consumer2.shutdown())

    aq_only = src_cls(transactional=False, expose_publish=False)
    await settle(mode, aq_only.publish_aq("orders", '{"event_id": "aq-only-1", "payload": {"k": "v"}}'))
    aq_c1, aq_c2 = backend_cls(cfg, source=cast("Any", aq_only)), backend_cls(cfg, source=cast("Any", aq_only))
    try:
        d1 = await settle(mode, aq_c1.dequeue("orders", poll_interval=0.2))
        assert d1 is not None and d1.attempts == 1
        await settle(mode, aq_c1.nack(d1.event_id))
        if mode == "async":
            assert len(aq_only.publish_aq_calls) == 2
    finally:
        await settle(mode, aq_c1.shutdown())
    try:
        d2 = await settle(mode, aq_c2.dequeue("orders", poll_interval=0.2))
        assert d2 is not None and d2.event_id == "aq-only-1" and d2.attempts == 2
        await settle(mode, aq_c2.ack(d2.event_id))
    finally:
        await settle(mode, aq_c2.shutdown())


async def test_oracle_events_preserve_unacked_on_transient_failure_and_restart_pump(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ack/nack preserve _unacked on transient failure and sync dequeue restarts finished pumps."""
    is_async = mode == "async"
    cfg_cls: type[Any] = OracleAsyncConfig if is_async else OracleSyncConfig
    src_cls: type[Any] = _TxAQAsyncSource if is_async else _TxAQSyncSource
    backend_cls: type[Any] = OracleAsyncEventsBackend if is_async else OracleSyncEventsBackend
    cfg = cfg_cls(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)
    tx_source = src_cls(transactional=True, expose_publish=True)
    backend = backend_cls(cfg, source=cast("Any", tx_source))
    expected_commits = 0
    try:
        if not is_async:
            assert backend.dequeue("orders", poll_interval=0.05) is None
            keep_alive = threading.Event()
            alive_pump = threading.Thread(target=keep_alive.wait, args=(2.0,), daemon=True)
            alive_pump.start()
            with backend._cond:
                backend._pump_thread = alive_pump
                backend._pump_done = True
            try:
                ev_race = backend.publish("orders", {"step": "race"})
                msg_race = backend.dequeue("orders", poll_interval=0.2)
                assert msg_race is not None and msg_race.event_id == ev_race
                backend.ack(ev_race)
                expected_commits = 1
            finally:
                keep_alive.set()
                alive_pump.join(timeout=1.0)

        ev1 = await settle(mode, backend.publish("orders", {"step": 1}))
        msg1 = await settle(mode, backend.dequeue("orders", poll_interval=0.2))
        assert msg1 is not None and msg1.event_id == ev1

        orig_commit = tx_source.session.commit
        orig_rollback = tx_source.session.rollback
        fail_once = {"commit": True, "rollback": True}

        flaky_commit: Any
        flaky_rollback: Any
        if is_async:

            async def _flaky_commit_async() -> None:
                if fail_once["commit"]:
                    fail_once["commit"] = False
                    raise RuntimeError("transient commit error")
                await orig_commit()

            async def _flaky_rollback_async() -> None:
                if fail_once["rollback"]:
                    fail_once["rollback"] = False
                    raise RuntimeError("transient rollback error")
                await orig_rollback()

            flaky_commit, flaky_rollback = _flaky_commit_async, _flaky_rollback_async
        else:

            def _flaky_commit_sync() -> None:
                if fail_once["commit"]:
                    fail_once["commit"] = False
                    raise RuntimeError("transient commit error")
                orig_commit()

            def _flaky_rollback_sync() -> None:
                if fail_once["rollback"]:
                    fail_once["rollback"] = False
                    raise RuntimeError("transient rollback error")
                orig_rollback()

            flaky_commit, flaky_rollback = _flaky_commit_sync, _flaky_rollback_sync

        monkeypatch.setattr(tx_source.session, "commit", flaky_commit)
        with pytest.raises(RuntimeError, match="transient commit error"):
            await settle(mode, backend.ack(ev1))
        assert tx_source.commits == expected_commits
        await settle(mode, backend.ack(ev1))
        assert tx_source.commits == expected_commits + 1
        await settle(mode, backend.ack(ev1))
        assert tx_source.commits == expected_commits + 1

        ev2 = await settle(mode, backend.publish("orders", {"step": 2}))
        msg2 = await settle(mode, backend.dequeue("orders", poll_interval=0.2))
        assert msg2 is not None and msg2.event_id == ev2

        monkeypatch.setattr(tx_source.session, "rollback", flaky_rollback)
        with pytest.raises(RuntimeError, match="transient rollback error"):
            await settle(mode, backend.nack(ev2))
        assert tx_source.rollbacks == 0
        await settle(mode, backend.nack(ev2))
        assert tx_source.rollbacks == 1
    finally:
        await settle(mode, backend.shutdown())


def test_oracle_suspend_on_success_signature_probe_is_cached(monkeypatch: pytest.MonkeyPatch) -> None:
    """Repeated `_execute_accepts_suspend_on_success` checks reuse cached signature inspection."""

    class _Conn:
        def execute(self, sql: str, params: Any = None, *, suspend_on_success: bool = False) -> None:
            _ = (sql, params, suspend_on_success)

    helpers_mod._fn_accepts_param_cached.cache_clear()
    calls = 0
    real_signature = inspect.signature

    def _counting_signature(obj: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return real_signature(obj, *args, **kwargs)

    monkeypatch.setattr(inspect, "signature", _counting_signature)
    conn = _Conn()
    assert _execute_accepts_suspend_on_success(conn) is True
    assert _execute_accepts_suspend_on_success(conn) is True
    assert _execute_accepts_suspend_on_success(conn) is True
    assert calls == 1


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_cache_hit_callables_list_names_native_out_bind_and_cursor_only(
    mode: Literal["sync", "async"],
) -> None:
    """_oracle_cache_hit_callables and _cached_fetch_rows honor list_names across native, out-bind, and cursor-only paths."""
    is_async = mode == "async"
    routes: list[tuple[str, bool]] = []

    class _Cursor:
        def __init__(self, *, empty_desc: bool = False) -> None:
            self.description = None if empty_desc else (("id", None, None, None, None, None, None),)
            self.rowcount = 1
            self.lastrowid = None
            self.out_binds: dict[str, Any] = {}

        def execute(self, _sql: str, _params: Any = None) -> Any:
            routes.append(("cursor", True))
            if is_async:

                async def _done() -> None:
                    return None

                return _done()
            return None

        def fetchall(self) -> Any:
            if is_async:

                async def _rows() -> list[tuple[int]]:
                    return [(11,)]

                return _rows()
            return [(11,)]

    def _make_checkout(*, empty_desc: bool = False) -> Any:
        if is_async:

            @contextlib.asynccontextmanager
            async def _actx() -> AsyncGenerator[_Cursor, None]:
                yield _Cursor(empty_desc=empty_desc)

            return _actx()

        @contextlib.contextmanager
        def _sctx() -> Generator[_Cursor, None, None]:
            yield _Cursor(empty_desc=empty_desc)

        return _sctx()

    class _FullConn:
        _last_out_binds: Any = {"stale": 1}

        def execute_with_description(self, _sql: str, _params: Any = (), *, list_names: bool = False) -> Any:
            routes.append(("native", list_names))
            result: tuple[list[tuple[int]], tuple[str, ...] | list[str]] = ([(7,)], ["id"] if list_names else ("id",))
            if is_async:

                async def _coro() -> Any:
                    return result

                return _coro()
            return result

        def execute_dml(self, _sql: str, _params: Any = ()) -> Any:
            return (1, None)

        def checkout_cursor(self) -> Any:
            return _make_checkout()

    class _CursorOnlyConn:
        def __init__(self, *, empty_desc: bool = False) -> None:
            self._empty_desc = empty_desc

        def checkout_cursor(self) -> Any:
            return _make_checkout(empty_desc=self._empty_desc)

    driver_cls: Any = SQLSpecOracleAsyncDriver if is_async else SQLSpecOracleSyncDriver
    full_conn = _FullConn()
    full_driver = driver_cls(full_conn)
    pair = _oracle_cache_hit_callables(full_driver)
    assert pair is not None
    run_fetch, _ = pair

    assert await settle(mode, run_fetch("SELECT 7 AS id FROM dual", ())) == ([(7,)], ("id",))
    assert full_conn._last_out_binds is None
    assert await settle(mode, run_fetch("SELECT 7 AS id FROM dual", (), list_names=True)) == ([(7,)], ["id"])

    out_var = _oracle_native.OracleOutBindVar(int)
    assert await settle(mode, run_fetch("SELECT :v AS id FROM dual", {"v": out_var}, list_names=True)) == (
        [(11,)],
        ["id"],
    )
    assert await settle(mode, run_fetch("SELECT :v AS id FROM dual", {"v": out_var})) == ([(11,)], ("id",))
    assert routes == [("native", False), ("native", True), ("cursor", True), ("cursor", True)]

    cursor_driver = driver_cls(_CursorOnlyConn())
    cursor_pair = _oracle_cache_hit_callables(cursor_driver)
    assert cursor_pair is not None
    cursor_fetch, _ = cursor_pair
    assert await settle(mode, cursor_fetch("SELECT 11 AS id FROM dual", (), list_names=True)) == ([(11,)], ["id"])
    assert await settle(mode, cursor_fetch("SELECT 11 AS id FROM dual", ())) == ([(11,)], ("id",))

    empty_driver = driver_cls(_CursorOnlyConn(empty_desc=True))
    assert await settle(mode, empty_driver._cached_fetch_rows("BEGIN NULL; END;", (), list_names=True)) == ([], [])
