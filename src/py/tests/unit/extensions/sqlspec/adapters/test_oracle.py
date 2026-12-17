"""Unit tests for Vertebra SQLSpec Oracle adapter, sessions, cache-hit, ADK, and event stores."""

import asyncio
import contextlib
import subprocess
import sys
import threading
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Generator, Iterator, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from sqlspec.config import ADKConfig
from sqlspec.core.parameters import TypedParameter
from sqlspec.core.statement import StatementConfig
from sqlspec.data_dictionary import VersionInfo
from sqlspec.exceptions import DialectNotSupportedError as SQLSpecDialectNotSupportedError
from sqlspec.exceptions import MigrationError, UniqueViolationError

import vertebra._oracle as _oracle_native
from tests.unit.db.adapters.oracle._doubles import (
    _reserve_closed_local_port,
    _StubAsyncOracleClient,
    _StubAsyncOracleCursor,
    _StubAsyncOraclePool,
    _StubSyncOracleClient,
    _StubSyncOracleCursor,
    _StubSyncOraclePool,
)
from tests.unit.extensions.sqlspec._doubles import TrackingStream
from tests.unit.extensions.sqlspec.adapters._doubles import ADKExecResult
from vertebra._vertebra import IntegrityError as NativeIntegrityError
from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse
from vertebra.db.adapters.oracle import AsyncOracleDriver, OracleConfig, SyncOracleDriver
from vertebra.db.adapters.oracle.notify import (
    AsyncOracleNotificationSource,
    OracleNotifyConfig,
)
from vertebra.db.driver import NotificationEvent
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncADKArtifactStore,
    OracleAsyncADKMemoryStore,
    OracleAsyncADKStore,
    OracleAsyncConfig,
    OracleAsyncEventsBackend,
    OracleConnectionParams,
    OracleDriverFeatures,
    OracleEventQueueStore,
    OraclePoolParams,
    OracleSessionContextConfig,
    OracleSyncADKArtifactStore,
    OracleSyncADKMemoryStore,
    OracleSyncADKStore,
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
from vertebra.extensions.sqlspec.adapters.oracle.adk import OracleADKConfig
from vertebra.extensions.sqlspec.adapters.oracle.core import build_oracle_statement_config
from vertebra.extensions.sqlspec.adapters.oracle.driver import _execute_accepts_suspend_on_success
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver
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
    """Minimal async Oracle cursor double backed by `_FakeAsyncOracleClient`."""

    def __init__(self, client: "_FakeAsyncOracleClient") -> None:
        self._client = client
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = -1
        self.lastrowid: Any = None
        self.out_binds: dict[str, Any] = {}
        self._rows: list[tuple[Any, ...]] = []

    async def execute(self, sql: str, params: Any = None, *, out_binds: Any = None) -> int:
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

    async def executemany(self, sql: str, parameter_sets: Any) -> int:
        batch = list(parameter_sets)
        self._client.executed.append((sql, batch, {"many": True}))
        self.description = None
        self._rows = []
        self.rowcount = len(batch)
        return len(batch)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        rows = self._rows
        self._rows = []
        return rows

    async def close(self) -> None:
        return None


class _FakeAsyncOracleSessionlessCursor(_FakeAsyncOracleCursor):
    """Async fake Oracle cursor accepting `suspend_on_success` for 26ai sessionless tests."""

    async def execute(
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
        return await super().execute(sql, params, out_binds=out_binds)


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
    """In-memory async fake Oracle connection double for SQLSpec async lifecycle tests."""

    def __init__(self, *, rows: list[dict[str, Any]] | None = None) -> None:
        self.executed: list[tuple[str, Any, dict[str, Any]]] = []
        self.rows: list[dict[str, Any]] = list(rows) if rows is not None else []
        self.in_transaction: bool = False
        self.rollbacks: int = 0
        self.commits: int = 0
        self.closed: bool = False
        self.transaction_priority: Any = None
        self.client_identifier: str | None = None
        self.sessionless_calls: list[tuple[str, Any]] = []

    async def begin(self) -> None:
        self.in_transaction = True

    async def commit(self) -> None:
        self.in_transaction = False
        self.commits += 1

    async def rollback(self) -> None:
        self.in_transaction = False
        self.rollbacks += 1

    async def execute(self, sql: str, params: Any = None) -> int:
        self.executed.append((sql, params, {}))
        return 1

    async def select(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self.executed.append((sql, params, {"select": True}))
        return list(self.rows)

    async def query_with_columns(self, sql: str, params: Any = None) -> tuple[list[dict[str, Any]], list[str]]:
        self.executed.append((sql, params, {"select": True}))
        cols = list(self.rows[0].keys()) if self.rows else []
        return list(self.rows), cols

    @contextlib.asynccontextmanager
    async def checkout_cursor(self) -> Any:
        cursor = _FakeAsyncOracleCursor(self)
        try:
            yield cursor
        finally:
            await cursor.close()

    async def close(self) -> None:
        self.closed = True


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
        self,
        transaction_id: bytes | None = None,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        txid = transaction_id if transaction_id is not None else b"async-generated-txid"
        self.in_transaction = True
        self.sessionless_calls.append(("begin", (txid, timeout, defer_round_trip)))
        return txid

    async def resume_sessionless_transaction(
        self,
        transaction_id: bytes,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        self.in_transaction = True
        self.sessionless_calls.append(("resume", (transaction_id, timeout, defer_round_trip)))
        return transaction_id

    async def suspend_sessionless_transaction(self) -> None:
        self.in_transaction = False
        self.sessionless_calls.append(("suspend", None))


def test_oracle_config_lazy_adk_store_attr_defers_google_adk_import() -> None:
    """Importing OracleSyncConfig and OracleAsyncConfig never loads google.adk or oracle.adk eagerly."""
    script = (
        "import sys; "
        "from vertebra.extensions.sqlspec.adapters.oracle import OracleSyncConfig, OracleAsyncConfig; "
        "assert 'google.adk' not in sys.modules; "
        "assert 'vertebra.extensions.sqlspec.adapters.oracle.adk' not in sys.modules; "
        "cls = OracleSyncConfig.adk_store_class; "
        "assert cls.__name__ == 'OracleSyncADKStore'; "
        "assert 'vertebra.extensions.sqlspec.adapters.oracle.adk' in sys.modules"
    )
    subprocess.run([sys.executable, "-c", script], check=True)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("raise_on_exit", [False, True], ids=["clean-exit", "error-exit"])
async def test_oracle_session_isolation_cleanup_hook_and_reset_on_release(
    is_async_mode: bool,
    raise_on_exit: bool,
) -> None:
    """OracleSyncConfig and OracleAsyncConfig isolate sessions, close streams, apply hooks, rollback, reset, and mark closed."""
    hook = OracleSessionContextConfig(
        client_identifier="tenant-user-42",
        contexts={"APP_CTX": {"TENANT_ID": "acme"}},
        reset_package=True,
        reset_on_release=True,
    )
    features: OracleDriverFeatures = {
        "reset_session_on_release": True,
        "session_context_hook": hook,
    }
    conn_params: OracleConnectionParams = {
        "host": "ora.internal",
        "port": 1521,
        "service_name": "FREEPDB1",
        "user": "app_user",
        "password": "test-token-placeholder",
        "stmtcachesize": 128,
    }
    pool_params: OraclePoolParams = {"min_size": 1, "max_size": 5}

    if not is_async_mode:
        conn = _FakeOracleClient()
        cfg = OracleSyncConfig(
            conn_params,
            pool_config=pool_params,
            connection_instance=conn,
            share_pool=False,
            driver_features=features,
        )
        assert cfg.driver_config.statement_cache_size == 128
        assert cfg.driver_config.pool_max_size == 5

        stream = TrackingStream()
        with (
            pytest.raises(RuntimeError, match="oracle session error") if raise_on_exit else contextlib.nullcontext(),
            cfg.provide_session() as d1,
            cfg.provide_session() as d2,
        ):
            assert d1 is not d2
            assert isinstance(d1, SQLSpecOracleSyncDriver)
            d1._register_open_stream(stream)
            d1.begin()
            in_tx_before = conn.in_transaction
            assert in_tx_before is True
            if raise_on_exit:
                raise RuntimeError("oracle session error")

        assert stream.closed_errors == [raise_on_exit]
        assert d1.connection is not conn
        assert d2.connection is not conn
        assert conn.in_transaction is False
        assert conn.rollbacks >= 1
        sql_log = [sql for sql, _, _ in conn.executed]
        assert any("DBMS_SESSION.SET_IDENTIFIER" in sql for sql in sql_log)
        assert any("DBMS_SESSION.SET_CONTEXT" in sql for sql in sql_log)
        assert any("DBMS_SESSION.CLEAR_IDENTIFIER" in sql for sql in sql_log)
        assert any("DBMS_SESSION.CLEAR_CONTEXT" in sql for sql in sql_log)
        assert any("DBMS_SESSION.RESET_PACKAGE" in sql for sql in sql_log)

        with cfg.provide_connection() as leased:
            assert cast("Any", leased) is conn
            leased.begin()
        assert conn.in_transaction is False
        assert conn.client_identifier is None
        cfg.close()
        return

    async_conn = _FakeAsyncOracleClient()
    async_cfg = OracleAsyncConfig(
        conn_params,
        pool_config=pool_params,
        connection_instance=async_conn,
        share_pool=False,
        driver_features=features,
    )
    assert async_cfg.driver_config.statement_cache_size == 128
    assert async_cfg.driver_config.pool_max_size == 5

    async_stream = TrackingStream()
    with pytest.raises(RuntimeError, match="async oracle session error") if raise_on_exit else contextlib.nullcontext():
        async with async_cfg.provide_session() as a1, async_cfg.provide_session() as a2:
            assert a1 is not a2
            assert isinstance(a1, SQLSpecOracleAsyncDriver)
            a1._register_open_stream(async_stream)
            await a1.begin()
            async_in_tx_before = async_conn.in_transaction
            assert async_in_tx_before is True
            if raise_on_exit:
                raise RuntimeError("async oracle session error")

    assert async_stream.closed_errors == [raise_on_exit]
    assert a1.connection is not async_conn
    assert a2.connection is not async_conn
    assert async_conn.in_transaction is False
    assert async_conn.rollbacks >= 1
    async_sql_log = [sql for sql, _, _ in async_conn.executed]
    assert any("DBMS_SESSION.SET_IDENTIFIER" in sql for sql in async_sql_log)
    assert any("DBMS_SESSION.SET_CONTEXT" in sql for sql in async_sql_log)
    assert any("DBMS_SESSION.CLEAR_IDENTIFIER" in sql for sql in async_sql_log)
    assert any("DBMS_SESSION.CLEAR_CONTEXT" in sql for sql in async_sql_log)
    assert any("DBMS_SESSION.RESET_PACKAGE" in sql for sql in async_sql_log)

    async with async_cfg.provide_connection() as async_leased:
        assert cast("Any", async_leased) is async_conn
        await async_leased.begin()
    assert async_conn.in_transaction is False
    assert async_conn.client_identifier is None
    await async_cfg.close()


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_oracle_replicas_routing_session_and_fallback(is_async_mode: bool) -> None:
    """OracleSyncConfig and OracleAsyncConfig route replica reads and primary writes cleanly."""
    if not is_async_mode:
        primary_conn = _FakeOracleClient()
        replica_conn = _FakeOracleClient(rows=[{"id": 42}])
        replica_cfg = OracleSyncConfig(
            "oracle://scott:test-token-placeholder@replica.internal:1521/FREEPDB1",
            connection_instance=replica_conn,
            share_pool=False,
            is_replica=True,
        )
        primary_cfg = OracleSyncConfig(
            "oracle://scott:test-token-placeholder@primary.internal:1521/FREEPDB1",
            connection_instance=primary_conn,
            share_pool=False,
            replicas=[replica_cfg],
        )
        assert primary_cfg.has_replicas is True
        with primary_cfg.provide_replica_session() as rep_driver:
            assert rep_driver.select("SELECT id FROM orders_view") == [{"id": 42}]
        assert len(primary_conn.executed) == 0

        routing = primary_cfg.provide_routing_session()
        assert routing.select("SELECT id FROM orders_view") == [{"id": 42}]
        routing.execute("INSERT INTO orders_view (id) VALUES (:1)", 7)
        assert any("INSERT INTO orders_view" in sql for sql, _, _ in primary_conn.executed)
        primary_cfg.close()
        return

    primary_async = _FakeAsyncOracleClient()
    replica_async = _FakeAsyncOracleClient(rows=[{"id": 42}])
    replica_async_cfg = OracleAsyncConfig(
        "oracle://scott:test-token-placeholder@replica.internal:1521/FREEPDB1",
        connection_instance=replica_async,
        share_pool=False,
        is_replica=True,
    )
    primary_async_cfg = OracleAsyncConfig(
        "oracle://scott:test-token-placeholder@primary.internal:1521/FREEPDB1",
        connection_instance=primary_async,
        share_pool=False,
        replicas=[replica_async_cfg],
    )
    assert primary_async_cfg.has_replicas is True
    async with primary_async_cfg.provide_replica_session() as async_rep_driver:
        assert await async_rep_driver.select("SELECT id FROM orders_view") == [{"id": 42}]
    assert len(primary_async.executed) == 0

    async_routing = primary_async_cfg.provide_routing_session()
    assert await async_routing.select("SELECT id FROM orders_view") == [{"id": 42}]
    await async_routing.execute("INSERT INTO orders_view (id) VALUES (:1)", 7)
    assert any("INSERT INTO orders_view" in sql for sql, _, _ in primary_async.executed)
    await primary_async_cfg.close()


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


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_oracle_26ai_sessionless_transaction_priority_and_unsupported_error(is_async_mode: bool) -> None:
    """Sessionless transactions, suspend_on_success, transaction priority, and DialectNotSupportedError behave cleanly."""
    if not is_async_mode:
        conn = _FakeOracleSessionlessClient()
        driver = SQLSpecOracleSyncDriver(conn)
        driver.set_transaction_priority("HIGH")
        assert conn.transaction_priority == "HIGH"
        with pytest.raises(ImproperConfigurationError):
            driver.set_transaction_priority("CRITICAL")

        with driver.sessionless_transaction("tx-order-1", timeout=30) as txid:
            assert txid == b"tx-order-1"
            active_txid = driver.sessionless_transaction_id
            assert active_txid == b"tx-order-1"
            driver.execute("INSERT INTO orders VALUES (:id)", id=1)
        assert driver.sessionless_transaction_id is None
        assert [op for op, _ in conn.sessionless_calls] == ["begin", "suspend"]

        with (
            pytest.raises(RuntimeError, match="boom"),
            driver.sessionless_transaction("tx-order-1", resume=True, rollback_on_error=True),
        ):
            raise RuntimeError("boom")
        assert conn.rollbacks == 1
        assert driver.sessionless_transaction_id is None

        driver.begin_sessionless_transaction("tx-order-2")
        driver.execute("UPDATE orders SET status = :s", s="done", suspend_on_success=True)
        assert conn.executed[-1][2]["suspend_on_success"] is True
        assert driver.sessionless_transaction_id is None

        with pytest.raises(ImproperConfigurationError):
            driver.begin_sessionless_transaction("x" * 65)
        with pytest.raises(ImproperConfigurationError):
            driver.begin_sessionless_transaction("tx-ok", timeout=0)

        unsupported_driver = SQLSpecOracleSyncDriver(_FakeOracleClient())
        with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
            unsupported_driver.begin_sessionless_transaction("tx-unsupported")
        with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
            unsupported_driver.resume_sessionless_transaction("tx-unsupported")
        with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
            unsupported_driver.suspend_sessionless_transaction()
        with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
            unsupported_driver.execute("UPDATE orders SET status = :s", s="done", suspend_on_success=True)
        return

    async_conn = _FakeAsyncOracleSessionlessClient()
    async_driver = SQLSpecOracleAsyncDriver(async_conn)
    await async_driver.set_transaction_priority("MEDIUM")
    assert async_conn.transaction_priority == "MEDIUM"
    with pytest.raises(ImproperConfigurationError):
        await async_driver.set_transaction_priority("CRITICAL")

    async with async_driver.sessionless_transaction("async-tx-1", timeout=30) as txid:
        assert txid == b"async-tx-1"
        active_async_txid = async_driver.sessionless_transaction_id
        assert active_async_txid == b"async-tx-1"
        await async_driver.execute("INSERT INTO orders VALUES (:id)", id=2)
    assert async_driver.sessionless_transaction_id is None
    assert [op for op, _ in async_conn.sessionless_calls] == ["begin", "suspend"]

    with pytest.raises(RuntimeError, match="async-boom"):
        async with async_driver.sessionless_transaction("async-tx-1", resume=True, rollback_on_error=True):
            raise RuntimeError("async-boom")
    assert async_conn.rollbacks == 1
    assert async_driver.sessionless_transaction_id is None

    await async_driver.begin_sessionless_transaction("async-tx-2")
    await async_driver.execute("UPDATE orders SET status = :s", s="done", suspend_on_success=True)
    assert async_conn.executed[-1][2]["suspend_on_success"] is True
    assert async_driver.sessionless_transaction_id is None

    unsupported_async = SQLSpecOracleAsyncDriver(_FakeAsyncOracleClient())
    with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
        await unsupported_async.begin_sessionless_transaction("tx-unsupported")
    with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
        await unsupported_async.resume_sessionless_transaction("tx-unsupported")
    with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
        await unsupported_async.suspend_sessionless_transaction()
    with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
        await unsupported_async.execute("UPDATE orders SET status = :s", s="done", suspend_on_success=True)


class _CountingOracleSyncCursor:
    """Proxy around a sync Oracle cursor counting native execute and fetchall calls."""

    def __init__(self, inner: Any, counts: dict[str, int]) -> None:
        self._inner = inner
        self._counts = counts

    def execute(self, sql: str, params: Any = (), *, out_binds: Any = None) -> Any:
        self._counts["execute"] = self._counts.get("execute", 0) + 1
        if out_binds is not None:
            return self._inner.execute(sql, params, out_binds=out_binds)
        return self._inner.execute(sql, params)

    def executemany(self, sql: str, seq_of_params: Any) -> Any:
        self._counts["executemany"] = self._counts.get("executemany", 0) + 1
        return self._inner.executemany(sql, seq_of_params)

    def fetchall(self) -> Any:
        self._counts["fetchall"] = self._counts.get("fetchall", 0) + 1
        return self._inner.fetchall()

    @property
    def description(self) -> Any:
        return self._inner.description

    @property
    def rowcount(self) -> int:
        return int(self._inner.rowcount)

    @property
    def lastrowid(self) -> Any:
        return self._inner.lastrowid

    @property
    def out_binds(self) -> Any:
        return self._inner.out_binds


class _CountingOracleAsyncCursor:
    """Proxy around an async Oracle cursor counting native execute and fetchall calls."""

    def __init__(self, inner: Any, counts: dict[str, int]) -> None:
        self._inner = inner
        self._counts = counts

    async def execute(self, sql: str, params: Any = (), *, out_binds: Any = None) -> Any:
        self._counts["execute"] = self._counts.get("execute", 0) + 1
        if out_binds is not None:
            return await self._inner.execute(sql, params, out_binds=out_binds)
        return await self._inner.execute(sql, params)

    async def executemany(self, sql: str, seq_of_params: Any) -> Any:
        self._counts["executemany"] = self._counts.get("executemany", 0) + 1
        return await self._inner.executemany(sql, seq_of_params)

    async def fetchall(self) -> Any:
        self._counts["fetchall"] = self._counts.get("fetchall", 0) + 1
        return await self._inner.fetchall()

    @property
    def description(self) -> Any:
        return self._inner.description

    @property
    def rowcount(self) -> int:
        return int(self._inner.rowcount)

    @property
    def lastrowid(self) -> Any:
        return self._inner.lastrowid

    @property
    def out_binds(self) -> Any:
        return self._inner.out_binds


class _CountingOracleSyncDriverProxy:
    """Proxy around `SyncOracleDriver` wrapping `checkout_cursor()` with call counting."""

    def __init__(self, inner: SyncOracleDriver) -> None:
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

    @contextlib.contextmanager
    def checkout_cursor(self, *, lazy_begin: bool = False) -> Generator[_CountingOracleSyncCursor]:
        self.checkout_calls += 1
        with self._inner.checkout_cursor(lazy_begin=lazy_begin) as cur:
            yield _CountingOracleSyncCursor(cur, self.counts)

    @property
    def out_binds(self) -> Any:
        return self._last_out_binds


class _CountingOracleAsyncDriverProxy:
    """Proxy around `AsyncOracleDriver` wrapping `checkout_cursor()` with call counting."""

    def __init__(self, inner: AsyncOracleDriver) -> None:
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

    @contextlib.asynccontextmanager
    async def checkout_cursor(self, *, lazy_begin: bool = False) -> AsyncGenerator[_CountingOracleAsyncCursor]:
        self.checkout_calls += 1
        async with self._inner.checkout_cursor(lazy_begin=lazy_begin) as cur:
            yield _CountingOracleAsyncCursor(cur, self.counts)

    @property
    def out_binds(self) -> Any:
        return self._last_out_binds


class _OracleMatrixStubClient(_StubSyncOracleClient):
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


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_oracle_sqlspec_single_call_rows_dml_many_returning_and_errors(
    is_async_mode: bool,
) -> None:
    """Cache hits avoid cursors on SELECT and retain cursor semantics for batched writes and OUT binds."""

    if not is_async_mode:
        stub_client = _OracleMatrixStubClient()
        native_driver = SyncOracleDriver(OracleConfig(), client=stub_client)
        proxy = _CountingOracleSyncDriverProxy(native_driver)
        session = SQLSpecOracleSyncDriver(proxy)

        first = session.select("SELECT 1 AS a FROM dual")
        assert first == [{"a": 1}]
        proxy.counts.clear()

        second = session.select("SELECT 1 AS a FROM dual")
        assert second == [{"a": 1}]
        assert proxy.counts == {}

        typed_res = session.execute("UPDATE items SET name = :name", name=TypedParameter("updated", str))
        assert typed_res.rows_affected == 2

        many_res = session.execute_many(
            "INSERT INTO items (id, name) VALUES (:id, :name)",
            [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}, {"id": 3, "name": "c"}],
        )
        assert many_res.rows_affected == 3

        out_var = _oracle_native.OracleOutBindVar("NUMBER")
        ret_res = session.execute(
            "INSERT INTO items (name) VALUES (:name) RETURNING id INTO :id",
            {"name": "alpha", "id": out_var},
        )
        assert ret_res.all() == [{"id": 42}]
        assert out_var.getvalue() == 42
        assert proxy.out_binds == {"id": 42}

        with pytest.raises(UniqueViolationError):
            session.execute("INSERT INTO DUP_FAIL (id) VALUES (:id)", id=1)
        return

    async_stub = _StubAsyncOracleClient()
    async_stub._sync = _OracleMatrixStubClient()
    async_native = AsyncOracleDriver(OracleConfig(), client=async_stub)
    async_proxy = _CountingOracleAsyncDriverProxy(async_native)
    async_session = SQLSpecOracleAsyncDriver(async_proxy)

    first = await async_session.select("SELECT 1 AS a FROM dual")
    assert first == [{"a": 1}]
    async_proxy.counts.clear()

    second = await async_session.select("SELECT 1 AS a FROM dual")
    assert second == [{"a": 1}]
    assert async_proxy.counts == {}

    typed_res = await async_session.execute("UPDATE items SET name = :name", name=TypedParameter("updated", str))
    assert typed_res.rows_affected == 2

    many_res = await async_session.execute_many(
        "INSERT INTO items (id, name) VALUES (:id, :name)",
        [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}, {"id": 3, "name": "c"}],
    )
    assert many_res.rows_affected == 3

    aout_var = _oracle_native.OracleOutBindVar("NUMBER")
    ret_res = await async_session.execute(
        "INSERT INTO items (name) VALUES (:name) RETURNING id INTO :id",
        {"name": "alpha", "id": aout_var},
    )
    assert ret_res.all() == [{"id": 42}]
    assert aout_var.getvalue() == 42
    assert async_proxy.out_binds == {"id": 42}

    with pytest.raises(UniqueViolationError):
        await async_session.execute("INSERT INTO DUP_FAIL (id) VALUES (:id)", id=1)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_oracle_sqlspec_pooled_session_checks_out_and_returns_one_client_per_statement(
    is_async_mode: bool,
) -> None:
    """Verify two statements on a pooled Oracle SQLSpec session each check out and return one client."""

    class _CountingSyncPool(_StubSyncOraclePool):
        def __init__(self) -> None:
            super().__init__(min_size=1, max_size=4)
            self.acquire_count = 0

        def acquire(self, **kwargs: Any) -> Any:
            self.acquire_count += 1
            return super().acquire(**kwargs)

    class _CountingAsyncPool(_StubAsyncOraclePool):
        def __init__(self) -> None:
            super().__init__(min_size=1, max_size=4)
            self.acquire_count = 0

        async def acquire(self, **kwargs: Any) -> Any:
            self.acquire_count += 1
            return await super().acquire(**kwargs)

    if not is_async_mode:
        pool = _CountingSyncPool()
        client = _OracleMatrixStubClient()
        pool._idle = [client]
        pool.created_clients = [client]
        native_driver = SyncOracleDriver(OracleConfig(), pool=pool)
        session = SQLSpecOracleSyncDriver(native_driver)

        assert session.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
        assert pool.borrowed_size == 0
        assert pool.acquire_count == 1

        assert session.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
        assert pool.borrowed_size == 0
        assert pool.acquire_count == 2
        return

    async_pool = _CountingAsyncPool()
    async_client = _StubAsyncOracleClient()
    async_client._sync = _OracleMatrixStubClient()
    async_pool._idle = [async_client]
    async_pool.created_clients = [async_client]
    async_native = AsyncOracleDriver(OracleConfig(), pool=async_pool)
    async_session = SQLSpecOracleAsyncDriver(async_native)

    assert await async_session.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
    assert async_pool.borrowed_size == 0
    assert async_pool.acquire_count == 1

    assert await async_session.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
    assert async_pool.borrowed_size == 0
    assert async_pool.acquire_count == 2


class _NoCheckoutCursorOracleConnection:
    """Minimal connection double omitting `checkout_cursor`."""


def _build_oracle_cache_hit_fixture(
    mode: str,
    *,
    client_factory: Callable[[], _StubSyncOracleClient] | None = None,
    statement_config: StatementConfig | None = None,
) -> tuple[Any, Any, Any]:
    """Build `(adapter, proxy, stub_client)` for sync or async Oracle cache-hit tests."""
    if mode == "sync":
        client = client_factory() if client_factory is not None else _StubSyncOracleClient()
        native = SyncOracleDriver(OracleConfig(), client=client)
        proxy: Any = _CountingOracleSyncDriverProxy(native)
        adapter: Any = SQLSpecOracleSyncDriver(proxy, statement_config=statement_config)
        return adapter, proxy, client
    async_client = _StubAsyncOracleClient()
    if client_factory is not None:
        async_client._sync = client_factory()
    async_native = AsyncOracleDriver(OracleConfig(), client=async_client)
    async_proxy: Any = _CountingOracleAsyncDriverProxy(async_native)
    async_adapter: Any = SQLSpecOracleAsyncDriver(async_proxy, statement_config=statement_config)
    return async_adapter, async_proxy, async_client


def _wrap_oracle_cache_hit_state(adapter: Any, mode: str) -> dict[str, int]:
    """Wrap the first two callables in `adapter._cache_hit_state` to count cached invocations."""
    counts = {"fetch": 0, "dml": 0}
    orig_fetch, orig_dml, mapper = adapter._cache_hit_state
    if mode == "sync":

        def counted_fetch(*args: Any, **kwargs: Any) -> Any:
            counts["fetch"] += 1
            return orig_fetch(*args, **kwargs)

        def counted_dml(*args: Any, **kwargs: Any) -> Any:
            counts["dml"] += 1
            return orig_dml(*args, **kwargs)

        adapter.set_cached_statement_executor(
            BaseSyncDriver._run_cached_statement, state=(counted_fetch, counted_dml, mapper)
        )
        return counts

    async def counted_async_fetch(*args: Any, **kwargs: Any) -> Any:
        counts["fetch"] += 1
        return await orig_fetch(*args, **kwargs)

    async def counted_async_dml(*args: Any, **kwargs: Any) -> Any:
        counts["dml"] += 1
        return await orig_dml(*args, **kwargs)

    adapter.set_cached_statement_executor(
        BaseAsyncDriver._run_cached_statement, state=(counted_async_fetch, counted_async_dml, mapper)
    )
    return counts


async def _run_oracle_execute(adapter: Any, mode: str, sql: str, *parameters: Any, **kwargs: Any) -> Any:
    """Execute `sql` against either a sync or async Oracle SQLSpec adapter."""
    if mode == "sync":
        return adapter.execute(sql, *parameters, **kwargs)
    return await adapter.execute(sql, *parameters, **kwargs)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("sql", "expected_key", "other_key"),
    [
        ("SELECT 1 AS a FROM dual", "fetch", "dml"),
        ("UPDATE t SET a = 2", "dml", "fetch"),
    ],
    ids=["select", "update"],
)
async def test_oracle_cache_hit_makes_one_native_call_without_checkout(
    mode: str,
    sql: str,
    expected_key: str,
    other_key: str,
) -> None:
    """A cached query or write invokes its native method without checking out a cursor."""
    adapter, proxy, client = _build_oracle_cache_hit_fixture(mode, client_factory=_OracleMatrixStubClient)
    counts = _wrap_oracle_cache_hit_state(adapter, mode)

    await _run_oracle_execute(adapter, mode, sql)
    before_checkouts = proxy.checkout_calls
    client.calls.clear()
    counts["fetch"] = 0
    counts["dml"] = 0

    await _run_oracle_execute(adapter, mode, sql)
    assert counts[expected_key] == 1
    assert counts[other_key] == 0
    assert proxy.checkout_calls == before_checkouts
    operation = "fetch_rows" if expected_key == "fetch" else "execute_dml"
    assert [name for name, _ in client.calls].count(operation) == 1


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("sql", "result_factory"),
    [
        (
            "SELECT 1 AS a FROM dual",
            lambda: _oracle_native.OracleQueryResult(
                [_oracle_native.OracleColumn("A", "NUMBER")],
                [(1,)],
                rowcount=1,
            ),
        ),
        (
            "SELECT a FROM empty_items",
            lambda: _oracle_native.OracleQueryResult(
                [_oracle_native.OracleColumn("A", "NUMBER")],
                [],
                rowcount=0,
            ),
        ),
        (
            "UPDATE t SET a = 2",
            lambda: _oracle_native.OracleQueryResult([], [], rowcount=2),
        ),
        (
            "INSERT INTO t (a) VALUES (1)",
            lambda: _oracle_native.OracleQueryResult([], [], rowcount=1, lastrowid="AAAR3sAAEAAAACXAAB"),
        ),
    ],
    ids=["select", "empty_select", "update", "insert"],
)
async def test_oracle_cache_hit_result_matches_method_path(
    mode: str,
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

    await _run_oracle_execute(exec_adapter, mode, sql)
    await _run_oracle_execute(method_adapter, mode, sql)
    counts["fetch"] = 0
    counts["dml"] = 0

    exec_res = await _run_oracle_execute(exec_adapter, mode, sql)
    method_res = await _run_oracle_execute(method_adapter, mode, sql)

    assert counts["fetch"] + counts["dml"] == 1
    assert exec_res.all() == method_res.all()
    assert exec_res.column_names == method_res.column_names
    assert exec_res.rows_affected == method_res.rows_affected
    assert exec_res.last_inserted_id == method_res.last_inserted_id
    if sql.startswith("INSERT"):
        assert exec_res.last_inserted_id == "AAAR3sAAEAAAACXAAB"


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_cache_hit_records_out_binds(mode: str) -> None:
    """Verify cached runs update `connection._last_out_binds` to cursor `out_binds` and clear it to `None`."""
    adapter, proxy, client = _build_oracle_cache_hit_fixture(mode)
    counts = _wrap_oracle_cache_hit_state(adapter, mode)
    first_sql = "UPDATE out_bind_tbl SET a = 1"
    second_sql = "UPDATE out_bind_tbl SET a = 2"

    client.queued_results.extend(
        [
            _oracle_native.OracleQueryResult([], [], rowcount=1, out_binds={"out": 99}),
            _oracle_native.OracleQueryResult([], [], rowcount=1, out_binds=None),
            _oracle_native.OracleQueryResult([], [], rowcount=1, out_binds={"out": 99}),
            _oracle_native.OracleQueryResult([], [], rowcount=1, out_binds=None),
        ]
    )

    await _run_oracle_execute(adapter, mode, first_sql)
    await _run_oracle_execute(adapter, mode, second_sql)
    counts["fetch"] = 0
    counts["dml"] = 0

    await _run_oracle_execute(adapter, mode, first_sql)
    assert counts["dml"] == 1
    assert proxy._last_out_binds == {"out": 99}

    await _run_oracle_execute(adapter, mode, second_sql)
    assert counts["dml"] == 2
    assert proxy._last_out_binds is None


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_cached_out_vars_require_cursors(mode: str) -> None:
    """An OUT descriptor on a cached statement still populates the variable and the connection."""
    adapter, proxy, _ = _build_oracle_cache_hit_fixture(mode, client_factory=_OracleMatrixStubClient)
    sql = "INSERT INTO items (name) VALUES (:name) RETURNING id INTO :id"
    _, run_dml, _ = adapter._cache_hit_state
    out = _oracle_native.OracleOutBindVar("NUMBER")
    result = run_dml(sql, {"name": "b", "id": out})
    rowcount, _ = result if mode == "sync" else await result
    assert proxy.checkout_calls == 1
    assert rowcount == 1
    assert out.getvalue() == 42
    assert proxy.out_binds == {"id": 42}
    await _run_oracle_execute(adapter, mode, "SELECT 1 AS a FROM dual")
    proxy._last_out_binds = {"id": 99}
    before = proxy.checkout_calls
    await _run_oracle_execute(adapter, mode, "SELECT 1 AS a FROM dual")
    assert proxy.checkout_calls == before
    assert proxy.out_binds is None


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_execute_response_and_sessionless_options(mode: str) -> None:
    """Response options leave ordinary bind names available and reject incompatible sessionless requests."""
    adapter, proxy, client = _build_oracle_cache_hit_fixture(mode, client_factory=_OracleMatrixStubClient)
    sql = "SELECT 1 AS a FROM dual"
    json = await _run_oracle_execute(adapter, mode, sql, return_format="json_bytes", response_status=201)
    packed = await _run_oracle_execute(adapter, mode, sql, return_format="msgpack_bytes", response_status=202)
    assert isinstance(json, RawJsonResponse)
    assert isinstance(packed, RawMsgPackResponse)
    assert (json.status, packed.status) == (201, 202)
    assert decode_json(json) == decode_msgpack(packed) == [{"a": 1}]
    await _run_oracle_execute(adapter, mode, "SELECT :response_status AS a FROM dual", response_status=22)
    assert client.calls[-1][1]["params"] == {"response_status": 22}
    before = proxy.checkout_calls
    client.calls.clear()
    with pytest.raises(ValueError, match="return_format cannot be combined"):
        await _run_oracle_execute(adapter, mode, sql, return_format="json_bytes", suspend_on_success=True)
    with pytest.raises(ValueError, match="json_decode_mode"):
        await _run_oracle_execute(adapter, mode, sql, json_decode_mode="bad", suspend_on_success=True)
    assert proxy.checkout_calls == before
    assert client.calls == []


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_cache_hit_not_registered_with_execution_args(
    mode: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Oracle adapters route cached runs through with_cursor when `statement_config.execution_args` is non-empty."""
    config = build_oracle_statement_config().replace(execution_args={"out_binds": {"out": "NUMBER"}})
    adapter, _, _ = _build_oracle_cache_hit_fixture(
        mode,
        client_factory=_OracleMatrixStubClient,
        statement_config=config,
    )
    adapter_cls = type(adapter)
    with_cursor_calls = 0
    orig_with_cursor = adapter_cls.with_cursor

    def _counted_with_cursor(self: Any, connection: Any) -> Any:
        nonlocal with_cursor_calls
        with_cursor_calls += 1
        return orig_with_cursor(self, connection)

    monkeypatch.setattr(adapter_cls, "with_cursor", _counted_with_cursor)

    first = await _run_oracle_execute(adapter, mode, "SELECT 1 AS a FROM dual")
    with_cursor_calls = 0
    second = await _run_oracle_execute(adapter, mode, "SELECT 1 AS a FROM dual")
    assert with_cursor_calls == 1
    assert first.all() == [{"a": 1}]
    assert second.all() == [{"a": 1}]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_cache_hit_not_registered_without_checkout_cursor(
    mode: str,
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

    await _run_oracle_execute(adapter, mode, "SELECT 1 AS a FROM dual")
    with_cursor_calls = 0
    cached = await _run_oracle_execute(adapter, mode, "SELECT 1 AS a FROM dual")
    assert with_cursor_calls == 1
    assert cached.all() == [{"a": 1}]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_cache_hit_errors_match_method_path(mode: str) -> None:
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

    await _run_oracle_execute(exec_adapter, mode, sql)
    await _run_oracle_execute(method_adapter, mode, sql)
    before_checkouts = exec_proxy.checkout_calls
    counts["fetch"] = 0
    counts["dml"] = 0

    with pytest.raises(UniqueViolationError) as exec_exc_info:
        await _run_oracle_execute(exec_adapter, mode, sql)
    with pytest.raises(UniqueViolationError) as method_exc_info:
        await _run_oracle_execute(method_adapter, mode, sql)

    assert type(exec_exc_info.value) is type(method_exc_info.value)
    assert exec_exc_info.value.__cause__ is exec_native_err
    assert counts["dml"] == 1
    assert exec_proxy.checkout_calls == before_checkouts


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_suspend_on_success_skips_executor(mode: str) -> None:
    """Verify `execute(..., suspend_on_success=True)` bypasses the cache-hit executor."""
    adapter: Any = (
        SQLSpecOracleSyncDriver(_FakeOracleSessionlessClient())
        if mode == "sync"
        else SQLSpecOracleAsyncDriver(_FakeAsyncOracleSessionlessClient())
    )
    counts = _wrap_oracle_cache_hit_state(adapter, mode)
    sql = "UPDATE sessionless_orders SET status = 'done'"

    await _run_oracle_execute(adapter, mode, sql, suspend_on_success=True)
    await _run_oracle_execute(adapter, mode, sql, suspend_on_success=True)

    assert counts["fetch"] == 0
    assert counts["dml"] == 0


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("hook_name", ["with_cursor", "resolve_last_inserted_id"])
async def test_oracle_subclass_overriding_watched_hook_declines_executor(mode: str, hook_name: str) -> None:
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
    await _run_oracle_execute(adapter, mode, sql)
    override_calls = 0
    await _run_oracle_execute(adapter, mode, sql)
    assert override_calls == 1


class _OracleMissingTableError(RuntimeError):
    """Simulated Oracle ORA-00942 table-or-view-does-not-exist error."""


class _InMemoryOracleADKState:
    """Stateful Oracle ADK statement double supporting named-bind dicts and ORA-00942 checks."""

    def __init__(self, *, missing_table: bool = False) -> None:
        self.missing_table = missing_table
        self.sessions: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.events: list[dict[str, Any]] = []
        self.app_states: dict[str, dict[str, Any]] = {}
        self.user_states: dict[tuple[str, str], dict[str, Any]] = {}
        self.memory_rows: list[dict[str, Any]] = []
        self.artifacts: list[dict[str, Any]] = []
        self.recorded: list[tuple[str, dict[str, Any]]] = []
        self.scripts: list[str] = []
        self.commits = 0

    def execute_script(self, script: str) -> None:
        self.scripts.append(script)

    def commit(self) -> None:
        self.commits += 1

    def select_one_or_none(self, query: str, params: Mapping[str, Any] | None = None) -> dict[str, Any] | None:
        bound = dict(params or {})
        self.recorded.append((query, bound))
        if self.missing_table:
            raise _OracleMissingTableError("ORA-00942: table or view does not exist")
        if "FROM adk_session" in query:
            key = (str(bound["app_name"]), str(bound["user_id"]), str(bound["id"]))
            found = self.sessions.get(key)
            return dict(found) if found is not None else None
        if "FROM adk_app_state" in query:
            found_app = self.app_states.get(str(bound["app_name"]))
            return dict(found_app) if found_app is not None else None
        if "FROM adk_user_state" in query:
            found_user = self.user_states.get((str(bound["app_name"]), str(bound["user_id"])))
            return dict(found_user) if found_user is not None else None
        if "FROM adk_artifact" in query:
            matches = [
                row
                for row in self.artifacts
                if row["app_name"] == bound["app_name"]
                and row["user_id"] == bound["user_id"]
                and row["session_id"] == bound["session_id"]
                and row["filename"] == bound["filename"]
                and ("version" not in bound or row["version"] == bound["version"])
            ]
            if not matches:
                return None
            matches.sort(key=lambda item: int(item["version"]), reverse=True)
            return dict(matches[0])
        return None

    def select(self, query: str, params: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
        bound = dict(params or {})
        self.recorded.append((query, bound))
        if self.missing_table:
            raise _OracleMissingTableError("ORA-00942: table or view does not exist")
        if "FROM adk_artifact" in query and "DISTINCT filename" in query:
            allowed = {"", str(bound["session_id"])} if "session_id IN ('', :session_id)" in query else {""}
            names = sorted(
                {
                    str(row["filename"])
                    for row in self.artifacts
                    if row["app_name"] == bound["app_name"]
                    and row["user_id"] == bound["user_id"]
                    and row["session_id"] in allowed
                }
            )
            return [{"filename": name} for name in names]
        if "FROM adk_artifact" in query:
            matches = [
                dict(row)
                for row in self.artifacts
                if row["app_name"] == bound["app_name"]
                and row["user_id"] == bound["user_id"]
                and row["session_id"] == bound["session_id"]
                and row["filename"] == bound["filename"]
            ]
            matches.sort(key=lambda item: int(item["version"]))
            return matches
        return []

    def execute(self, query: str, params: Mapping[str, Any] | None = None) -> ADKExecResult:
        bound = dict(params or {})
        self.recorded.append((query, bound))
        if self.missing_table:
            raise _OracleMissingTableError("ORA-00942: table or view does not exist")
        now = datetime(2026, 11, 17, 4, 0, tzinfo=UTC)
        if query.startswith("INSERT INTO adk_session"):
            key = (str(bound["app_name"]), str(bound["user_id"]), str(bound["id"]))
            self.sessions[key] = {
                "id": bound["id"],
                "app_name": bound["app_name"],
                "user_id": bound["user_id"],
                "state": bound["state"],
                "create_time": now,
                "update_time": now,
            }
            return ADKExecResult(1)
        if query.startswith("UPDATE adk_session SET update_time ="):
            key = (str(bound["app_name"]), str(bound["user_id"]), str(bound["id"]))
            existing = self.sessions.get(key)
            if existing is None:
                return ADKExecResult(0)
            existing["update_time"] = now
            return ADKExecResult(1)
        if query.startswith("UPDATE adk_session SET state ="):
            key = (str(bound["app_name"]), str(bound["user_id"]), str(bound["id"]))
            existing = self.sessions.get(key)
            if existing is None:
                return ADKExecResult(0)
            existing["state"] = bound["state"]
            existing["update_time"] = now
            return ADKExecResult(1)
        if query.startswith(("INSERT INTO adk_app_state", "UPDATE adk_app_state")):
            self.app_states[str(bound["app_name"])] = {"state": bound["state"]}
            return ADKExecResult(1)
        if query.startswith(("INSERT INTO adk_user_state", "UPDATE adk_user_state")):
            self.user_states[(str(bound["app_name"]), str(bound["user_id"]))] = {"state": bound["state"]}
            return ADKExecResult(1)
        if query.startswith("INSERT INTO adk_event"):
            self.events.append(bound)
            return ADKExecResult(1)
        if query.startswith(
            "DELETE FROM adk_memory WHERE session_id = :session_id AND app_name = :app_name AND user_id = :user_id"
        ):
            before = len(self.memory_rows)
            self.memory_rows = [
                row
                for row in self.memory_rows
                if not (
                    row["session_id"] == bound["session_id"]
                    and row["app_name"] == bound["app_name"]
                    and row["user_id"] == bound["user_id"]
                )
            ]
            return ADKExecResult(before - len(self.memory_rows))
        if query.startswith("MERGE INTO adk_artifact"):
            key_fields = ("app_name", "user_id", "session_id", "filename", "version")
            self.artifacts = [row for row in self.artifacts if any(row[k] != bound[k] for k in key_fields)]
            self.artifacts.append(
                {
                    "app_name": bound["app_name"],
                    "user_id": bound["user_id"],
                    "session_id": bound["session_id"],
                    "filename": bound["filename"],
                    "version": bound["version"],
                    "mime_type": bound.get("mime_type"),
                    "canonical_uri": bound["canonical_uri"],
                    "custom_metadata": bound.get("custom_metadata"),
                    "created_at": bound.get("created_at") or now,
                }
            )
            return ADKExecResult(1)
        if query.startswith("DELETE FROM adk_artifact WHERE"):
            before = len(self.artifacts)
            self.artifacts = [
                row
                for row in self.artifacts
                if not (
                    row["app_name"] == bound["app_name"]
                    and row["user_id"] == bound["user_id"]
                    and row["session_id"] == bound["session_id"]
                    and row["filename"] == bound["filename"]
                )
            ]
            return ADKExecResult(before - len(self.artifacts))
        return ADKExecResult(0)


class _InMemoryOracleADKSyncConfig:
    """Sync config double providing sessions over ``_InMemoryOracleADKState``."""

    def __init__(self, state: _InMemoryOracleADKState, adk_cfg: Mapping[str, Any] | None = None) -> None:
        self.state = state
        self.extension_config: dict[str, Any] = {"adk": dict(adk_cfg or {})}
        self.driver_features: dict[str, Any] = {}

    def provide_session(self, *_args: Any, **_kwargs: Any) -> Any:
        state = self.state

        class _Ctx:
            def __enter__(self) -> _InMemoryOracleADKState:
                return state

            def __exit__(self, *_exc: Any) -> None:
                return None

        return _Ctx()


class _InMemoryOracleADKAsyncConfig:
    """Async config double providing sessions over ``_InMemoryOracleADKState``."""

    def __init__(self, state: _InMemoryOracleADKState, adk_cfg: Mapping[str, Any] | None = None) -> None:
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

            async def select_one_or_none(
                self, query: str, params: Mapping[str, Any] | None = None
            ) -> dict[str, Any] | None:
                return state.select_one_or_none(query, params)

            async def select(self, query: str, params: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
                return state.select(query, params)

            async def execute(self, query: str, params: Mapping[str, Any] | None = None) -> ADKExecResult:
                return state.execute(query, params)

        class _Ctx:
            async def __aenter__(self) -> _AsyncDriver:
                return _AsyncDriver()

            async def __aexit__(self, *_exc: Any) -> None:
                return None

        return _Ctx()


def test_oracle_adk_config_and_missing_dependency() -> None:
    """Oracle ADK aligns config keys and fails loud without google-adk."""
    expected_keys = {
        "compress_events",
        "retention_days",
        "memory_table",
        "artifact_table",
        "use_fts",
        "vector_index_type",
        "vector_dimensions",
        "inmemory",
        "in_memory",
        "json_storage",
        "compression",
        "partitioning",
        "session_table_options",
        "events_table_options",
        "app_state_table_options",
        "user_state_table_options",
        "memory_table_options",
    }
    config_keys = set(OracleADKConfig.__optional_keys__) | set(ADKConfig.__optional_keys__)
    assert expected_keys <= config_keys

    missing_script = (
        "import sys\n"
        "from vertebra.typing import MissingDependencyError\n"
        "sys.modules['google.adk'] = None\n"
        "try:\n"
        "    import vertebra.extensions.sqlspec.adapters.oracle.adk\n"
        "except MissingDependencyError as exc:\n"
        "    assert exc.install_package == 'google-adk'\n"
        "else:\n"
        "    raise AssertionError('Expected MissingDependencyError when google.adk is absent')\n"
    )
    subprocess.run([sys.executable, "-c", missing_script], check=True)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_oracle_adk_session_deltas_merged_state_and_missing_tables(is_async_mode: bool) -> None:
    """Oracle ADK create_session and append_event_and_update_state merge scoped deltas atomically and tolerate ORA-00942."""
    state = _InMemoryOracleADKState()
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
    adk_cfg: OracleADKConfig = {
        "compress_events": True,
        "inmemory": True,
        "json_storage": "json",
        "retention_days": 30,
        "vector_index_type": "hnsw",
        "vector_dimensions": 256,
        "use_fts": True,
    }

    if not is_async_mode:
        sync_store = OracleSyncADKStore(cast("OracleSyncConfig", _InMemoryOracleADKSyncConfig(state, adk_cfg)))
        sync_store.create_tables()
        assert any("INMEMORY" in script for script in state.scripts)
        assert any("ROW STORE COMPRESS ADVANCED" in script for script in state.scripts)

        created = sync_store.create_session(
            "sess-1",
            "app-1",
            "user-1",
            {"local": 1},
            app_state_delta={"app:theme": "dark"},
            user_state_delta={"user:lang": "en"},
        )
        assert created["state"] == {"local": 1, "app:theme": "dark", "user:lang": "en"}
        assert sync_store.get_app_state("app-1") == {"app:theme": "dark"}
        assert sync_store.get_user_state("app-1", "user-1") == {"user:lang": "en"}
        renewed = sync_store.get_session("app-1", "user-1", "sess-1", renew_for=60)
        assert renewed is not None
        assert renewed["state"] == {"local": 1}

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
        with pytest.raises(ValueError, match="event_record scope") as bad_exc:
            sync_store.append_event_and_update_state(bad_event_record, "app-1", "user-1", "sess-1", {})
        assert str(bad_exc.value) == "event_record scope does not match target session arguments."
        missing_event_record: Any = {**event_record, "session_id": "missing-sess"}
        with pytest.raises(ValueError, match="not found during append_event_and_update_state") as missing_exc:
            sync_store.append_event_and_update_state(missing_event_record, "app-1", "user-1", "missing-sess", {})
        assert str(missing_exc.value) == "Session 'missing-sess' not found during append_event_and_update_state."

        missing_store = OracleSyncADKStore(
            cast("OracleSyncConfig", _InMemoryOracleADKSyncConfig(_InMemoryOracleADKState(missing_table=True)))
        )
        assert missing_store.get_session("app-1", "user-1", "sess-1") is None
        assert missing_store.list_sessions("app-1", "user-1") == []
        assert missing_store.get_events("app-1", "user-1", "sess-1") == []
        assert missing_store.get_app_state("app-1") is None
        assert missing_store.get_user_state("app-1", "user-1") is None
        assert missing_store.get_metadata("k") is None
        return

    async_store = OracleAsyncADKStore(cast("OracleAsyncConfig", _InMemoryOracleADKAsyncConfig(state, adk_cfg)))
    await async_store.create_tables()
    assert any("INMEMORY" in script for script in state.scripts)
    assert any("ROW STORE COMPRESS ADVANCED" in script for script in state.scripts)

    created_async = await async_store.create_session(
        "sess-1",
        "app-1",
        "user-1",
        {"local": 1},
        app_state_delta={"app:theme": "dark"},
        user_state_delta={"user:lang": "en"},
    )
    assert created_async["state"] == {"local": 1, "app:theme": "dark", "user:lang": "en"}
    assert await async_store.get_app_state("app-1") == {"app:theme": "dark"}
    assert await async_store.get_user_state("app-1", "user-1") == {"user:lang": "en"}
    renewed_async = await async_store.get_session("app-1", "user-1", "sess-1", renew_for=60)
    assert renewed_async is not None
    assert renewed_async["state"] == {"local": 1}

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
    with pytest.raises(ValueError, match="event_record scope") as bad_async_exc:
        await async_store.append_event_and_update_state(bad_event_record, "app-1", "user-1", "sess-1", {})
    assert str(bad_async_exc.value) == "event_record scope does not match target session arguments."
    missing_async_event: Any = {**event_record, "session_id": "missing-sess"}
    with pytest.raises(ValueError, match="not found during append_event_and_update_state") as missing_async_exc:
        await async_store.append_event_and_update_state(missing_async_event, "app-1", "user-1", "missing-sess", {})
    assert str(missing_async_exc.value) == "Session 'missing-sess' not found during append_event_and_update_state."

    missing_async = OracleAsyncADKStore(
        cast("OracleAsyncConfig", _InMemoryOracleADKAsyncConfig(_InMemoryOracleADKState(missing_table=True)))
    )
    assert await missing_async.get_session("app-1", "user-1", "sess-1") is None
    assert await missing_async.list_sessions("app-1", "user-1") == []
    assert await missing_async.get_events("app-1", "user-1", "sess-1") == []
    assert await missing_async.get_app_state("app-1") is None
    assert await missing_async.get_user_state("app-1", "user-1") is None
    assert await missing_async.get_metadata("k") is None


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_oracle_adk_memory_delete_by_session_owner_scoping_and_artifacts(is_async_mode: bool) -> None:
    """Oracle memory delete_entries_by_session scopes by owner and artifact stores preserve empty-session sentinel and versions."""
    state = _InMemoryOracleADKState()
    state.memory_rows = [
        {"id": "1", "session_id": "s1", "app_name": "app-a", "user_id": "u1"},
        {"id": "2", "session_id": "s1", "app_name": "app-a", "user_id": "u2"},
        {"id": "3", "session_id": "s1", "app_name": "app-b", "user_id": "u1"},
    ]
    adk_cfg: OracleADKConfig = {
        "vector_dimensions": 256,
        "use_fts": True,
        "json_storage": "json",
        "retention_days": 14,
    }
    ts = datetime(2026, 11, 17, 4, 0, tzinfo=UTC)
    art_v0: Any = {
        "app_name": "app-a",
        "user_id": "u1",
        "session_id": None,
        "filename": "user_pref.json",
        "version": 0,
        "mime_type": "application/json",
        "canonical_uri": "memory://bucket/user_pref_v0.json",
        "custom_metadata": None,
        "created_at": ts,
    }
    art_v1: Any = {
        "app_name": "app-a",
        "user_id": "u1",
        "session_id": "s1",
        "filename": "report.pdf",
        "version": 1,
        "mime_type": "application/pdf",
        "canonical_uri": "memory://bucket/report_v1.pdf",
        "custom_metadata": {"rev": 1},
        "created_at": ts,
    }

    if not is_async_mode:
        sync_mem = OracleSyncADKMemoryStore(cast("OracleSyncConfig", _InMemoryOracleADKSyncConfig(state, adk_cfg)))
        sync_mem.create_tables()
        assert "VECTOR(256, FLOAT32)" in state.scripts[-1]
        assert "CTXSYS.CONTEXT" in state.scripts[-1]
        deleted = sync_mem.delete_entries_by_session("s1", "app-a", "u1")
        assert deleted == 1
        assert [row["id"] for row in state.memory_rows] == ["2", "3"]
        del_query, del_params = state.recorded[-1]
        assert "WHERE session_id = :session_id AND app_name = :app_name AND user_id = :user_id" in del_query
        assert del_params == {"session_id": "s1", "app_name": "app-a", "user_id": "u1"}

        sync_art = OracleSyncADKArtifactStore(cast("OracleSyncConfig", _InMemoryOracleADKSyncConfig(state, adk_cfg)))
        sync_art.insert_artifact(art_v0)
        sync_art.insert_artifact(art_v1)
        assert sync_art.list_artifact_keys("app-a", "u1", session_id="s1") == ["report.pdf", "user_pref.json"]
        assert sync_art.list_artifact_keys("app-a", "u1", session_id=None) == ["user_pref.json"]
        versions = sync_art.list_artifact_versions("app-a", "u1", "report.pdf", session_id="s1")
        assert len(versions) == 1
        assert versions[0]["canonical_uri"] == "memory://bucket/report_v1.pdf"
        removed = sync_art.delete_artifact("app-a", "u1", "report.pdf", session_id="s1")
        assert len(removed) == 1
        assert sync_art.list_artifact_keys("app-a", "u1", session_id="s1") == ["user_pref.json"]

        missing_state = _InMemoryOracleADKState(missing_table=True)
        missing_mem = OracleSyncADKMemoryStore(cast("OracleSyncConfig", _InMemoryOracleADKSyncConfig(missing_state)))
        assert missing_mem.search_entries("hello", "app-a", "u1") == []
        assert missing_mem.delete_entries_by_session("s1", "app-a", "u1") == 0
        missing_art = OracleSyncADKArtifactStore(cast("OracleSyncConfig", _InMemoryOracleADKSyncConfig(missing_state)))
        assert missing_art.get_artifact("app-a", "u1", "f.txt") is None
        assert missing_art.list_artifact_keys("app-a", "u1") == []
        assert missing_art.list_artifact_versions("app-a", "u1", "f.txt") == []
        return

    async_mem = OracleAsyncADKMemoryStore(cast("OracleAsyncConfig", _InMemoryOracleADKAsyncConfig(state, adk_cfg)))
    await async_mem.create_tables()
    assert "VECTOR(256, FLOAT32)" in state.scripts[-1]
    assert "CTXSYS.CONTEXT" in state.scripts[-1]
    deleted_async = await async_mem.delete_entries_by_session("s1", "app-a", "u1")
    assert deleted_async == 1
    assert [row["id"] for row in state.memory_rows] == ["2", "3"]
    del_query, del_params = state.recorded[-1]
    assert "WHERE session_id = :session_id AND app_name = :app_name AND user_id = :user_id" in del_query
    assert del_params == {"session_id": "s1", "app_name": "app-a", "user_id": "u1"}

    async_art = OracleAsyncADKArtifactStore(cast("OracleAsyncConfig", _InMemoryOracleADKAsyncConfig(state, adk_cfg)))
    await async_art.insert_artifact(art_v0)
    await async_art.insert_artifact(art_v1)
    assert await async_art.list_artifact_keys("app-a", "u1", session_id="s1") == ["report.pdf", "user_pref.json"]
    assert await async_art.list_artifact_keys("app-a", "u1", session_id=None) == ["user_pref.json"]
    versions_async = await async_art.list_artifact_versions("app-a", "u1", "report.pdf", session_id="s1")
    assert len(versions_async) == 1
    assert versions_async[0]["canonical_uri"] == "memory://bucket/report_v1.pdf"
    removed_async = await async_art.delete_artifact("app-a", "u1", "report.pdf", session_id="s1")
    assert len(removed_async) == 1
    assert await async_art.list_artifact_keys("app-a", "u1", session_id="s1") == ["user_pref.json"]

    missing_state = _InMemoryOracleADKState(missing_table=True)
    missing_async_mem = OracleAsyncADKMemoryStore(
        cast("OracleAsyncConfig", _InMemoryOracleADKAsyncConfig(missing_state))
    )
    assert await missing_async_mem.search_entries("hello", "app-a", "u1") == []
    assert await missing_async_mem.delete_entries_by_session("s1", "app-a", "u1") == 0
    missing_async_art = OracleAsyncADKArtifactStore(
        cast("OracleAsyncConfig", _InMemoryOracleADKAsyncConfig(missing_state))
    )
    assert await missing_async_art.get_artifact("app-a", "u1", "f.txt") is None
    assert await missing_async_art.list_artifact_keys("app-a", "u1") == []
    assert await missing_async_art.list_artifact_versions("app-a", "u1", "f.txt") == []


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


@pytest.mark.parametrize(
    ("config_cls", "store_cls"),
    [
        pytest.param(OracleSyncConfig, OracleSyncADKMemoryStore, id="sync"),
        pytest.param(OracleAsyncConfig, OracleAsyncADKMemoryStore, id="async"),
    ],
)
def test_oracle_adk_memory_like_wildcard_escaping(
    config_cls: type[OracleSyncConfig] | type[OracleAsyncConfig],
    store_cls: type[OracleSyncADKMemoryStore] | type[OracleAsyncADKMemoryStore],
) -> None:
    """Oracle non-FTS ADK memory LIKE escapes %, _, and \\ with ESCAPE '\\'."""
    cfg = config_cls(
        dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
        share_pool=False,
        extension_config={"adk": {"memory_use_fts": False}},
    )
    store = store_cls(cast("Any", cfg))
    built = store._build_search_sql_and_params("100%_A\\b", "app-a", "u1", 10, "user", None)
    assert built is not None
    sql, params, post_sort, effective_limit = built
    assert "LOWER(content_text) LIKE :pattern ESCAPE '\\'" in sql
    assert params["pattern"] == "%100\\%\\_a\\\\b%"
    assert post_sort is False
    assert effective_limit == 10


class _RealDriverSessionlessStubCursor(_StubSyncOracleCursor):
    """Sync cursor double exposing `suspend_on_success` matching native `SyncOracleCursor`."""

    def __init__(
        self,
        owner: "_RealDriverSessionlessSyncClient",
        *,
        enable_uuid_binary: bool = True,
        fetch_decimals: bool = False,
        vector_return_format: str = "list",
        enable_lowercase_column_names: bool = True,
        lazy_begin: bool = False,
    ) -> None:
        super().__init__(
            owner,
            enable_uuid_binary=enable_uuid_binary,
            fetch_decimals=fetch_decimals,
            vector_return_format=vector_return_format,
            enable_lowercase_column_names=enable_lowercase_column_names,
            lazy_begin=lazy_begin,
        )
        self._owner = owner

    def execute(
        self,
        sql: str,
        params: Any = (),
        *,
        out_binds: Any = None,
        suspend_on_success: bool = False,
    ) -> "_RealDriverSessionlessStubCursor":
        _ = out_binds
        self._owner.executed.append((sql, params, suspend_on_success))
        self.rowcount = 1
        if suspend_on_success:
            self._owner.in_transaction = False
        return self


class _RealDriverSessionlessAsyncStubCursor(_StubAsyncOracleCursor):
    """Async cursor double exposing `suspend_on_success` matching native `AsyncOracleCursor`."""

    def __init__(self, sync_cursor: _RealDriverSessionlessStubCursor) -> None:
        super().__init__(sync_cursor)
        self._sessionless_cursor = sync_cursor

    async def execute(
        self,
        sql: str,
        params: Any = (),
        *,
        out_binds: Any = None,
        suspend_on_success: bool = False,
    ) -> "_RealDriverSessionlessAsyncStubCursor":
        self._sessionless_cursor.execute(sql, params, out_binds=out_binds, suspend_on_success=suspend_on_success)
        return self


class _RealDriverSessionlessSyncClient(_StubSyncOracleClient):
    """Sync client double backing real `SyncOracleDriver` sessionless/priority tests."""

    def __init__(self) -> None:
        super().__init__()
        self.executed: list[tuple[str, Any, bool]] = []
        self.priorities: list[str] = []
        self.sessionless_ops: list[tuple[str, Any]] = []

    def cursor(
        self,
        *,
        enable_uuid_binary: bool = True,
        fetch_decimals: bool = False,
        vector_return_format: str = "list",
        enable_lowercase_column_names: bool = True,
        lazy_begin: bool = False,
    ) -> _RealDriverSessionlessStubCursor:
        return _RealDriverSessionlessStubCursor(
            self,
            enable_uuid_binary=enable_uuid_binary,
            fetch_decimals=fetch_decimals,
            vector_return_format=vector_return_format,
            enable_lowercase_column_names=enable_lowercase_column_names,
            lazy_begin=lazy_begin,
        )

    def set_transaction_priority(self, priority: str) -> None:
        self.priorities.append(priority)

    def begin_sessionless_transaction(
        self,
        transaction_id: bytes | None = None,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        txid = transaction_id or b"generated-txid"
        self.in_transaction = True
        self.sessionless_ops.append(("begin", (txid, timeout, defer_round_trip)))
        return txid

    def resume_sessionless_transaction(
        self,
        transaction_id: bytes,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        self.in_transaction = True
        self.sessionless_ops.append(("resume", (transaction_id, timeout, defer_round_trip)))
        return transaction_id

    def suspend_sessionless_transaction(self) -> None:
        self.in_transaction = False
        self.sessionless_ops.append(("suspend", None))


class _RealDriverSessionlessAsyncClient(_StubAsyncOracleClient):
    """Async client double backing real `AsyncOracleDriver` sessionless/priority tests."""

    def __init__(self) -> None:
        super().__init__()
        self._sessionless_sync = _RealDriverSessionlessSyncClient()
        self._sync = self._sessionless_sync

    def cursor(
        self,
        *,
        enable_uuid_binary: bool = True,
        fetch_decimals: bool = False,
        vector_return_format: str = "list",
        enable_lowercase_column_names: bool = True,
        lazy_begin: bool = False,
    ) -> _RealDriverSessionlessAsyncStubCursor:
        return _RealDriverSessionlessAsyncStubCursor(
            self._sessionless_sync.cursor(
                enable_uuid_binary=enable_uuid_binary,
                fetch_decimals=fetch_decimals,
                vector_return_format=vector_return_format,
                enable_lowercase_column_names=enable_lowercase_column_names,
                lazy_begin=lazy_begin,
            )
        )

    async def set_transaction_priority(self, priority: str) -> None:
        self._sessionless_sync.set_transaction_priority(priority)

    async def begin_sessionless_transaction(
        self,
        transaction_id: bytes | None = None,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        return self._sessionless_sync.begin_sessionless_transaction(
            transaction_id, timeout=timeout, defer_round_trip=defer_round_trip
        )

    async def resume_sessionless_transaction(
        self,
        transaction_id: bytes,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        return self._sessionless_sync.resume_sessionless_transaction(
            transaction_id, timeout=timeout, defer_round_trip=defer_round_trip
        )

    async def suspend_sessionless_transaction(self) -> None:
        self._sessionless_sync.suspend_sessionless_transaction()


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_oracle_sqlspec_detects_native_suspend_on_success_and_priority(is_async_mode: bool) -> None:
    """SQLSpec Oracle drivers detect native suspend_on_success and set_transaction_priority on real drivers."""
    native_cfg = OracleConfig(
        host="127.0.0.1",
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
    )

    if not is_async_mode:
        real_driver = SyncOracleDriver(native_cfg)
        with real_driver.checkout_cursor() as native_cursor:
            assert _execute_accepts_suspend_on_success(real_driver) is True
            assert _execute_accepts_suspend_on_success(native_cursor) is True
        real_driver.close()

        stub_client = _RealDriverSessionlessSyncClient()
        driver = SyncOracleDriver(OracleConfig(), client=stub_client)
        sqlspec_driver = SQLSpecOracleSyncDriver(driver)
        assert _execute_accepts_suspend_on_success(driver) is True
        sqlspec_driver.set_transaction_priority("HIGH")
        assert stub_client.priorities == ["HIGH"]

        txid = sqlspec_driver.begin_sessionless_transaction("tx-real-sync")
        assert txid == b"tx-real-sync"
        sqlspec_driver.execute("UPDATE orders SET status = :s", s="done", suspend_on_success=True)
        assert stub_client.executed[-1][2] is True
        assert sqlspec_driver.sessionless_transaction_id is None
        return

    real_async_driver = AsyncOracleDriver(native_cfg)
    async with real_async_driver.checkout_cursor() as native_async_cursor:
        assert _execute_accepts_suspend_on_success(real_async_driver) is True
        assert _execute_accepts_suspend_on_success(native_async_cursor) is True
    await real_async_driver.close()

    async_stub = _RealDriverSessionlessAsyncClient()
    async_driver = AsyncOracleDriver(OracleConfig(), client=async_stub)
    sqlspec_async_driver = SQLSpecOracleAsyncDriver(async_driver)
    assert _execute_accepts_suspend_on_success(async_driver) is True
    assert callable(getattr(async_driver, "set_transaction_priority", None))
    await async_driver.set_transaction_priority("MEDIUM")
    await sqlspec_async_driver.set_transaction_priority("HIGH")
    assert async_stub._sessionless_sync.priorities == ["MEDIUM", "HIGH"]

    async_txid = await sqlspec_async_driver.begin_sessionless_transaction("tx-real-async")
    assert async_txid == b"tx-real-async"
    await sqlspec_async_driver.execute("UPDATE orders SET status = :s", s="done", suspend_on_success=True)
    assert async_stub._sessionless_sync.executed[-1][2] is True
    assert sqlspec_async_driver.sessionless_transaction_id is None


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


class _InMemoryOracleTableEventsSyncConfig:
    """Sync config double providing sessions against `_InMemoryOracleEventTableState`."""

    def __init__(self, state: _InMemoryOracleEventTableState, extension_config: dict[str, Any] | None = None) -> None:
        self._state = state
        self.extension_config: dict[str, Any] = extension_config or {}

    def provide_session(self, *_args: Any, **_kwargs: Any) -> Any:
        state = self._state

        class _Driver:
            def select_one_or_none(self, sql: str, params: dict[str, Any] | None = None) -> dict[str, Any] | None:
                state.executed.append((sql, params))
                channel = (params or {})["channel"]
                return state.select_pending(channel)

            def execute(self, sql: str, params: dict[str, Any] | None = None) -> int:
                return state.execute(sql, params)

            def commit(self) -> None:
                state.commits += 1

            def rollback(self) -> None:
                state.rollbacks += 1

        @contextlib.contextmanager
        def _ctx() -> Iterator[_Driver]:
            yield _Driver()

        return _ctx()


class _InMemoryOracleTableEventsAsyncConfig:
    """Async config double providing sessions against `_InMemoryOracleEventTableState`."""

    def __init__(self, state: _InMemoryOracleEventTableState, extension_config: dict[str, Any] | None = None) -> None:
        self._state = state
        self.extension_config: dict[str, Any] = extension_config or {}

    def provide_session(self, *_args: Any, **_kwargs: Any) -> Any:
        state = self._state

        class _Driver:
            async def select_one_or_none(self, sql: str, params: dict[str, Any] | None = None) -> dict[str, Any] | None:
                state.executed.append((sql, params))
                channel = (params or {})["channel"]
                return state.select_pending(channel)

            async def execute(self, sql: str, params: dict[str, Any] | None = None) -> int:
                return state.execute(sql, params)

            async def commit(self) -> None:
                state.commits += 1

            async def rollback(self) -> None:
                state.rollbacks += 1

        @contextlib.asynccontextmanager
        async def _ctx() -> AsyncIterator[_Driver]:
            yield _Driver()

        return _ctx()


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
            self.session = _SyncTxSession(self)
        if expose_publish:
            self.publish = self._publish_impl

    def _publish_impl(self, channel: str, payload: bytes | str) -> None:
        self.publish_calls.append((channel, payload))
        raw = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        self.queue.append(NotificationEvent(channel=channel, payload=raw))

    def publish_aq(self, queue_name: str, payload: bytes | str) -> str:
        self.publish_aq_calls.append((queue_name, payload))
        raw = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        self.queue.append(NotificationEvent(channel=queue_name, payload=raw))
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
    """Async transactional AQ source double tracking commit, rollback, and publish_aq calls."""

    def __init__(self, *, transactional: bool = True, expose_publish: bool = False) -> None:
        self.queue: deque[NotificationEvent] = deque()
        self.commits = 0
        self.rollbacks = 0
        self.publish_calls: list[tuple[str, bytes | str]] = []
        self.publish_aq_calls: list[tuple[str, bytes | str]] = []
        if transactional:
            self.session = _AsyncTxSession(self)
        if expose_publish:
            self.publish = self._publish_impl

    async def _publish_impl(self, channel: str, payload: bytes | str) -> None:
        self.publish_calls.append((channel, payload))
        raw = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        self.queue.append(NotificationEvent(channel=channel, payload=raw))

    async def publish_aq(self, queue_name: str, payload: bytes | str) -> str:
        self.publish_aq_calls.append((queue_name, payload))
        raw = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        self.queue.append(NotificationEvent(channel=queue_name, payload=raw))
        return "MSG0001"

    async def subscribe(self, channels: Any) -> None:
        _ = channels

    async def listen(self) -> AsyncIterator[NotificationEvent]:
        while self.queue:
            yield self.queue.popleft()
            await asyncio.sleep(0)


class _AsyncTxSession:
    """Async transactional session double counting commit and rollback calls."""

    def __init__(self, owner: "_TxAQAsyncSource") -> None:
        self._owner = owner

    async def commit(self) -> None:
        self._owner.commits += 1

    async def rollback(self) -> None:
        self._owner.rollbacks += 1


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_oracle_table_events_ack_and_nack_transactional_redelivery(is_async: bool) -> None:
    """Table-backed nack resets status to pending without double-incrementing attempts or buffering locally."""
    state = _InMemoryOracleEventTableState()
    backoff_state = _InMemoryOracleEventTableState()

    if not is_async:
        cfg = cast("OracleSyncConfig", _InMemoryOracleTableEventsSyncConfig(state))
        worker_a = OracleSyncEventsBackend(cfg)
        worker_b = OracleSyncEventsBackend(cfg)
        try:
            event_id = worker_a.publish("orders", {"order_id": 10}, {"trace": "t1"})
            claimed_a = worker_a.dequeue("orders", poll_interval=0.01)
            assert claimed_a is not None
            assert claimed_a.event_id == event_id
            assert claimed_a.attempts == 1
            assert state.rows[0]["status"] == "leased"
            assert state.rows[0]["attempts"] == 1

            worker_a.nack(event_id)
            assert not hasattr(worker_a, "_buffers")
            assert state.rows[0]["status"] == "pending"
            assert state.rows[0]["attempts"] == 1
            worker_a.nack(event_id)
            worker_a.nack("unknown-event-id")

            claimed_b = worker_b.dequeue("orders", poll_interval=0.01)
            assert claimed_b is not None
            assert claimed_b.event_id == event_id
            assert claimed_b.payload == {"order_id": 10}
            assert claimed_b.metadata == {"trace": "t1"}
            assert claimed_b.attempts == 2
            assert state.rows[0]["status"] == "leased"
            assert state.rows[0]["attempts"] == 2

            worker_b.ack(event_id)
            assert state.rows[0]["status"] == "acked"
            worker_b.ack("unknown-event-id")
            assert state.rows[0]["status"] == "acked"
            assert worker_a.dequeue("orders", poll_interval=0.0) is None

            backoff_cfg = cast(
                "OracleSyncConfig",
                _InMemoryOracleTableEventsSyncConfig(
                    backoff_state,
                    extension_config={"events": {"retry_backoff_seconds": 5.0}},
                ),
            )
            backoff_worker = OracleSyncEventsBackend(backoff_cfg)
            try:
                backoff_id = backoff_worker.publish("orders", {"order_id": 20})
                claimed_backoff = backoff_worker.dequeue("orders", poll_interval=0.01)
                assert claimed_backoff is not None
                backoff_worker.nack(backoff_id)
                assert backoff_state.rows[0]["status"] == "pending"
                assert backoff_state.rows[0]["attempts"] == 1
                last_sql, last_params = backoff_state.executed[-1]
                assert "NUMTODSINTERVAL" in last_sql
                assert last_params is not None and last_params["backoff_seconds"] == 5.0
                assert backoff_worker.dequeue("orders", poll_interval=0.0) is None
            finally:
                backoff_worker.shutdown()
        finally:
            worker_a.shutdown()
            worker_b.shutdown()
        return

    async_cfg = cast("OracleAsyncConfig", _InMemoryOracleTableEventsAsyncConfig(state))
    async_worker_a = OracleAsyncEventsBackend(async_cfg)
    async_worker_b = OracleAsyncEventsBackend(async_cfg)
    try:
        event_id = await async_worker_a.publish("orders", {"order_id": 10}, {"trace": "t1"})
        claimed_a = await async_worker_a.dequeue("orders", poll_interval=0.01)
        assert claimed_a is not None
        assert claimed_a.event_id == event_id
        assert claimed_a.attempts == 1
        assert state.rows[0]["status"] == "leased"
        assert state.rows[0]["attempts"] == 1

        await async_worker_a.nack(event_id)
        assert not hasattr(async_worker_a, "_buffers")
        assert state.rows[0]["status"] == "pending"
        assert state.rows[0]["attempts"] == 1
        await async_worker_a.nack(event_id)
        await async_worker_a.nack("unknown-event-id")

        claimed_b = await async_worker_b.dequeue("orders", poll_interval=0.01)
        assert claimed_b is not None
        assert claimed_b.event_id == event_id
        assert claimed_b.payload == {"order_id": 10}
        assert claimed_b.metadata == {"trace": "t1"}
        assert claimed_b.attempts == 2
        assert state.rows[0]["status"] == "leased"
        assert state.rows[0]["attempts"] == 2

        await async_worker_b.ack(event_id)
        assert state.rows[0]["status"] == "acked"
        await async_worker_b.ack("unknown-event-id")
        assert state.rows[0]["status"] == "acked"
        assert await async_worker_a.dequeue("orders", poll_interval=0.0) is None

        async_backoff_cfg = cast(
            "OracleAsyncConfig",
            _InMemoryOracleTableEventsAsyncConfig(
                backoff_state,
                extension_config={"events": {"retry_backoff_seconds": 5.0}},
            ),
        )
        async_backoff_worker = OracleAsyncEventsBackend(async_backoff_cfg)
        try:
            backoff_id = await async_backoff_worker.publish("orders", {"order_id": 20})
            claimed_backoff = await async_backoff_worker.dequeue("orders", poll_interval=0.01)
            assert claimed_backoff is not None
            await async_backoff_worker.nack(backoff_id)
            assert backoff_state.rows[0]["status"] == "pending"
            assert backoff_state.rows[0]["attempts"] == 1
            last_sql, last_params = backoff_state.executed[-1]
            assert "NUMTODSINTERVAL" in last_sql
            assert last_params is not None and last_params["backoff_seconds"] == 5.0
            assert await async_backoff_worker.dequeue("orders", poll_interval=0.0) is None
        finally:
            await async_backoff_worker.shutdown()
    finally:
        await async_worker_a.shutdown()
        await async_worker_b.shutdown()


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_oracle_aq_events_ack_commit_and_nack_rollback_or_reenqueue(is_async: bool) -> None:
    """AQ ack commits transactional sessions; nack rolls back or re-enqueues with incremented attempts."""
    notify_cfg = OracleNotifyConfig(poll_timeout=0.05)

    if not is_async:
        cfg = OracleSyncConfig(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)
        tx_source = _TxAQSyncSource(transactional=True, expose_publish=True)
        tx_backend = OracleSyncEventsBackend(cfg, source=cast("Any", tx_source))
        try:
            ev1 = tx_backend.publish("orders", {"step": 1})
            msg1 = tx_backend.dequeue("orders", poll_interval=0.2)
            assert msg1 is not None and msg1.event_id == ev1
            tx_backend.ack("unknown-event-id")
            tx_backend.nack("unknown-event-id")
            assert tx_source.commits == 0
            assert tx_source.rollbacks == 0

            tx_backend.nack(ev1)
            assert tx_source.rollbacks == 1
            assert len(tx_source.publish_calls) == 1

            ev2 = tx_backend.publish("orders", {"step": 2})
            msg2 = tx_backend.dequeue("orders", poll_interval=0.2)
            assert msg2 is not None and msg2.event_id == ev2
            tx_backend.ack(ev2)
            assert tx_source.commits == 1
            tx_backend.ack(ev2)
            assert tx_source.commits == 1
        finally:
            tx_backend.shutdown()

        shared_source = _TxAQSyncSource(transactional=False, expose_publish=True)
        consumer1 = OracleSyncEventsBackend(cfg, source=cast("Any", shared_source))
        consumer2 = OracleSyncEventsBackend(cfg, source=cast("Any", shared_source))
        try:
            ev_aq = consumer1.publish("orders", {"order_id": 42}, {"origin": "aq"})
            first = consumer1.dequeue("orders", poll_interval=0.2)
            assert first is not None
            assert first.event_id == ev_aq
            assert first.attempts == 1
            consumer1.nack(ev_aq)
            assert not hasattr(consumer1, "_buffers")
        finally:
            consumer1.shutdown()

        try:
            redelivered = consumer2.dequeue("orders", poll_interval=0.2)
            assert redelivered is not None
            assert redelivered.event_id == ev_aq
            assert redelivered.payload == {"order_id": 42}
            assert redelivered.metadata == {"origin": "aq"}
            assert redelivered.attempts == 2
            consumer2.ack(ev_aq)
        finally:
            consumer2.shutdown()

        aq_only_source = _TxAQSyncSource(transactional=False, expose_publish=False)
        aq_only_source.publish_aq("orders", '{"event_id": "aq-only-1", "payload": {"k": "v"}}')
        aq_only_c1 = OracleSyncEventsBackend(cfg, source=cast("Any", aq_only_source))
        aq_only_c2 = OracleSyncEventsBackend(cfg, source=cast("Any", aq_only_source))
        try:
            d1 = aq_only_c1.dequeue("orders", poll_interval=0.2)
            assert d1 is not None and d1.attempts == 1
            aq_only_c1.nack(d1.event_id)
        finally:
            aq_only_c1.shutdown()
        try:
            d2 = aq_only_c2.dequeue("orders", poll_interval=0.2)
            assert d2 is not None and d2.event_id == "aq-only-1" and d2.attempts == 2
            aq_only_c2.ack(d2.event_id)
        finally:
            aq_only_c2.shutdown()
        return

    async_cfg = OracleAsyncConfig(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)
    async_tx_source = _TxAQAsyncSource(transactional=True, expose_publish=True)
    async_tx_backend = OracleAsyncEventsBackend(async_cfg, source=cast("Any", async_tx_source))
    try:
        ev1 = await async_tx_backend.publish("orders", {"step": 1})
        msg1 = await async_tx_backend.dequeue("orders", poll_interval=0.2)
        assert msg1 is not None and msg1.event_id == ev1
        await async_tx_backend.ack("unknown-event-id")
        await async_tx_backend.nack("unknown-event-id")
        assert async_tx_source.commits == 0
        assert async_tx_source.rollbacks == 0

        await async_tx_backend.nack(ev1)
        assert async_tx_source.rollbacks == 1
        assert len(async_tx_source.publish_calls) == 1

        ev2 = await async_tx_backend.publish("orders", {"step": 2})
        msg2 = await async_tx_backend.dequeue("orders", poll_interval=0.2)
        assert msg2 is not None and msg2.event_id == ev2
        await async_tx_backend.ack(ev2)
        assert async_tx_source.commits == 1
        await async_tx_backend.ack(ev2)
        assert async_tx_source.commits == 1
    finally:
        await async_tx_backend.shutdown()

    async_client1 = _StubAsyncOracleClient()
    async_client2 = _StubAsyncOracleClient()
    async_client2._sync.aq_queues = async_client1._sync.aq_queues
    async_src1 = AsyncOracleNotificationSource(
        AsyncOracleDriver(OracleConfig(), client=async_client1),
        config=notify_cfg,
    )
    async_src2 = AsyncOracleNotificationSource(
        AsyncOracleDriver(OracleConfig(), client=async_client2),
        config=notify_cfg,
    )
    async_consumer1 = OracleAsyncEventsBackend(async_cfg, source=async_src1)
    async_consumer2 = OracleAsyncEventsBackend(async_cfg, source=async_src2)
    try:
        ev_aq = await async_consumer1.publish("orders", {"order_id": 42}, {"origin": "aq"})
        first = await async_consumer1.dequeue("orders", poll_interval=0.2)
        assert first is not None
        assert first.event_id == ev_aq
        assert first.attempts == 1
        await async_consumer1.nack(ev_aq)
        assert not hasattr(async_consumer1, "_buffers")
    finally:
        await async_consumer1.shutdown()

    try:
        redelivered = await async_consumer2.dequeue("orders", poll_interval=0.2)
        assert redelivered is not None
        assert redelivered.event_id == ev_aq
        assert redelivered.payload == {"order_id": 42}
        assert redelivered.metadata == {"origin": "aq"}
        assert redelivered.attempts == 2
        await async_consumer2.ack(ev_aq)
    finally:
        await async_consumer2.shutdown()

    async_aq_only_source = _TxAQAsyncSource(transactional=False, expose_publish=False)
    await async_aq_only_source.publish_aq("orders", '{"event_id": "aq-only-1", "payload": {"k": "v"}}')
    async_aq_c1 = OracleAsyncEventsBackend(async_cfg, source=cast("Any", async_aq_only_source))
    async_aq_c2 = OracleAsyncEventsBackend(async_cfg, source=cast("Any", async_aq_only_source))
    try:
        d1 = await async_aq_c1.dequeue("orders", poll_interval=0.2)
        assert d1 is not None and d1.attempts == 1
        await async_aq_c1.nack(d1.event_id)
        assert len(async_aq_only_source.publish_aq_calls) == 2
    finally:
        await async_aq_c1.shutdown()
    try:
        d2 = await async_aq_c2.dequeue("orders", poll_interval=0.2)
        assert d2 is not None and d2.event_id == "aq-only-1" and d2.attempts == 2
        await async_aq_c2.ack(d2.event_id)
    finally:
        await async_aq_c2.shutdown()


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_oracle_events_preserve_unacked_on_transient_failure_and_restart_pump(
    monkeypatch: pytest.MonkeyPatch,
    is_async: bool,
) -> None:
    """Verify ack/nack preserve _unacked on transient failure and sync dequeue restarts finished pumps."""
    if not is_async:
        cfg = OracleSyncConfig(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)
        tx_source = _TxAQSyncSource(transactional=True, expose_publish=True)
        backend = OracleSyncEventsBackend(cfg, source=cast("Any", tx_source))
        try:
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
            finally:
                keep_alive.set()
                alive_pump.join(timeout=1.0)

            ev1 = backend.publish("orders", {"step": 1})
            msg1 = backend.dequeue("orders", poll_interval=0.2)
            assert msg1 is not None and msg1.event_id == ev1

            orig_commit = tx_source.session.commit
            fail_once = {"commit": True, "rollback": True}

            def _flaky_commit() -> None:
                if fail_once["commit"]:
                    fail_once["commit"] = False
                    raise RuntimeError("transient commit error")
                orig_commit()

            monkeypatch.setattr(tx_source.session, "commit", _flaky_commit)
            with pytest.raises(RuntimeError, match="transient commit error"):
                backend.ack(ev1)
            assert tx_source.commits == 1
            backend.ack(ev1)
            assert tx_source.commits == 2
            backend.ack(ev1)
            assert tx_source.commits == 2

            ev2 = backend.publish("orders", {"step": 2})
            msg2 = backend.dequeue("orders", poll_interval=0.2)
            assert msg2 is not None and msg2.event_id == ev2

            orig_rollback = tx_source.session.rollback

            def _flaky_rollback() -> None:
                if fail_once["rollback"]:
                    fail_once["rollback"] = False
                    raise RuntimeError("transient rollback error")
                orig_rollback()

            monkeypatch.setattr(tx_source.session, "rollback", _flaky_rollback)
            with pytest.raises(RuntimeError, match="transient rollback error"):
                backend.nack(ev2)
            assert tx_source.rollbacks == 0
            backend.nack(ev2)
            assert tx_source.rollbacks == 1
        finally:
            backend.shutdown()
        return

    async_cfg = OracleAsyncConfig(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)
    async_source = _TxAQAsyncSource(transactional=True, expose_publish=True)
    async_backend = OracleAsyncEventsBackend(async_cfg, source=cast("Any", async_source))
    try:
        ev1 = await async_backend.publish("orders", {"step": 1})
        msg1 = await async_backend.dequeue("orders", poll_interval=0.2)
        assert msg1 is not None and msg1.event_id == ev1

        orig_commit_async = async_source.session.commit
        fail_once_async = {"commit": True, "rollback": True}

        async def _flaky_commit_async() -> None:
            if fail_once_async["commit"]:
                fail_once_async["commit"] = False
                raise RuntimeError("transient async commit error")
            await orig_commit_async()

        monkeypatch.setattr(async_source.session, "commit", _flaky_commit_async)
        with pytest.raises(RuntimeError, match="transient async commit error"):
            await async_backend.ack(ev1)
        assert async_source.commits == 0
        await async_backend.ack(ev1)
        assert async_source.commits == 1
        await async_backend.ack(ev1)
        assert async_source.commits == 1

        ev2 = await async_backend.publish("orders", {"step": 2})
        msg2 = await async_backend.dequeue("orders", poll_interval=0.2)
        assert msg2 is not None and msg2.event_id == ev2

        orig_rollback_async = async_source.session.rollback

        async def _flaky_rollback_async() -> None:
            if fail_once_async["rollback"]:
                fail_once_async["rollback"] = False
                raise RuntimeError("transient async rollback error")
            await orig_rollback_async()

        monkeypatch.setattr(async_source.session, "rollback", _flaky_rollback_async)
        with pytest.raises(RuntimeError, match="transient async rollback error"):
            await async_backend.nack(ev2)
        assert async_source.rollbacks == 0
        await async_backend.nack(ev2)
        assert async_source.rollbacks == 1
    finally:
        await async_backend.shutdown()
