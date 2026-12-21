"""Unit tests for MySQL sync and async drivers, wire auth, leases, and dialect integration."""

import asyncio
import datetime
import decimal
import gc
import socket
import struct
import sys
import threading
import uuid
from typing import Any, Literal, cast
from unittest.mock import AsyncMock, MagicMock

import pyarrow as pa
import pytest
from sqlalchemy import Column, MetaData, Table, create_engine, select, text
from sqlalchemy.ext.asyncio import create_async_engine

from tests._support import settle
from tests._support.broker import AsyncRecordingBroker, RecordingBroker
from tests._support.sql_adapters.mysql import (
    extract_handshake_auth_data,
    mysql_err_packet,
    mysql_handshake_v10,
    mysql_native_scramble,
    mysql_ok_packet,
    mysql_packet,
    read_mysql_packet,
)
from tests.unit.db._pipeline_contract import (
    PIPELINE_EXIT_SCENARIOS,
    PipelineExitScenario,
    PipelineSql,
    run_async_pipeline_exit,
    run_sync_pipeline_exit,
)
from vertebra.db import (
    ArrowCursor,
    AsyncPipelineCapable,
    ConnectionFailure,
    DatabaseError,
    DataError,
    IntegrityError,
    NotFoundError,
    OperationalError,
    PoolExhaustedError,
    ProgrammingError,
    QueryCancelledError,
    SerializationFailure,
    SyncPipelineCapable,
)
from vertebra.db.adapters.mysql import (
    AsyncMySQLDriver,
    AsyncMySQLPipeline,
    MySQLConfig,
    MySQLCore,
    MySQLPoolConfig,
    SyncMySQLDriver,
    SyncMySQLPipeline,
    map_mysql_exception,
)
from vertebra.db.adapters.mysql._native import (
    AsyncMySQLClient,
    MySQLWireTestServer,
    SyncMySQLClient,
    map_mysql_error,
)
from vertebra.db.cloud import AZURE_MYSQL_SCOPE, AWSRDSIAMTokenProvider, AzureEntraTokenProvider
from vertebra.db.dbapi import AsyncDBAPIConnection, SyncDBAPIConnection
from vertebra.extensions.sqlalchemy import (
    AsyncMySQLDialect,
    SyncMySQLDialect,
    Vector,
)
from vertebra.typing import MissingDependencyError, reset_dependency_cache


def test_native_mysql_client_validation_and_redaction(mysql_server: MySQLWireTestServer) -> None:
    """Verify Rust SyncMySQLClient enforces bounds and redacts passwords in repr."""
    client = SyncMySQLClient(dsn=mysql_server.dsn, password="topsecret-password")
    try:
        assert "topsecret-password" not in repr(client)
        assert "***" in repr(client)
    finally:
        client.close()

    with pytest.raises(ValueError, match="port"):
        SyncMySQLClient(host="127.0.0.1", port=0)

    with pytest.raises(ValueError, match="NUL"):
        SyncMySQLClient(host="127.0.0.1\x00bad")

    with pytest.raises(ValueError, match="ssl_mode"):
        SyncMySQLClient(host="127.0.0.1", ssl_mode="bogus")

    with pytest.raises(ValueError, match="pool_max_size"):
        SyncMySQLClient(host="127.0.0.1", pool_min_size=8, pool_max_size=2)

    pool_cfg = MySQLPoolConfig(min_size=2, max_size=8)
    assert pool_cfg.min_size == 2
    assert pool_cfg.max_size == 8


@pytest.mark.parametrize(
    ("sql", "params", "expected_sql", "expected_params"),
    [
        (
            "SELECT * FROM items WHERE id = :id AND status = ':literal' -- :comment\nAND tag = :tag",
            {"id": 7, "tag": "active"},
            "SELECT * FROM items WHERE id = ? AND status = ':literal' -- :comment\nAND tag = ?",
            (7, "active"),
        ),
        (
            "INSERT INTO items (`col:1`, name) VALUES (%(id)s, %(name)s) /* %(ignored)s */",
            {"id": 11, "name": "alice"},
            "INSERT INTO items (`col:1`, name) VALUES (?, ?) /* %(ignored)s */",
            (11, "alice"),
        ),
        (
            "SELECT * FROM items WHERE a = %s AND b = '?literal' -- %s comment\nAND c = %s",
            (10, 20),
            "SELECT * FROM items WHERE a = ? AND b = '?literal' -- %s comment\nAND c = ?",
            (10, 20),
        ),
    ],
)
def test_compile_for_driver_preserves_literals_comments_and_backticks(
    sql: str,
    params: Any,
    expected_sql: str,
    expected_params: tuple[Any, ...],
) -> None:
    """Verify MySQLCore.compile_for_driver rewrites placeholders outside literals, comments, and backticks."""
    compiled_sql, bound = MySQLCore.compile_for_driver(sql, params)
    assert compiled_sql == expected_sql
    assert bound == expected_params
    assert MySQLCore.compile_for_driver("SELECT 1", None) == ("SELECT 1", ())
    assert MySQLCore.compile_for_driver("SELECT 1", ()) == ("SELECT 1", ())


@pytest.mark.parametrize(
    ("errno", "sqlstate", "expected_cls", "expected_transient"),
    [
        (1062, "23000", IntegrityError, False),
        (1452, "23000", IntegrityError, False),
        (1205, "HY000", SerializationFailure, True),
        (1213, "40001", SerializationFailure, True),
        (1317, "70100", QueryCancelledError, False),
        (3024, "HY000", QueryCancelledError, False),
        (1040, "08004", ConnectionFailure, True),
        (2006, "HY000", ConnectionFailure, True),
        (2013, "HY000", ConnectionFailure, True),
        (1406, "22001", DataError, False),
        (1064, "42000", ProgrammingError, False),
        (1146, "42S02", ProgrammingError, False),
    ],
)
def test_map_mysql_exception_hierarchy_and_transience(
    errno: int,
    sqlstate: str,
    expected_cls: type[DatabaseError],
    expected_transient: bool,
) -> None:
    """Verify MySQL vendor errnos map to the canonical DatabaseError hierarchy in both Rust and Python."""
    raw = RuntimeError(f"ERROR {errno} ({sqlstate}): simulated failure")
    mapped = map_mysql_exception(raw)
    assert isinstance(mapped, expected_cls)
    assert mapped.vendor_code == errno
    assert mapped.sqlstate == sqlstate
    assert mapped.is_transient is expected_transient

    rust_mapped = map_mysql_error(errno, sqlstate, "simulated failure")
    assert isinstance(rust_mapped, expected_cls)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_dml_returns_statement_local_insert_id(
    mysql_server: MySQLWireTestServer, mode: Literal["sync", "async"]
) -> None:
    """An UPDATE after INSERT must not inherit the client's previous generated ID."""
    config = MySQLConfig.from_url(mysql_server.dsn)
    driver = SyncMySQLDriver(config) if mode == "sync" else AsyncMySQLDriver(config)
    try:
        create = "CREATE TABLE dml_items (id INT PRIMARY KEY AUTO_INCREMENT, label VARCHAR(32))"
        assert await settle(mode, driver.execute_dml(create)) == (0, None)
        insert = "INSERT INTO dml_items (id, label) VALUES (:id, :label)"
        assert await settle(mode, driver.execute_dml(insert, {"label": "first", "id": 42})) == (1, 42)
        first_insert_id = driver.lastrowid
        assert first_insert_id == 42
        for label, expected_id in (("b", 43), ("c", 44)):
            assert await settle(mode, driver.execute_dml("INSERT INTO dml_items (label) VALUES (?)", (label,))) == (
                1,
                expected_id,
            )
            assert driver.lastrowid == expected_id
        assert await settle(mode, driver.execute_dml("UPDATE dml_items SET label = ?", ("done",))) == (3, None)
        assert driver.lastrowid is None
    finally:
        await settle(mode, driver.close())
    with pytest.raises(OperationalError, match="closed"):
        await settle(mode, driver.execute_dml("DELETE FROM dml_items"))


def test_sync_mysql_driver_crud_types_and_statement_cache(mysql_server: MySQLWireTestServer) -> None:
    """Verify SyncMySQLDriver CRUD, binary prepared statement LRU cache, and scalar/vector/JSON/temporal codecs."""
    cfg = MySQLConfig.from_url(mysql_server.dsn, statement_cache_size=32)
    driver = SyncMySQLDriver(cfg)
    try:
        assert driver.ping() is True
        assert driver.connection_id is not None and driver.connection_id >= 1

        driver.execute(
            "CREATE TABLE unit_items ("
            "id INT PRIMARY KEY AUTO_INCREMENT, "
            "name VARCHAR(64) NOT NULL, "
            "amount DECIMAL(10, 2), "
            "payload JSON, "
            "raw_bytes BLOB, "
            "embedding VECTOR(3), "
            "created_on DATE, "
            "created_at DATETIME(6)"
            ")"
        )

        vec_bytes = struct.pack("<3f", 0.25, 0.5, 0.75)
        d_val = datetime.date(2026, 11, 9)
        dt_val = datetime.datetime(2026, 11, 9, 14, 25, 36, 123456)
        uid = uuid.UUID("12345678-1234-5678-1234-567812345678")

        affected = driver.execute(
            "INSERT INTO unit_items (id, name, amount, payload, raw_bytes, embedding, created_on, created_at) "
            "VALUES (:id, :name, :amount, :payload, :raw_bytes, :embedding, :created_on, :created_at)",
            {
                "id": 1,
                "name": str(uid),
                "amount": decimal.Decimal("123.45"),
                "payload": {"tier": "pro", "active": True},
                "raw_bytes": b"\x00\x01\xfe\xff",
                "embedding": vec_bytes,
                "created_on": d_val,
                "created_at": dt_val,
            },
        )
        assert affected == 1
        assert driver.statement_cache_len() >= 1

        row = driver.select_one("SELECT * FROM unit_items WHERE id = %s", (1,))
        assert row["id"] == 1
        assert row["name"] == str(uid)
        assert decimal.Decimal(str(row["amount"])) == decimal.Decimal("123.45")
        assert bytes(row["raw_bytes"]) == b"\x00\x01\xfe\xff"
        assert bytes(row["embedding"]) == vec_bytes

        rows, cols = driver.execute_with_description("SELECT id, name FROM unit_items WHERE id = %s", (999,))
        assert rows == []
        assert cols == ("id", "name")

        assert driver.select_one_or_none("SELECT id FROM unit_items WHERE id = %s", (999,)) is None
        with pytest.raises(NotFoundError):
            driver.select_one("SELECT id FROM unit_items WHERE id = %s", (999,))
        with pytest.raises(NotFoundError):
            driver.select_value("SELECT id FROM unit_items WHERE id = %s", (999,))

        batch_count = driver.execute_many(
            "INSERT INTO unit_items (id, name, amount, payload, raw_bytes, embedding, created_on, created_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            [
                (2, "second", decimal.Decimal("10.00"), {"k": 2}, b"ab", vec_bytes, d_val, dt_val),
                (3, "third", decimal.Decimal("20.00"), {"k": 3}, b"cd", vec_bytes, d_val, dt_val),
            ],
        )
        assert batch_count == 2

        items, total = driver.select_with_total(
            "SELECT id, name FROM unit_items ORDER BY id",
            count_sql="SELECT COUNT(*) FROM unit_items",
        )
        assert total == 3
        assert [r["id"] for r in items] == [1, 2, 3]
    finally:
        driver.close()

    with pytest.raises(OperationalError, match="SyncMySQLDriver is closed"):
        driver.select("SELECT 1")


def test_sync_mysql_transactions_savepoints_and_pipeline(mysql_server: MySQLWireTestServer) -> None:
    """Verify SyncMySQLDriver transactions, nested savepoints, and SyncMySQLPipeline batching."""
    driver = SyncMySQLDriver(MySQLConfig.from_url(mysql_server.dsn))
    try:
        driver.execute("CREATE TABLE tx_items (id INT PRIMARY KEY, label VARCHAR(64) NOT NULL)")
        assert isinstance(driver, SyncPipelineCapable)

        with driver.transaction():
            driver.execute("INSERT INTO tx_items (id, label) VALUES (%s, %s)", (1, "outer"))
            with pytest.raises(RuntimeError, match="abort_inner"), driver.transaction():
                driver.execute("INSERT INTO tx_items (id, label) VALUES (%s, %s)", (2, "inner_aborted"))
                raise RuntimeError("abort_inner")
            driver.execute("INSERT INTO tx_items (id, label) VALUES (%s, %s)", (3, "inner_kept"))

        rows = driver.select("SELECT id, label FROM tx_items ORDER BY id")
        assert rows == [{"id": 1, "label": "outer"}, {"id": 3, "label": "inner_kept"}]

        pipe = driver.pipeline()
        assert isinstance(pipe, SyncMySQLPipeline)
        with pipe:
            pipe.execute("INSERT INTO tx_items (id, label) VALUES (%s, %s)", (4, "piped_four"))
            pipe.execute("UPDATE tx_items SET label = %s WHERE id = %s", ("piped_updated", 4))
            pipe.select("SELECT id, label FROM tx_items WHERE id = %s", (4,))
            res = pipe.results()
        assert res == [1, 1, [{"id": 4, "label": "piped_updated"}]]
    finally:
        driver.close()


def test_sync_mysql_arrow_cursor_stream_and_bulk_load(mysql_server: MySQLWireTestServer) -> None:
    """Verify SyncMySQLDriver select_to_arrow, stream_arrow_batches, and load_from_arrow over VTBARROW SHM."""
    driver = SyncMySQLDriver(MySQLConfig.from_url(mysql_server.dsn))
    try:
        driver.execute("CREATE TABLE arrow_items (id INT PRIMARY KEY, name VARCHAR(64), score DOUBLE)")
        source_table = pa.table(
            {
                "id": [1, 2, 3, 4],
                "name": ["a", "b", "c", "d"],
                "score": [1.5, 2.5, 3.5, 4.5],
            }
        )
        loaded = driver.load_from_arrow("arrow_items", source_table)
        assert loaded == 4

        cursor = driver.select_to_arrow("SELECT id, name, score FROM arrow_items ORDER BY id", threshold_rows=1)
        assert isinstance(cursor, ArrowCursor)
        assert cursor.row_count == 4
        assert hasattr(cursor, "__arrow_c_stream__")
        assert cursor.to_pylist() == [
            {"id": 1, "name": "a", "score": 1.5},
            {"id": 2, "name": "b", "score": 2.5},
            {"id": 3, "name": "c", "score": 3.5},
            {"id": 4, "name": "d", "score": 4.5},
        ]

        batches = list(driver.stream_arrow_batches("SELECT id, name FROM arrow_items ORDER BY id", batch_size=2))
        assert len(batches) == 2
        assert sum(b.row_count for b in batches) == 4
    finally:
        driver.close()


async def test_async_mysql_driver_lifecycle_pipeline_arrow_and_cancel(
    mysql_server: MySQLWireTestServer,
) -> None:
    """Verify AsyncMySQLDriver native execution, pipeline, Arrow streaming, and KILL QUERY cancellation."""
    driver = AsyncMySQLDriver(MySQLConfig.from_url(mysql_server.dsn))
    try:
        assert isinstance(driver, AsyncPipelineCapable)
        assert await driver.ping() is True
        await driver.execute("CREATE TABLE async_items (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)")

        pipe = driver.pipeline()
        assert isinstance(pipe, AsyncMySQLPipeline)
        async with pipe:
            pipe.execute("INSERT INTO async_items (id, name) VALUES (%s, %s)", (10, "async_one"))
            pipe.execute("INSERT INTO async_items (id, name) VALUES (%s, %s)", (20, "async_two"))
            pipe.select("SELECT id, name FROM async_items ORDER BY id")
            results = await pipe.results()
        assert results == [
            1,
            1,
            [{"id": 10, "name": "async_one"}, {"id": 20, "name": "async_two"}],
        ]

        rows, desc = await driver.execute_with_description("SELECT id, name FROM async_items ORDER BY id")
        assert rows == [(10, "async_one"), (20, "async_two")]
        assert desc == ("id", "name")

        empty_rows, empty_desc = await driver.execute_with_description(
            "SELECT id, name FROM async_items WHERE id = %s",
            (999,),
        )
        assert empty_rows == []
        assert empty_desc == ("id", "name")

        with pytest.raises(NotFoundError):
            await driver.select_one("SELECT id FROM async_items WHERE id = %s", (999,))
        with pytest.raises(NotFoundError):
            await driver.select_value("SELECT id FROM async_items WHERE id = %s", (999,))

        arrow_cur = await driver.select_to_arrow("SELECT id, name FROM async_items ORDER BY id")
        assert isinstance(arrow_cur, ArrowCursor)
        assert arrow_cur.row_count == 2

        await driver.cancel()
        assert mysql_server.kill_query_count >= 1
    finally:
        await driver.close()

    with pytest.raises(OperationalError, match="AsyncMySQLDriver is closed"):
        await driver.select("SELECT 1")


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_mysql_missing_extension_raises_missing_dependency_error(
    monkeypatch: pytest.MonkeyPatch,
    asynchronous: bool,
) -> None:
    """Verify SyncMySQLDriver and AsyncMySQLDriver raise MissingDependencyError when vertebra.db.adapters.mysql._native is absent."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.mysql._native", None)
    reset_dependency_cache("vertebra.db.adapters.mysql._native")
    try:
        cfg = MySQLConfig(dsn="mysql://localhost:3306/app")
        if asynchronous:
            async_driver = AsyncMySQLDriver(cfg)
            with pytest.raises(MissingDependencyError, match="vertebra-core\\[mysql\\]"):
                await async_driver.select("SELECT 1")
        else:
            driver = SyncMySQLDriver(cfg)
            with pytest.raises(MissingDependencyError, match="vertebra-core\\[mysql\\]"):
                driver.select("SELECT 1")
    finally:
        reset_dependency_cache("vertebra.db.adapters.mysql._native")


async def test_async_mysql_cancelled_error_not_swallowed() -> None:
    """Verify AsyncMySQLDriver propagates asyncio.CancelledError without wrapping into OperationalError."""
    client = MagicMock()
    client.is_closed = False
    client.cursor.return_value.execute = AsyncMock(side_effect=asyncio.CancelledError())
    driver = AsyncMySQLDriver(MySQLConfig(dsn="mysql://localhost:3306/app"), client=client)
    with pytest.raises(asyncio.CancelledError):
        await driver.select("SELECT 1")


def test_dbapi_connection_routes_mysql_and_dialect_compilation(
    mysql_server: MySQLWireTestServer,
) -> None:
    """Verify SyncDBAPIConnection routes mysql+vtb URLs to SyncMySQLDriver and compiles MySQL vector types."""
    driver = SyncMySQLDriver(MySQLConfig.from_url(mysql_server.dsn))
    driver.execute("CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)")
    driver.execute("INSERT INTO users (id, name) VALUES (1, 'alpha'), (2, 'beta')")

    conn = SyncDBAPIConnection(mysql_server.dsn.replace("mysql://", "mysql+vtb://"), driver=driver, share_pool=False)
    try:
        cur = conn.cursor()
        cur.execute("SELECT id, name FROM users WHERE id = %s", (1,))
        rows = cur.fetchall()
        assert rows == [(1, "alpha")]
        assert cur.description is not None
        assert cur.description[0][0] == "id"
        conn.commit()
        conn.rollback()
    finally:
        conn.close()

    assert SyncMySQLDialect.paramstyle == "qmark"
    assert SyncMySQLDialect.default_paramstyle == "qmark"
    assert SyncMySQLDialect().insert_executemany_returning is False
    assert SyncMySQLDialect.supports_statement_cache is True

    vec = Vector(512)
    assert vec.get_col_spec("mysql+vtb") == "VECTOR(512)"
    dialect_instance: Any = SyncMySQLDialect()
    tbl = Table("items", MetaData(), Column("embedding", vec))
    compiled_dist = (
        select(tbl).where(tbl.c.embedding.cosine_distance([0.1, 0.2]) < 0.5).compile(dialect=dialect_instance)
    )
    assert "DISTANCE_COSINE(items.embedding, ?)" in str(compiled_dist)
    assert dialect_instance.type_descriptor(vec) is vec
    assert SyncMySQLClient is not None
    assert AsyncMySQLClient is not None


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_drivers_rds_iam_wire_auth_and_close_isolation(mode: str) -> None:
    """Verify Sync and Async MySQL drivers authenticate with SigV4 RDS tokens and isolate close state."""
    provider_a = AWSRDSIAMTokenProvider(
        endpoint_host="db.example.us-east-1.rds.amazonaws.com",
        port=3306,
        region="us-east-1",
        username="vtb",
        access_key_id="AKIAEXAMPLEKEY1234",
        secret_access_key="test-secret-key-placeholder",
        session_token="test-session-placeholder",
        clock=lambda: 1_794_873_600.0,
    )
    expected_token = provider_a.resolve_sync()
    srv = MySQLWireTestServer(expected_password=expected_token)
    try:
        cfg_a = MySQLConfig(
            dsn=f"mysql://vtb@127.0.0.1:{srv.port}/vtb?ssl_mode=disable",
            token_provider=provider_a,
        )
        provider_b = AWSRDSIAMTokenProvider(
            endpoint_host="db.example.us-east-1.rds.amazonaws.com",
            port=3306,
            region="us-east-1",
            username="vtb",
            access_key_id="AKIAEXAMPLEKEY1234",
            secret_access_key="test-secret-key-placeholder",
            clock=lambda: 1_794_873_600.0,
            signer=lambda *, now_ts: f"wrong-token-{int(now_ts)}",
        )
        cfg_b = MySQLConfig(
            dsn=f"mysql://vtb@127.0.0.1:{srv.port}/vtb?ssl_mode=disable",
            token_provider=provider_b,
        )

        if mode == "sync":
            drv_a = SyncMySQLDriver(cfg_a)
            drv_b = SyncMySQLDriver(cfg_b)
            try:
                drv_a.connect()
                assert drv_a.ping() is True
                drv_a.execute("CREATE TABLE rds_iam_items (id INT PRIMARY KEY, label VARCHAR(32) NOT NULL)")
                drv_a.execute("INSERT INTO rds_iam_items (id, label) VALUES (%s, %s)", (1, "ok"))
                assert drv_a.select("SELECT id, label FROM rds_iam_items") == [{"id": 1, "label": "ok"}]
                drv_a.close()
                assert drv_a.ping() is False
                with pytest.raises(OperationalError, match="closed"):
                    drv_a.execute("SELECT 1")
                drv_a.connect()
                assert drv_a.ping() is True
                with pytest.raises(ProgrammingError):
                    drv_b.ping()
            finally:
                drv_a.close()
                drv_b.close()
        else:
            async_drv_a = AsyncMySQLDriver(cfg_a)
            async_drv_b = AsyncMySQLDriver(cfg_b)
            try:
                await async_drv_a.connect()
                assert await async_drv_a.ping() is True
                await async_drv_a.execute("CREATE TABLE rds_iam_items (id INT PRIMARY KEY, label VARCHAR(32) NOT NULL)")
                await async_drv_a.execute("INSERT INTO rds_iam_items (id, label) VALUES (%s, %s)", (1, "ok"))
                assert await async_drv_a.select("SELECT id, label FROM rds_iam_items") == [{"id": 1, "label": "ok"}]
                await async_drv_a.close()
                assert await async_drv_a.ping() is False
                with pytest.raises(OperationalError, match="closed"):
                    await async_drv_a.execute("SELECT 1")
                await async_drv_a.connect()
                assert await async_drv_a.ping() is True
                with pytest.raises(ProgrammingError):
                    await async_drv_b.ping()
            finally:
                await async_drv_a.close()
                await async_drv_b.close()
    finally:
        srv.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_drivers_token_provider_refresh_and_auth_retry(mode: str) -> None:
    """Verify Sync and Async MySQL drivers rotate expiring IAM tokens and force-refresh once on 1045."""
    now = [1000.0]
    issued: list[str] = []

    def _sync_mint(*, now_ts: float) -> str:
        token = f"test-token-placeholder-{len(issued) + 1}-{int(now_ts)}"
        issued.append(token)
        return token

    async def _async_mint(*, now_ts: float) -> str:
        await asyncio.sleep(0)
        return _sync_mint(now_ts=now_ts)

    provider = AWSRDSIAMTokenProvider(
        endpoint_host="127.0.0.1",
        port=3306,
        region="us-east-1",
        username="iam_user",
        refresh_margin_seconds=60.0,
        token_ttl_seconds=900,
        clock=lambda: now[0],
        signer=_async_mint if mode == "async" else _sync_mint,
    )

    nonce = b"12345678901234567890"
    auth_results: list[tuple[int, bool]] = []
    reject_conn_indices = {2, 4, 5}
    stop_event = threading.Event()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(16)
        srv.settimeout(0.2)
        port = srv.getsockname()[1]

        def _handle_conn(conn: socket.socket, conn_idx: int) -> None:
            with conn:
                conn.sendall(mysql_packet(0, mysql_handshake_v10(conn_idx + 1, nonce)))
                try:
                    seq, payload = read_mysql_packet(conn)
                except EOFError:
                    return
                auth_data = extract_handshake_auth_data(payload)
                latest_token = issued[-1] if issued else ""
                expected_scramble = mysql_native_scramble(latest_token, nonce)
                matched = auth_data == expected_scramble
                auth_results.append((conn_idx, matched))
                if conn_idx in reject_conn_indices or not matched:
                    conn.sendall(mysql_packet(seq + 1, mysql_err_packet(1045, "28000", "Access denied for user")))
                    return
                conn.sendall(mysql_packet(seq + 1, mysql_ok_packet()))
                while True:
                    try:
                        cmd_seq, cmd_payload = read_mysql_packet(conn)
                    except EOFError:
                        break
                    if not cmd_payload or cmd_payload[0] == 0x01:
                        break
                    if cmd_payload[0] == 0x0E:
                        conn.sendall(mysql_packet(cmd_seq + 1, mysql_ok_packet()))
                    else:
                        conn.sendall(mysql_packet(cmd_seq + 1, mysql_ok_packet()))

        def _server() -> None:
            idx = 0
            while not stop_event.is_set():
                try:
                    conn, _ = srv.accept()
                except TimeoutError:
                    continue
                except OSError:
                    break
                t = threading.Thread(target=_handle_conn, args=(conn, idx), daemon=True)
                t.start()
                idx += 1

        srv_thread = threading.Thread(target=_server, daemon=True)
        srv_thread.start()

        cfg = MySQLConfig(
            dsn=f"mysql://iam_user@127.0.0.1:{port}/appdb?ssl_mode=disable",
            token_provider=provider,
        )
        try:
            if mode == "sync":
                driver = SyncMySQLDriver(cfg)
                try:
                    driver.connect()
                    assert driver.ping() is True
                    assert len(issued) == 1

                    now[0] = 1850.0
                    assert driver.ping() is True
                    assert len(issued) == 2

                    driver.close()
                    driver.connect()
                    assert driver.ping() is True
                    assert len(issued) == 3

                    driver.close()
                    driver.connect()
                    with pytest.raises(ProgrammingError) as exc_info:
                        driver.ping()
                    assert exc_info.value.vendor_code == 1045
                    assert exc_info.value.sqlstate == "28000"
                    assert len(issued) == 4
                    for tok in issued:
                        assert tok not in repr(driver)
                        assert tok not in str(exc_info.value)
                finally:
                    driver.close()
            else:
                async_driver = AsyncMySQLDriver(cfg)
                try:
                    await async_driver.connect()
                    assert await async_driver.ping() is True
                    assert len(issued) == 1

                    now[0] = 1850.0
                    assert await async_driver.ping() is True
                    assert len(issued) == 2

                    await async_driver.close()
                    await async_driver.connect()
                    assert await async_driver.ping() is True
                    assert len(issued) == 3

                    await async_driver.close()
                    await async_driver.connect()
                    with pytest.raises(ProgrammingError) as exc_info:
                        await async_driver.ping()
                    assert exc_info.value.vendor_code == 1045
                    assert exc_info.value.sqlstate == "28000"
                    assert len(issued) == 4
                    for tok in issued:
                        assert tok not in repr(async_driver)
                        assert tok not in str(exc_info.value)
                finally:
                    await async_driver.close()
        finally:
            stop_event.set()
            srv_thread.join(timeout=2.0)

    assert len(auth_results) == 6
    assert all(matched for _, matched in auth_results)


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("explicit_scope", "expected_scope"),
    [
        (None, AZURE_MYSQL_SCOPE),
        ("https://custom.mysql.example/.default", "https://custom.mysql.example/.default"),
    ],
)
async def test_mysql_drivers_azure_entra_default_scope_wire_auth_and_refresh(
    mode: str,
    explicit_scope: str | None,
    expected_scope: str,
) -> None:
    """Verify Sync and Async MySQL drivers inject AZURE_MYSQL_SCOPE, pass bearer tokens, and refresh pre-expiry."""
    now = [1000.0]
    seen_scopes: list[str] = []
    issued: list[str] = []

    def _sync_fetch(scope: str) -> dict[str, Any]:
        seen_scopes.append(scope)
        tok = f"test-token-placeholder-mysql-{len(issued) + 1}"
        issued.append(tok)
        return {"access_token": tok, "expires_in": 600}

    async def _async_fetch(scope: str) -> dict[str, Any]:
        await asyncio.sleep(0)
        return _sync_fetch(scope)

    provider = AzureEntraTokenProvider(
        tenant_id="contoso.onmicrosoft.com",
        client_id="mysql-client",
        client_secret="test-client-secret-placeholder",
        scope=explicit_scope,
        refresh_margin_seconds=120.0,
        clock=lambda: now[0],
        fetcher=_async_fetch if mode == "async" else _sync_fetch,
    )

    nonce = b"12345678901234567890"
    auth_results: list[bool] = []
    stop_event = threading.Event()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(8)
        srv.settimeout(0.2)
        port = srv.getsockname()[1]

        def _handle_conn(conn: socket.socket, conn_idx: int) -> None:
            with conn:
                conn.sendall(mysql_packet(0, mysql_handshake_v10(conn_idx + 1, nonce)))
                try:
                    seq, payload = read_mysql_packet(conn)
                except EOFError:
                    return
                auth_data = extract_handshake_auth_data(payload)
                latest_token = issued[-1] if issued else ""
                matched = auth_data == mysql_native_scramble(latest_token, nonce)
                auth_results.append(matched)
                if not matched:
                    conn.sendall(mysql_packet(seq + 1, mysql_err_packet(1045, "28000", "Access denied for user")))
                    return
                conn.sendall(mysql_packet(seq + 1, mysql_ok_packet()))
                while True:
                    try:
                        cmd_seq, cmd_payload = read_mysql_packet(conn)
                    except EOFError:
                        break
                    if not cmd_payload or cmd_payload[0] == 0x01:
                        break
                    if cmd_payload[0] == 0x16:
                        prep_ok = b"\x00" + struct.pack("<IHHBH", 1, 0, 0, 0, 0)
                        conn.sendall(mysql_packet(cmd_seq + 1, prep_ok))
                    else:
                        conn.sendall(mysql_packet(cmd_seq + 1, mysql_ok_packet()))

        def _server() -> None:
            idx = 0
            while not stop_event.is_set():
                try:
                    conn, _ = srv.accept()
                except TimeoutError:
                    continue
                except OSError:
                    break
                t = threading.Thread(target=_handle_conn, args=(conn, idx), daemon=True)
                t.start()
                idx += 1

        srv_thread = threading.Thread(target=_server, daemon=True)
        srv_thread.start()

        cfg = MySQLConfig(
            dsn=f"mysql://entra_user@127.0.0.1:{port}/appdb?ssl_mode=disable",
            token_provider=provider,
        )
        try:
            if mode == "sync":
                driver = SyncMySQLDriver(cfg)
                try:
                    assert driver.config.token_provider.scope == expected_scope
                    driver.connect()
                    assert driver.ping() is True
                    assert len(issued) == 1

                    now[0] = 1480.0
                    assert driver.ping() is True
                    assert len(issued) == 2

                    for rendered in (repr(cfg), repr(driver)):
                        assert "test-client-secret-placeholder" not in rendered
                        assert all(tok not in rendered for tok in issued)
                finally:
                    driver.close()
            else:
                async_driver = AsyncMySQLDriver(cfg)
                try:
                    assert async_driver.config.token_provider.scope == expected_scope
                    await async_driver.connect()
                    assert await async_driver.ping() is True
                    assert len(issued) == 1

                    now[0] = 1480.0
                    assert await async_driver.ping() is True
                    assert len(issued) == 2

                    for rendered in (repr(cfg), repr(async_driver)):
                        assert "test-client-secret-placeholder" not in rendered
                        assert all(tok not in rendered for tok in issued)
                finally:
                    await async_driver.close()
        finally:
            stop_event.set()
            srv_thread.join(timeout=2.0)

    assert seen_scopes == [expected_scope, expected_scope]
    assert auth_results == [True, True]


class _FakeMySQLError(Exception):
    """Exception double carrying vendor_code and sqlstate for MySQL dialect tests."""

    def __init__(self, *args: Any, vendor_code: int | None = None, sqlstate: str | None = None) -> None:
        super().__init__(*args)
        self.vendor_code = vendor_code
        self.sqlstate = sqlstate


def _raise_with_cause(outer: Exception, cause: Exception) -> Exception:
    outer.__cause__ = cause
    return outer


@pytest.mark.parametrize(
    "dialect_cls",
    [SyncMySQLDialect, AsyncMySQLDialect],
)
@pytest.mark.parametrize(
    ("exc_factory", "expected_code", "expected_disconnect"),
    [
        (lambda: _FakeMySQLError("MySQL server has gone away", vendor_code=2006), 2006, True),
        (lambda: _FakeMySQLError("Lost connection during query", vendor_code=2013), 2013, True),
        (lambda: _FakeMySQLError(2013, "Lost connection"), 2013, True),
        (
            lambda: _raise_with_cause(
                _FakeMySQLError("wrapped"),
                _FakeMySQLError("inner gone away", vendor_code=2006),
            ),
            2006,
            True,
        ),
        (lambda: _FakeMySQLError("comm link", sqlstate="08S01"), None, True),
        (lambda: _FakeMySQLError("duplicate entry", vendor_code=1062), 1062, False),
        (lambda: _FakeMySQLError("deadlock", sqlstate="40001"), None, False),
    ],
)
def test_mysql_extract_error_code_and_disconnect(
    dialect_cls: type[SyncMySQLDialect | AsyncMySQLDialect],
    exc_factory: Any,
    expected_code: int | None,
    expected_disconnect: bool,
) -> None:
    """Verify MySQL _extract_error_code and is_disconnect across vendor codes, causes, and SQLSTATE 08*."""
    dialect = dialect_cls()
    err = exc_factory()
    assert dialect._extract_error_code(err) == expected_code
    assert dialect.is_disconnect(err) is expected_disconnect


class _FakeMySQLProtocolCursor:
    """Minimal PEP 249 sync cursor backed by _FakeMySQLSyncProtocolDriver."""

    description: tuple[tuple[Any, ...], ...] | None
    rowcount: int
    lastrowid: int | None
    arraysize: int

    def __init__(self, driver: "_FakeMySQLSyncProtocolDriver") -> None:
        self._driver = driver
        self._rows: list[tuple[Any, ...]] = []
        self._pos = 0
        self.description = None
        self.rowcount = -1
        self.lastrowid = None
        self.arraysize = 1

    def execute(self, sql: str, parameters: Any = ()) -> "_FakeMySQLProtocolCursor":
        """Execute a statement through the backing driver and buffer returned rows."""
        self._rows, self.description = self._driver.execute_with_description(sql, parameters)
        self._pos = 0
        self.rowcount = len(self._rows)
        return self

    def executemany(self, sql: str, seq_of_parameters: Any) -> "_FakeMySQLProtocolCursor":
        """Execute a statement once per parameter set and record the batch size."""
        count = 0
        for params in seq_of_parameters:
            self.execute(sql, params)
            count += 1
        self._rows = []
        self._pos = 0
        self.description = None
        self.rowcount = count
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        """Return the next buffered row, or `None` when exhausted."""
        if self._pos >= len(self._rows):
            return None
        row = self._rows[self._pos]
        self._pos += 1
        return row

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Return up to `size` buffered rows."""
        n = self.arraysize if size is None else size
        batch = self._rows[self._pos : self._pos + n]
        self._pos += len(batch)
        return batch

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Return all remaining buffered rows."""
        rest = self._rows[self._pos :]
        self._pos = len(self._rows)
        return rest

    def close(self) -> None:
        """Release any buffered rows."""
        self._rows = []


class _FakeMySQLAsyncProtocolCursor:
    """Minimal PEP 249 async cursor delegating to _FakeMySQLProtocolCursor."""

    def __init__(self, sync_cursor: _FakeMySQLProtocolCursor) -> None:
        self._sync = sync_cursor

    @property
    def description(self) -> tuple[tuple[Any, ...], ...] | None:
        """Return PEP 249 column metadata tuples from the backing cursor."""
        return self._sync.description

    @property
    def rowcount(self) -> int:
        """Return the affected or buffered row count from the backing cursor."""
        return self._sync.rowcount

    @property
    def lastrowid(self) -> int | None:
        """Return the last inserted row identifier from the backing cursor."""
        return self._sync.lastrowid

    @property
    def arraysize(self) -> int:
        """Return the default batch size from the backing cursor."""
        return self._sync.arraysize

    async def execute(self, sql: str, parameters: Any = ()) -> "_FakeMySQLAsyncProtocolCursor":
        """Execute a statement asynchronously via the backing sync cursor."""
        self._sync.execute(sql, parameters)
        return self

    async def executemany(self, sql: str, seq_of_parameters: Any) -> "_FakeMySQLAsyncProtocolCursor":
        """Execute a statement across parameter sets asynchronously via the backing cursor."""
        self._sync.executemany(sql, seq_of_parameters)
        return self

    async def fetchone(self) -> tuple[Any, ...] | None:
        """Return the next buffered row asynchronously."""
        return self._sync.fetchone()

    async def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Return up to `size` buffered rows asynchronously."""
        return self._sync.fetchmany(size)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        """Return all remaining buffered rows asynchronously."""
        return self._sync.fetchall()

    async def close(self) -> None:
        """Release any buffered rows asynchronously."""
        self._sync.close()


class _FakeMySQLSyncProtocolDriver:
    """Protocol-fake sync MySQL driver supporting initialize(), do_ping(), and isolation levels."""

    def __init__(self) -> None:
        self.isolation_level = "REPEATABLE-READ"
        self.statements: list[str] = []

    def cursor(self, *, lazy_begin: bool = False) -> _FakeMySQLProtocolCursor:
        """Create a sync cursor backed by this driver double."""
        _ = lazy_begin
        return _FakeMySQLProtocolCursor(self)

    def begin(self, isolation_level: str | None = None) -> None:
        _ = isolation_level

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def close(self) -> None:
        return None

    def execute_with_description(
        self,
        sql: str,
        parameters: Any = (),
    ) -> tuple[list[tuple[Any, ...]], tuple[tuple[Any, ...], ...] | None]:
        _ = parameters
        self.statements.append(sql)
        upper = sql.strip().upper()
        if upper == "SELECT VERSION()":
            return [("8.0.36",)], (("version", None, None, None, None, None, None),)
        if upper == "SELECT DATABASE()":
            return [("appdb",)], (("database", None, None, None, None, None, None),)
        if upper == "SELECT @@CHARACTER_SET_CLIENT":
            return [("utf8mb4",)], (("charset", None, None, None, None, None, None),)
        if upper == "SELECT @@TRANSACTION_ISOLATION":
            return [(self.isolation_level,)], (("isolation", None, None, None, None, None, None),)
        if upper == "SELECT @@SQL_MODE":
            return [("STRICT_TRANS_TABLES",)], (("sql_mode", None, None, None, None, None, None),)
        if upper == "SELECT @@LOWER_CASE_TABLE_NAMES":
            return [(0,)], (("lctn", None, None, None, None, None, None),)
        if upper.startswith("SET SESSION TRANSACTION ISOLATION LEVEL "):
            self.isolation_level = upper.removeprefix("SET SESSION TRANSACTION ISOLATION LEVEL ").replace(" ", "-")
            return [], None
        if upper == "SELECT 1":
            return [(1,)], (("1", None, None, None, None, None, None),)
        return [], None


class _FakeMySQLAsyncProtocolDriver:
    """Protocol-fake async MySQL driver delegating to _FakeMySQLSyncProtocolDriver."""

    def __init__(self, sync_driver: _FakeMySQLSyncProtocolDriver) -> None:
        self._sync = sync_driver

    def cursor(self, *, lazy_begin: bool = False) -> _FakeMySQLAsyncProtocolCursor:
        """Create an async cursor backed by this driver double."""
        _ = lazy_begin
        return _FakeMySQLAsyncProtocolCursor(_FakeMySQLProtocolCursor(self._sync))

    async def begin(self, isolation_level: str | None = None) -> None:
        self._sync.begin(isolation_level)

    async def commit(self) -> None:
        self._sync.commit()

    async def rollback(self) -> None:
        self._sync.rollback()

    async def close(self) -> None:
        self._sync.close()

    async def execute_with_description(
        self,
        sql: str,
        parameters: Any = (),
    ) -> tuple[list[tuple[Any, ...]], tuple[tuple[Any, ...], ...] | None]:
        return self._sync.execute_with_description(sql, parameters)


async def test_mysql_sync_and_async_engine_initialize_and_isolation() -> None:
    """Verify create_engine('mysql+vtb://...') and create_async_engine('mysql+vtb_async://...') lifecycle."""
    sync_driver = _FakeMySQLSyncProtocolDriver()
    sync_engine = create_engine(
        "mysql+vtb://localhost:3306/appdb",
        creator=lambda: SyncDBAPIConnection(
            "mysql+vtb://localhost:3306/appdb",
            driver=sync_driver,
            share_pool=False,
        ),
    )
    try:
        with sync_engine.connect() as conn:
            assert sync_engine.dialect.server_version_info == (8, 0, 36)
            assert sync_engine.dialect.default_schema_name == "appdb"
            dbapi_conn = conn.connection.dbapi_connection
            assert dbapi_conn is not None
            assert sync_engine.dialect.do_ping(dbapi_conn) is True
            assert sync_engine.dialect.get_isolation_level(dbapi_conn) == "REPEATABLE READ"
            sync_engine.dialect.set_isolation_level(dbapi_conn, "READ COMMITTED")
            assert sync_engine.dialect.get_isolation_level(dbapi_conn) == "READ COMMITTED"
            assert conn.execute(text("SELECT 1")).scalar() == 1
    finally:
        sync_engine.dispose()

    async_inner = _FakeMySQLSyncProtocolDriver()
    async_driver = _FakeMySQLAsyncProtocolDriver(async_inner)
    async_engine = create_async_engine(
        "mysql+vtb_async://localhost:3306/appdb",
        async_creator=lambda: AsyncDBAPIConnection(
            "mysql+vtb_async://localhost:3306/appdb",
            driver=async_driver,
            share_pool=False,
        ),
    )
    try:
        async with async_engine.connect() as aconn:
            assert async_engine.dialect.server_version_info == (8, 0, 36)
            assert async_engine.dialect.default_schema_name == "appdb"

            def _exercise_async_dbapi(sc: Any) -> tuple[bool, str, str]:
                raw = sc.connection.dbapi_connection
                assert raw is not None
                ping = async_engine.dialect.do_ping(raw)
                before = async_engine.dialect.get_isolation_level(raw)
                async_engine.dialect.set_isolation_level(raw, "READ COMMITTED")
                after = async_engine.dialect.get_isolation_level(raw)
                return ping, before, after

            ping_ok, level, updated_level = await aconn.run_sync(_exercise_async_dbapi)
            assert ping_ok is True
            assert level == "REPEATABLE READ"
            assert updated_level == "READ COMMITTED"
            assert (await aconn.execute(text("SELECT 1"))).scalar() == 1
    finally:
        await async_engine.dispose()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_driver_broker_lease_lifecycle(
    mysql_server: MySQLWireTestServer,
    mode: str,
) -> None:
    """Verify broker leases are acquired once per client, released on close or drop, skipped when absent; refusals raise."""
    cfg = MySQLConfig.from_url(mysql_server.dsn)
    unused_broker = RecordingBroker()

    if mode == "sync":
        no_broker_drv = SyncMySQLDriver(cfg, broker=None)
        try:
            for i in range(10):
                assert no_broker_drv.select("SELECT :a AS a", {"a": i}) == [{"a": i}]
        finally:
            no_broker_drv.close()
        assert len(unused_broker.acquire_calls) == 0
        assert len(unused_broker.release_calls) == 0

        broker = RecordingBroker()
        drv = SyncMySQLDriver(cfg, broker=broker)
        try:
            for i in range(10):
                assert drv.select("SELECT :a AS a", {"a": i}) == [{"a": i}]
            assert len(broker.acquire_calls) == 1
            assert len(broker.release_calls) == 0
        finally:
            drv.close()
        assert len(broker.acquire_calls) == 1
        assert len(broker.release_calls) == 1

        refused_broker = RecordingBroker(refuse=True)
        refused_drv = SyncMySQLDriver(cfg, broker=refused_broker)
        try:
            with pytest.raises(PoolExhaustedError):
                refused_drv.connect()
            assert len(refused_broker.acquire_calls) == 1
            refused_broker.refuse = False
            assert refused_drv.select("SELECT 1 AS a") == [{"a": 1}]
            assert len(refused_broker.acquire_calls) == 2
        finally:
            refused_drv.close()
        assert len(refused_broker.release_calls) == 1

        drop_broker = RecordingBroker()
        ephemeral = SyncMySQLDriver(cfg, broker=drop_broker)
        ephemeral.connect()
        assert ephemeral.select("SELECT 1 AS a") == [{"a": 1}]
        assert len(drop_broker.acquire_calls) == 1
        assert len(drop_broker.release_calls) == 0
        del ephemeral
        gc.collect()
        assert len(drop_broker.release_calls) == 1
    else:
        no_broker_async = AsyncMySQLDriver(cfg, broker=None)
        try:
            for i in range(10):
                assert await no_broker_async.select("SELECT :a AS a", {"a": i}) == [{"a": i}]
        finally:
            await no_broker_async.close()
        assert len(unused_broker.acquire_calls) == 0
        assert len(unused_broker.release_calls) == 0

        async_broker = AsyncRecordingBroker()
        async_drv = AsyncMySQLDriver(cfg, broker=async_broker)
        try:
            for i in range(10):
                assert await async_drv.select("SELECT :a AS a", {"a": i}) == [{"a": i}]
            assert len(async_broker.acquire_calls) == 1
            assert len(async_broker.release_calls) == 0
        finally:
            await async_drv.close()
        assert len(async_broker.acquire_calls) == 1
        assert len(async_broker.release_calls) == 1

        refused_async_broker = AsyncRecordingBroker(refuse=True)
        refused_async_drv = AsyncMySQLDriver(cfg, broker=refused_async_broker)
        try:
            with pytest.raises(PoolExhaustedError):
                await refused_async_drv.connect()
            assert len(refused_async_broker.acquire_calls) == 1
            refused_async_broker.refuse = False
            await refused_async_drv.connect()
            assert await refused_async_drv.select("SELECT 1 AS a") == [{"a": 1}]
            assert len(refused_async_broker.acquire_calls) == 2
        finally:
            await refused_async_drv.close()
        assert len(refused_async_broker.release_calls) == 1

        drop_async_broker = AsyncRecordingBroker()
        ephemeral_async = AsyncMySQLDriver(cfg, broker=drop_async_broker)
        await ephemeral_async.connect()
        assert await ephemeral_async.select("SELECT 1 AS a") == [{"a": 1}]
        assert len(drop_async_broker.acquire_calls) == 1
        assert len(drop_async_broker.release_calls) == 0
        del ephemeral_async
        gc.collect()
        assert len(drop_async_broker.release_calls) == 1


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_driver_lease_across_auth_refresh(mode: str) -> None:
    """Verify broker lease is released and re-acquired around an authentication refresh retry."""
    issued: list[str] = []

    def _sync_mint(*, now_ts: float) -> str:
        token = f"test-token-placeholder-{len(issued) + 1}-{int(now_ts)}"
        issued.append(token)
        return token

    async def _async_mint(*, now_ts: float) -> str:
        await asyncio.sleep(0)
        return _sync_mint(now_ts=now_ts)

    provider = AWSRDSIAMTokenProvider(
        endpoint_host="127.0.0.1",
        port=3306,
        region="us-east-1",
        username="iam_user",
        refresh_margin_seconds=60.0,
        token_ttl_seconds=900,
        clock=lambda: 1000.0,
        signer=_async_mint if mode == "async" else _sync_mint,
    )

    nonce = b"12345678901234567890"
    stop_event = threading.Event()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(16)
        srv.settimeout(0.2)
        port = srv.getsockname()[1]

        def _handle_conn(conn: socket.socket, conn_idx: int) -> None:
            with conn:
                conn.sendall(mysql_packet(0, mysql_handshake_v10(conn_idx + 1, nonce)))
                try:
                    seq, _payload = read_mysql_packet(conn)
                except EOFError:
                    return
                if conn_idx == 0:
                    conn.sendall(mysql_packet(seq + 1, mysql_err_packet(1045, "28000", "Access denied for user")))
                    return
                conn.sendall(mysql_packet(seq + 1, mysql_ok_packet()))
                while True:
                    try:
                        cmd_seq, cmd_payload = read_mysql_packet(conn)
                    except EOFError:
                        break
                    if not cmd_payload or cmd_payload[0] == 0x01:
                        break
                    if cmd_payload[0] == 0x16:
                        prep_ok = b"\x00" + struct.pack("<IHHBH", 1, 0, 0, 0, 0)
                        conn.sendall(mysql_packet(cmd_seq + 1, prep_ok))
                    else:
                        conn.sendall(mysql_packet(cmd_seq + 1, mysql_ok_packet()))

        def _server() -> None:
            idx = 0
            while not stop_event.is_set():
                try:
                    conn, _ = srv.accept()
                except TimeoutError:
                    continue
                except OSError:
                    break
                t = threading.Thread(target=_handle_conn, args=(conn, idx), daemon=True)
                t.start()
                idx += 1

        srv_thread = threading.Thread(target=_server, daemon=True)
        srv_thread.start()

        cfg = MySQLConfig(
            dsn=f"mysql://iam_user@127.0.0.1:{port}/appdb?ssl_mode=disable",
            token_provider=provider,
        )
        try:
            if mode == "sync":
                broker = RecordingBroker()
                drv = SyncMySQLDriver(cfg, broker=broker)
                try:
                    assert drv.execute("DO 1") == 0
                    assert broker.events == ["acquire", "release", "acquire"]
                finally:
                    drv.close()
                assert broker.events == ["acquire", "release", "acquire", "release"]
            else:
                async_broker = AsyncRecordingBroker()
                async_drv = AsyncMySQLDriver(cfg, broker=async_broker)
                try:
                    assert await async_drv.execute("DO 1") == 0
                    assert async_broker.events == ["acquire", "release", "acquire"]
                finally:
                    await async_drv.close()
                assert async_broker.events == ["acquire", "release", "acquire", "release"]
        finally:
            stop_event.set()
            srv_thread.join(timeout=2.0)


class _SyncDirectCallFakeMySQLClient:
    """Sync MySQL client double implementing all stub-declared members called by `SyncMySQLDriver`."""

    def __init__(self, *, cache_len: int = 7, connection_id: int | None = 41) -> None:
        self.in_transaction: bool = False
        self.is_closed: bool = False
        self.connection_id: int | None = connection_id
        self._cache_len = cache_len
        self.events: list[str] = []

    def statement_cache_len(self) -> int:
        return self._cache_len

    def release_lease(self) -> None:
        self.events.append("release_lease")

    def close(self) -> None:
        self.events.append("close")
        self.is_closed = True

    def cancel(self) -> bool:
        self.events.append("cancel")
        return True

    def cancel_query(self, connection_id: int) -> bool:
        self.events.append(f"cancel_query:{connection_id}")
        return True

    def execute_script(self, sql: str) -> int:
        self.events.append(f"execute_script:{sql}")
        return 3


class _AsyncDirectCallFakeMySQLClient:
    """Async MySQL client double implementing all stub-declared members called by `AsyncMySQLDriver`."""

    def __init__(self, *, cache_len: int = 9, connection_id: int | None = 84) -> None:
        self.in_transaction: bool = False
        self.is_closed: bool = False
        self.connection_id: int | None = connection_id
        self._cache_len = cache_len
        self.events: list[str] = []

    def statement_cache_len(self) -> int:
        return self._cache_len

    def release_lease(self) -> None:
        self.events.append("release_lease")

    async def close(self) -> None:
        self.events.append("close")
        self.is_closed = True

    async def cancel(self) -> bool:
        self.events.append("cancel")
        return True

    async def cancel_query(self, connection_id: int) -> bool:
        self.events.append(f"cancel_query:{connection_id}")
        return True

    async def execute_script(self, sql: str) -> int:
        self.events.append(f"execute_script:{sql}")
        return 4


def test_mysql_driver_base_mro_slots_and_kwargs_merge() -> None:
    """Verify sync and async MySQL drivers build from kwargs and merge config overrides."""
    sync_from_kwargs = SyncMySQLDriver(host="db.internal", port=3307, user="app", database="orders")
    async_from_kwargs = AsyncMySQLDriver(host="db.internal", port=3307, user="app", database="orders")
    for drv in (sync_from_kwargs, async_from_kwargs):
        assert drv.dialect == "mysql"
        assert drv.config.host == "db.internal"
        assert drv.config.port == 3307
        assert drv.config.user == "app"
        assert drv.config.database == "orders"

    base_cfg = MySQLConfig(host="primary.internal", port=3306, user="reader", database="appdb")
    merged_sync = SyncMySQLDriver(base_cfg, port=3308, database="analytics")
    merged_async = AsyncMySQLDriver(base_cfg, port=3308, database="analytics")
    for drv in (merged_sync, merged_async):
        assert drv.config.host == "primary.internal"
        assert drv.config.port == 3308
        assert drv.config.user == "reader"
        assert drv.config.database == "analytics"


def test_mysql_driver_base_azure_token_provider_default_scope() -> None:
    """Verify both MySQL drivers apply `AZURE_MYSQL_SCOPE` to an unscoped `AzureEntraTokenProvider`."""
    provider = AzureEntraTokenProvider(
        tenant_id="contoso.onmicrosoft.com",
        client_id="mysql-client",
        client_secret="test-secret-placeholder",
        fetcher=lambda scope: {"access_token": f"token-{scope}", "expires_in": 600},
        clock=lambda: 1000.0,
    )
    assert provider.scope is None

    sync_drv = SyncMySQLDriver(host="127.0.0.1", token_provider=provider)
    async_drv = AsyncMySQLDriver(host="127.0.0.1", token_provider=provider)
    assert isinstance(sync_drv.config.token_provider, AzureEntraTokenProvider)
    assert isinstance(async_drv.config.token_provider, AzureEntraTokenProvider)
    assert sync_drv.config.token_provider.scope == AZURE_MYSQL_SCOPE
    assert async_drv.config.token_provider.scope == AZURE_MYSQL_SCOPE


async def test_mysql_driver_statement_cache_len_and_direct_client_calls() -> None:
    """Verify `statement_cache_len`, `cancel_query`, and `execute_script` call typed native client members directly."""
    empty_sync = SyncMySQLDriver()
    empty_async = AsyncMySQLDriver()
    assert empty_sync.statement_cache_len() == 0
    assert empty_async.statement_cache_len() == 0
    assert empty_sync.in_transaction is False
    assert empty_async.in_transaction is False
    assert empty_sync.connection_id is None
    assert empty_async.connection_id is None

    sync_fake = _SyncDirectCallFakeMySQLClient(cache_len=11, connection_id=55)
    sync_drv = SyncMySQLDriver(client=cast("SyncMySQLClient", sync_fake))
    assert sync_drv.statement_cache_len() == 11
    assert sync_drv.connection_id == 55
    assert sync_drv.cancel_query(55) is True
    assert sync_drv.cancel_query() is True
    assert sync_drv.execute_script("SELECT 1; SELECT 2") == 3
    assert sync_fake.events == ["cancel_query:55", "cancel", "execute_script:SELECT 1; SELECT 2"]

    async_fake = _AsyncDirectCallFakeMySQLClient(cache_len=13, connection_id=66)
    async_drv = AsyncMySQLDriver(client=cast("AsyncMySQLClient", async_fake))
    assert async_drv.statement_cache_len() == 13
    assert async_drv.connection_id == 66
    assert await async_drv.cancel_query(66) is True
    assert await async_drv.cancel_query() is True
    assert await async_drv.execute_script("SELECT 1; SELECT 2") == 4
    assert async_fake.events == ["cancel_query:66", "cancel", "execute_script:SELECT 1; SELECT 2"]


async def test_mysql_driver_close_releases_lease_then_closes_directly() -> None:
    """Verify `close()` invokes `release_lease()` then `close()` once each directly when a broker is attached."""
    sync_fake = _SyncDirectCallFakeMySQLClient()
    sync_drv = SyncMySQLDriver(client=cast("SyncMySQLClient", sync_fake), broker=RecordingBroker())
    sync_drv.close()
    sync_drv.close()
    assert sync_fake.events == ["release_lease", "close"]
    assert sync_drv.closed is True

    async_fake = _AsyncDirectCallFakeMySQLClient()
    async_drv = AsyncMySQLDriver(client=cast("AsyncMySQLClient", async_fake), broker=AsyncRecordingBroker())
    await async_drv.close()
    await async_drv.close()
    assert async_fake.events == ["release_lease", "close"]
    assert async_drv.closed is True


async def test_mysql_driver_cleanup_surfaces_normal_close_errors_and_preserves_primary_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Surface close errors on normal teardown while suppressing secondary close failures inside error cleanup."""

    class _FailingSyncCloseClient(_SyncDirectCallFakeMySQLClient):
        def close(self) -> None:
            self.events.append("close")
            msg = "sync close failed"
            raise RuntimeError(msg)

    class _FailingAsyncCloseClient(_AsyncDirectCallFakeMySQLClient):
        async def close(self) -> None:
            self.events.append("close")
            msg = "async close failed"
            raise RuntimeError(msg)

    sync_close_fake = _FailingSyncCloseClient()
    sync_close_drv = SyncMySQLDriver(client=cast("SyncMySQLClient", sync_close_fake))
    with pytest.raises(RuntimeError, match="sync close failed"):
        sync_close_drv.close()

    async_close_fake = _FailingAsyncCloseClient()
    async_close_drv = AsyncMySQLDriver(client=cast("AsyncMySQLClient", async_close_fake))
    with pytest.raises(RuntimeError, match="async close failed"):
        await async_close_drv.close()

    sync_lease_fake = _FailingSyncCloseClient()
    async_lease_fake = _FailingAsyncCloseClient()

    class _FakeNativeMod:
        @staticmethod
        def SyncMySQLClient(**kwargs: Any) -> _FailingSyncCloseClient:
            _ = kwargs
            return sync_lease_fake

        @staticmethod
        def AsyncMySQLClient(**kwargs: Any) -> _FailingAsyncCloseClient:
            _ = kwargs
            return async_lease_fake

    monkeypatch.setattr(MySQLCore, "require_native_module", staticmethod(lambda: _FakeNativeMod))

    def _fail_sync_lease(self: Any, client: Any, timeout_ms: int | None = None) -> bool:
        _ = (self, client, timeout_ms)
        msg = "sync lease exhausted"
        raise PoolExhaustedError(msg)

    async def _fail_async_lease(self: Any, client: Any, timeout_ms: int | None = None) -> bool:
        _ = (self, client, timeout_ms)
        msg = "async lease exhausted"
        raise PoolExhaustedError(msg)

    monkeypatch.setattr(SyncMySQLDriver, "_attach_checkout_lease", _fail_sync_lease)
    monkeypatch.setattr(AsyncMySQLDriver, "_attach_checkout_lease_async", _fail_async_lease)

    sync_lease_drv = SyncMySQLDriver(broker=RecordingBroker())
    with pytest.raises(PoolExhaustedError, match="sync lease exhausted"):
        sync_lease_drv.connect()
    assert sync_lease_fake.events == ["close"]

    async_lease_drv = AsyncMySQLDriver(broker=AsyncRecordingBroker())
    with pytest.raises(PoolExhaustedError, match="async lease exhausted"):
        await async_lease_drv.connect()
    assert async_lease_fake.events == ["close"]


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("scenario", PIPELINE_EXIT_SCENARIOS)
async def test_mysql_pipeline_exit_contract(
    mysql_server: MySQLWireTestServer,
    mode: Literal["sync", "async"],
    scenario: PipelineExitScenario,
) -> None:
    """MySQL pipelines honor flush, commit, discard, and caller transaction ownership."""
    sql = PipelineSql(
        create="CREATE TABLE pipeline_exit (id INT PRIMARY KEY, label VARCHAR(64) NOT NULL)",
        insert="INSERT INTO pipeline_exit (id, label) VALUES (%s, %s)",
        select="SELECT id, label FROM pipeline_exit ORDER BY id",
    )
    config = MySQLConfig.from_url(mysql_server.dsn)
    if mode == "sync":
        driver = SyncMySQLDriver(config)
        try:
            run_sync_pipeline_exit(driver, scenario, sql)
        finally:
            driver.close()
        return
    async_driver = AsyncMySQLDriver(config)
    try:
        await run_async_pipeline_exit(async_driver, scenario, sql)
    finally:
        await async_driver.close()


async def test_mysql_auth_refresh_releases_lease_once_and_get_client_sync_no_coro_leak(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Auth refresh releases broker lease exactly once, and `_get_client_sync` never drops unawaited close coroutines."""
    sync_lease_releases: list[str] = []
    async_lease_releases: list[str] = []
    async_closed_clients: list[str] = []

    class _RotatingProvider:
        def __init__(self) -> None:
            self.seq = 0

        def resolve_sync(self, *, force_refresh: bool = False) -> str:
            if force_refresh or self.seq == 0:
                self.seq += 1
            return f"tok-{self.seq}"

        async def resolve_async(self, *, force_refresh: bool = False) -> str:
            return self.resolve_sync(force_refresh=force_refresh)

        def invalidate(self) -> None:
            self.seq += 1

    class _FakeSyncClient:
        def __init__(self, label: str) -> None:
            self.label = label
            self.in_transaction = False
            self.is_closed = False

        def release_lease(self) -> None:
            sync_lease_releases.append(self.label)

        def close(self) -> None:
            self.is_closed = True

    class _FakeAsyncClient:
        def __init__(self, label: str) -> None:
            self.label = label
            self.in_transaction = False
            self.is_closed = False

        def release_lease(self) -> None:
            async_lease_releases.append(self.label)

        async def close(self) -> None:
            self.is_closed = True
            async_closed_clients.append(self.label)

    sync_idx = 0
    async_idx = 0

    class _FakeMod:
        @staticmethod
        def SyncMySQLClient(**kwargs: Any) -> _FakeSyncClient:
            nonlocal sync_idx
            _ = kwargs
            sync_idx += 1
            return _FakeSyncClient(f"sync-{sync_idx}")

        @staticmethod
        def AsyncMySQLClient(**kwargs: Any) -> _FakeAsyncClient:
            nonlocal async_idx
            _ = kwargs
            async_idx += 1
            return _FakeAsyncClient(f"async-{async_idx}")

    monkeypatch.setattr(MySQLCore, "require_native_module", staticmethod(lambda: _FakeMod))
    monkeypatch.setattr(SyncMySQLDriver, "_attach_checkout_lease", lambda self, client, timeout_ms=None: True)
    monkeypatch.setattr(
        AsyncMySQLDriver,
        "_attach_checkout_lease",
        lambda self, client, timeout_ms=None: True,
    )

    async def _attach_async(self: Any, client: Any, timeout_ms: int | None = None) -> bool:
        _ = (self, client, timeout_ms)
        return True

    monkeypatch.setattr(AsyncMySQLDriver, "_attach_checkout_lease_async", _attach_async)

    sync_drv = SyncMySQLDriver(MySQLConfig(token_provider=_RotatingProvider()), broker=RecordingBroker())
    sync_drv.connect()
    sync_drv._refresh_client_after_auth_error()
    assert sync_lease_releases == ["sync-1"]
    sync_drv.close()

    async_drv = AsyncMySQLDriver(MySQLConfig(token_provider=_RotatingProvider()), broker=AsyncRecordingBroker())
    await async_drv.connect()
    await async_drv._refresh_client_after_auth_error()
    assert async_lease_releases == ["async-1"]
    assert async_closed_clients == ["async-1"]

    rotated_client = async_drv._get_client_sync(force_refresh=True)
    assert rotated_client is not None
    await async_drv.close()
    assert "async-2" in async_closed_clients
    assert "async-3" in async_closed_clients


def test_async_mysql_get_client_sync_rejects_rotation_without_event_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sync IAM rotation on an active AsyncMySQLDriver without a running loop raises OperationalError cleanly."""
    close_called = False

    class _RotatingProvider:
        def __init__(self) -> None:
            self.seq = 0

        def resolve_sync(self, *, force_refresh: bool = False) -> str:
            if force_refresh or self.seq == 0:
                self.seq += 1
            return f"tok-{self.seq}"

    class _FakeAsyncClient:
        in_transaction = False
        is_closed = False

        async def close(self) -> None:
            nonlocal close_called
            close_called = True

    class _FakeMod:
        @staticmethod
        def AsyncMySQLClient(**kwargs: Any) -> _FakeAsyncClient:
            _ = kwargs
            return _FakeAsyncClient()

    monkeypatch.setattr(MySQLCore, "require_native_module", staticmethod(lambda: _FakeMod))
    drv = AsyncMySQLDriver(MySQLConfig(token_provider=_RotatingProvider()))
    first = drv._get_client_sync()
    assert first is not None
    with pytest.raises(OperationalError, match="without a running event loop"):
        drv._get_client_sync(force_refresh=True)
    assert close_called is False
    assert drv._client is first
