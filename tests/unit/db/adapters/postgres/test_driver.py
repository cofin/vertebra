"""Unit and loopback tests for PostgreSQL sync/async drivers, facades, and timezones."""

import asyncio
import contextvars
import gc
import inspect
import socket
import struct
import sys
import tempfile
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, TypedDict
from unittest.mock import AsyncMock, MagicMock, Mock

import msgspec
import pytest

from tests._support import settle
from tests._support.broker import AsyncRecordingBroker
from tests.unit.db.adapters.postgres._doubles.ports import (
    FakeAsyncPostgresClient,
    FakeAsyncPostgresCursor,
    FakeAsyncPostgresPool,
    FakePostgresCluster,
    FakeSyncPostgresClient,
    FakeSyncPostgresCursor,
    FakeSyncPostgresPool,
)
from tests.unit.db.adapters.postgres._doubles.wire import (
    auth_ok_and_ready,
    data_row_text,
    error_response,
    frame,
    read_startup,
    read_startup_map,
    read_until_sync_or_query,
    row_desc,
)
from vertebra._vertebra import (
    ConnectionFailure,
    DatabaseError,
    DataError,
    GoogleCloudAuthError,
    InterfaceError,
    LeaseBroker,
    RawJsonResponse,
    RawMsgPackResponse,
)
from vertebra.db import (
    ArrowCursor,
    AsyncAlloyDBDialer,
    AsyncCloudSQLDialer,
    DatabaseRegistry,
    OperationalError,
    SyncAlloyDBDialer,
    SyncCloudSQLDialer,
)
from vertebra.db.adapters.mysql import (
    AsyncMySQLDriver,
    MySQLConfig,
    SyncMySQLDriver,
)
from vertebra.db.adapters.postgres import (
    PGCOPY_BINARY_SIGNATURE,
    AsyncPostgreSQLDriver,
    PostgreSQLConfig,
    PostgreSQLCore,
    SyncPostgreSQLDriver,
)
from vertebra.db.adapters.postgres._native import (
    AsyncPostgresClient,
    SyncPostgresClient,
)
from vertebra.db.adapters.postgres.options import build_native_client_options
from vertebra.db.adapters.postgres.pipeline import _project_public_row
from vertebra.db.adapters.postgres.types import (
    PgTemporal,
    PostgresPipelineOperation,
    PostgresQueryResult,
)
from vertebra.db.adapters.redis import RedisConfig, SyncRedisDriver
from vertebra.db.adapters.valkey import SyncValkeyDriver, ValkeyConfig
from vertebra.db.arrow import read_arrow_shm, write_arrow_shm
from vertebra.db.rls import AsyncTenantConnectionScope, SyncTenantConnectionScope, TenantScopeConfig
from vertebra.typing import (
    ImproperConfigurationError,
    MissingDependencyError,
    reset_dependency_cache,
)


async def test_async_postgres_pool_transaction_and_affected_rows() -> None:
    """Async PostgreSQL transactions own the acquired connection and report command status counts."""
    cluster = FakePostgresCluster()
    pool = FakeAsyncPostgresPool(cluster)
    driver = AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool)
    try:
        assert await driver.execute("CREATE TABLE affected_rows (value INTEGER)") == 0
        async with driver.transaction():
            assert await driver.execute("INSERT INTO affected_rows VALUES ($1)", (1,)) == 1
            assert await driver.execute_many("INSERT INTO affected_rows VALUES ($1)", [(2,), (3,)]) == 2
        assert await driver.execute("UPDATE affected_rows SET value = value + 1 WHERE value >= $1", (0,)) == 3
        assert await driver.execute("DELETE FROM affected_rows WHERE value >= $1", (99,)) == 0
        assert await driver.execute_tuples("SELECT value FROM affected_rows ORDER BY value") == [(2,), (3,), (4,)]
        assert len(pool.active) == 0
        assert len(pool.idle) >= 1
    finally:
        await driver.close()


async def test_async_postgres_pool_rollback_and_cancel_release_connection() -> None:
    """Aborted and cancelled transactions discard writes before releasing their connection."""
    cluster = FakePostgresCluster()
    pool = FakeAsyncPostgresPool(cluster)
    driver = AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool)
    try:
        await driver.execute("CREATE TABLE affected_rows (value INTEGER)")
        with pytest.raises(ValueError, match="abort"):
            async with driver.transaction():
                await driver.execute("INSERT INTO affected_rows VALUES ($1)", (1,))
                raise ValueError("abort")
        assert await driver.select_value("SELECT COUNT(*) FROM affected_rows") == 0
        inserted = asyncio.Event()

        async def insert_until_cancelled() -> None:
            async with driver.transaction():
                await driver.execute("INSERT INTO affected_rows VALUES ($1)", (2,))
                inserted.set()
                await asyncio.Event().wait()

        task = asyncio.create_task(insert_until_cancelled())
        await inserted.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await driver.select_value("SELECT COUNT(*) FROM affected_rows") == 0
        assert len(pool.active) == 0
        async with driver.transaction():
            await driver.execute("INSERT INTO affected_rows VALUES ($1)", (3,))
        assert await driver.execute_tuples("SELECT value FROM affected_rows") == [(3,)]
    finally:
        await driver.close()


async def test_async_postgres_pool_failed_begin_evicts_connection() -> None:
    """A failed transaction start evicts the leased client and permits a retry."""
    cluster = FakePostgresCluster()
    pool = FakeAsyncPostgresPool(cluster)
    fail_once = True

    class _FailingBeginPool(FakeAsyncPostgresPool):
        async def acquire(self) -> Any:
            client = await super().acquire()
            nonlocal fail_once
            if fail_once:
                fail_once = False
                orig_begin = client.begin

                async def broken_begin() -> None:
                    raise RuntimeError("begin failed")

                client.__dict__["begin"] = broken_begin
                _ = orig_begin
            return client

    wrapped_pool = _FailingBeginPool(cluster)
    driver = AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=wrapped_pool)
    try:
        with pytest.raises(RuntimeError, match="begin failed"):
            await driver.begin()
        assert len(wrapped_pool.active) == 0
        assert len(wrapped_pool.evicted) == 1
        async with driver.transaction():
            assert await driver.select_value("SELECT 1") == 1
    finally:
        _ = pool
        await driver.close()


def _build_test_pgcopy_payload(
    rows: Sequence[Sequence[bytes | None]],
    flags: int = 0,
    ext_bytes: bytes = b"",
) -> bytes:
    """Build a valid PostgreSQL binary COPY stream payload for test validation."""
    buf = bytearray(PGCOPY_BINARY_SIGNATURE)
    buf.extend(struct.pack(">II", flags, len(ext_bytes)))
    buf.extend(ext_bytes)
    for row in rows:
        buf.extend(struct.pack(">h", len(row)))
        for field in row:
            if field is None:
                buf.extend(struct.pack(">i", -1))
            else:
                buf.extend(struct.pack(">i", len(field)))
                buf.extend(field)
    buf.extend(struct.pack(">h", -1))
    return bytes(buf)


def test_sync_postgres_driver_pool_gucs_and_prepared_statements() -> None:
    """Verify worker pool budget calculation and sync driver pool execution."""
    budget = PostgreSQLConfig.compute_worker_pool_budget(
        100,
        replica_count=3,
        workers_per_replica=3,
        reserved_admin_connections=10,
    )
    assert budget == 10

    bad_kwargs: dict[str, Any] = {"reserved_super_connections": 10}
    with pytest.raises(TypeError):
        PostgreSQLConfig.compute_worker_pool_budget(
            100,
            replica_count=3,
            workers_per_replica=3,
            **bad_kwargs,
        )

    cfg = PostgreSQLConfig(
        dsn="postgresql://user:pass@127.0.0.1:5432/appdb",
        statement_timeout_ms=5000,
        idle_in_transaction_session_timeout_ms=10000,
        session_gucs={"work_mem": "64MB"},
    )
    gucs = cfg.build_session_gucs()
    assert gucs["statement_timeout"] == "5000"
    assert gucs["idle_in_transaction_session_timeout"] == "10000"
    assert gucs["work_mem"] == "64MB"
    assert gucs["application_name"] == "vertebra"
    assert cfg.effective_statement_cache_size == 256

    cluster = FakePostgresCluster()
    cluster._conn.execute("CREATE TABLE items (id INTEGER, name TEXT)")
    cluster._conn.execute("INSERT INTO items (id, name) VALUES (1, 'alpha'), (2, 'beta')")
    pool = FakeSyncPostgresPool(cluster)
    driver = SyncPostgreSQLDriver(cfg, pool=pool)
    rows, desc = driver.execute_with_description("SELECT id, name FROM items WHERE id > $1", (0,))
    assert rows == [(1, "alpha"), (2, "beta")]
    assert desc == ("id", "name")

    driver.begin()
    driver.execute("INSERT INTO items (id, name) VALUES ($1, $2)", (3, "gamma"))
    driver.commit()
    driver.begin()
    driver.execute("INSERT INTO items (id, name) VALUES ($1, $2)", (4, "rolled"))
    driver.rollback()
    assert driver.execute_tuples("SELECT id FROM items ORDER BY id") == [(1,), (2,), (3,)]
    driver.close()
    assert pool.closed is True
    assert driver.closed is True


async def test_postgres_sync_and_async_guards_name_native_postgres_extra(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sync and async PostgreSQL drivers require vertebra.db.adapters.postgres._native and name vertebra-core[postgres]."""
    cfg = PostgreSQLConfig(dsn="postgresql://unreachable-host:5432/db")
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.postgres._native", None)
    reset_dependency_cache("vertebra.db.adapters.postgres._native")

    sync_driver = SyncPostgreSQLDriver(cfg)
    with pytest.raises(MissingDependencyError) as sync_exc:
        sync_driver.execute_tuples("SELECT 1")
    assert sync_exc.value.package == "vertebra-core[postgres]"
    assert sync_exc.value.install_package == "vertebra-core[postgres]"

    async_driver = AsyncPostgreSQLDriver(cfg)
    with pytest.raises(MissingDependencyError) as async_exc:
        await async_driver.execute_tuples("SELECT 1")
    assert async_exc.value.package == "vertebra-core[postgres]"
    assert async_exc.value.install_package == "vertebra-core[postgres]"


def test_pgcopy_binary_parser_success_and_error_handling() -> None:
    """Verify parsing valid and malformed PGCOPY binary stream framing."""
    valid_rows: list[list[bytes | None]] = [
        [b"first", None],
        [b"second", b"val2"],
    ]
    payload = _build_test_pgcopy_payload(valid_rows)
    parsed = SyncPostgreSQLDriver.parse_pgcopy_binary_rows(payload)
    assert parsed == [(b"first", None), (b"second", b"val2")]

    empty_payload = _build_test_pgcopy_payload([])
    assert SyncPostgreSQLDriver.parse_pgcopy_binary_rows(empty_payload) == []

    with pytest.raises(ValueError, match="Invalid PGCOPY binary signature"):
        SyncPostgreSQLDriver.parse_pgcopy_binary_rows(b"BAD_SIGNATURE_EXTRA")

    with pytest.raises(ValueError, match="Truncated PGCOPY header"):
        SyncPostgreSQLDriver.parse_pgcopy_binary_rows(PGCOPY_BINARY_SIGNATURE + b"\x00\x00")

    with pytest.raises(ValueError, match="Unexpected EOF before PGCOPY trailer"):
        bad_trailer = _build_test_pgcopy_payload([[b"v"]]).rstrip(b"\xff\xff")
        SyncPostgreSQLDriver.parse_pgcopy_binary_rows(bad_trailer)


async def test_async_postgres_driver_and_arrow_copy_streaming() -> None:
    """Verify AsyncPostgreSQLDriver and stream_arrow_batches chunking."""
    cluster = FakePostgresCluster()
    cluster._conn.execute("CREATE TABLE tbl (id INTEGER, name TEXT)")
    cluster._conn.execute("INSERT INTO tbl (id, name) VALUES (1, 'x'), (2, 'y')")
    cluster._conn.execute("CREATE TABLE kv (k TEXT, v TEXT)")
    cluster._conn.execute("INSERT INTO kv (k, v) VALUES ('key1', 'val1'), ('key2', 'val2'), ('key3', 'val3')")
    pool = FakeAsyncPostgresPool(cluster)
    async_driver = AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool)

    tuples = await async_driver.execute_tuples("SELECT id, name FROM tbl ORDER BY id")
    assert tuples == [(1, "x"), (2, "y")]

    batches = [
        batch
        async for batch in async_driver.stream_arrow_batches(
            "SELECT k, v FROM kv ORDER BY k",
            batch_size=2,
        )
    ]
    assert len(batches) == 2
    assert len(batches[0]) == 2
    assert len(batches[1]) == 1

    await async_driver.begin()
    await async_driver.commit()
    await async_driver.begin()
    await async_driver.rollback()
    await async_driver.close()
    assert pool.closed is True
    assert async_driver.closed is True


def test_database_registry_attaches_cloudsql_and_alloydb_dialers_to_postgres_drivers() -> None:
    """Verify DatabaseRegistry attaches CloudSQLDialer and AlloyDBDialer to sync and async drivers."""
    registry = DatabaseRegistry()
    registry.register(
        "csql_pg",
        PostgreSQLConfig(
            dsn="postgresql://app@127.0.0.1:5432/db",
            cloud_sql_instance="proj:us-central1:pg1",
            enable_iam_auth=True,
        ),
    )
    registry.register(
        "alloy_pg",
        PostgreSQLConfig(
            dsn="postgresql://app@127.0.0.1:5432/db",
            alloydb_instance_uri="projects/p/locations/l/clusters/c/instances/i",
        ),
    )

    csql_async = registry.get_driver("csql_pg")
    assert isinstance(csql_async, AsyncPostgreSQLDriver)
    assert isinstance(csql_async.dialer, AsyncCloudSQLDialer)

    csql_sync = registry.get_sync_driver("csql_pg")
    assert isinstance(csql_sync, SyncPostgreSQLDriver)
    assert isinstance(csql_sync.dialer, SyncCloudSQLDialer)

    alloy_async = registry.get_driver("alloy_pg")
    assert isinstance(alloy_async, AsyncPostgreSQLDriver)
    assert isinstance(alloy_async.dialer, AsyncAlloyDBDialer)
    assert alloy_async.config.build_session_gucs().get("alloydb.enable_columnar_engine") == "on"

    alloy_sync = registry.get_sync_driver("alloy_pg")
    assert isinstance(alloy_sync, SyncPostgreSQLDriver)
    assert isinstance(alloy_sync.dialer, SyncAlloyDBDialer)
    assert alloy_sync.config.build_session_gucs().get("alloydb.enable_columnar_engine") == "on"


def test_native_sync_lifecycle_and_parameter_copy_isolation() -> None:
    """Verify SyncPostgresClient pure construction, Ready idempotence, parameter copying, and close."""
    accept_count = 0
    terminate_count = 0
    startup_seen: dict[str, str] = {}

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(4)
        port = srv.getsockname()[1]

        def _server() -> None:
            nonlocal accept_count, terminate_count, startup_seen
            conn, _ = srv.accept()
            accept_count += 1
            with conn:
                startup_seen = read_startup_map(conn)
                conn.sendall(auth_ok_and_ready("17.2"))
                rest = conn.recv(16)
                if rest == b"X\x00\x00\x00\x04":
                    terminate_count += 1

        worker = threading.Thread(target=_server, daemon=True)
        worker.start()

        client = SyncPostgresClient(
            user="alice",
            database="appdb",
            host="127.0.0.1",
            port=port,
            sslmode="disable",
        )
        initial_closed = client.closed
        assert initial_closed is True
        assert client.parameters == {}
        assert accept_count == 0
        assert not hasattr(client, "backend_key")
        assert not hasattr(client, "secret_key")

        client.connect()
        connected_closed = client.closed
        assert connected_closed is False
        assert accept_count == 1
        assert startup_seen["user"] == "alice"
        assert startup_seen["database"] == "appdb"
        assert client.parameters["server_version"] == "17.2"
        assert client.parameters["client_encoding"] == "UTF8"

        mutated = client.parameters
        mutated["server_version"] = "0.0"
        assert client.parameters["server_version"] == "17.2"

        client.connect()
        assert accept_count == 1

        client.close()
        assert client.closed is True
        assert client.parameters["server_version"] == "17.2"
        client.close()
        worker.join(timeout=2.0)
        assert terminate_count == 1

        with pytest.raises(InterfaceError):
            client.connect()


def test_native_sync_releases_gil() -> None:
    """Verify SyncPostgresClient.connect releases the GIL so concurrent Python threads make progress."""
    gate = threading.Event()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(2)
        port = srv.getsockname()[1]
        accepted = threading.Event()

        def _server() -> None:
            conn, _ = srv.accept()
            with conn:
                _ = read_startup_map(conn)
                accepted.set()
                gate.wait(timeout=5.0)
                conn.sendall(auth_ok_and_ready("16.4"))
                _ = conn.recv(16)

        srv_thread = threading.Thread(target=_server, daemon=True)
        srv_thread.start()

        client = SyncPostgresClient(
            user="alice",
            database="appdb",
            host="127.0.0.1",
            port=port,
            sslmode="disable",
        )

        def _unblock() -> None:
            assert accepted.wait(timeout=5.0)
            gate.set()

        helper = threading.Thread(target=_unblock, daemon=True)
        helper.start()
        client.connect()
        assert client.closed is False
        client.close()
        helper.join(timeout=2.0)
        srv_thread.join(timeout=2.0)


@pytest.mark.parametrize(
    ("mode", "expected_exc", "expected_sqlstate"),
    [
        ("28P01", DatabaseError, "28P01"),
        ("eof", ConnectionFailure, None),
        ("iam_expired", GoogleCloudAuthError, None),
    ],
)
def test_native_sync_core_exception_identity(
    mode: str,
    expected_exc: type[Exception],
    expected_sqlstate: str | None,
) -> None:
    """Verify SyncPostgresClient maps wire errors and auth failures to exact vertebra._vertebra exceptions."""
    if mode == "iam_expired":
        client = SyncPostgresClient(
            user="iam-user",
            database="appdb",
            host="127.0.0.1",
            sslmode="disable",
            enable_iam_auth=True,
            iam_auth_options={
                "access_token": "tok",
                "expires_at_unix_ms": "1000",
                "scopes": "https://www.googleapis.com/auth/sqlservice.login",
            },
        )
        with pytest.raises(expected_exc) as exc_info:
            client.connect()
        assert getattr(exc_info.value, "sqlstate", None) is None
        assert client.closed is True
        return

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(2)
        port = srv.getsockname()[1]

        def _server() -> None:
            conn, _ = srv.accept()
            with conn:
                _ = read_startup_map(conn)
                if mode == "28P01":
                    conn.sendall(error_response("28P01", "invalid password"))

        worker = threading.Thread(target=_server, daemon=True)
        worker.start()

        client = SyncPostgresClient(
            user="alice",
            database="appdb",
            host="127.0.0.1",
            port=port,
            sslmode="disable",
        )
        with pytest.raises(expected_exc) as exc_info:
            client.connect()
        assert getattr(exc_info.value, "sqlstate", None) == expected_sqlstate
        assert client.closed is True
        worker.join(timeout=2.0)


async def test_native_async_lifecycle_and_concurrent_progress() -> None:
    """Verify 8 concurrent AsyncPostgresClient connects allow background event-loop progress and reject overlap."""
    gate = asyncio.Event()
    accepted_count = 0
    all_accepted = asyncio.Event()

    async def _handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal accepted_count
        raw_len = await reader.readexactly(4)
        total_len = struct.unpack(">i", raw_len)[0]
        _ = await reader.readexactly(total_len - 4)
        accepted_count += 1
        if accepted_count == 8:
            all_accepted.set()
        await gate.wait()
        writer.write(auth_ok_and_ready(f"17.{accepted_count}"))
        await writer.drain()
        _ = await reader.read(16)
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(_handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    ticks = 0

    async def _ticker() -> None:
        nonlocal ticks
        while not gate.is_set():
            ticks += 1
            await asyncio.sleep(0)

    async with server:
        clients = [
            AsyncPostgresClient(
                user=f"u{idx}",
                database="appdb",
                host="127.0.0.1",
                port=port,
                sslmode="disable",
            )
            for idx in range(8)
        ]

        async def _connect_client(c: AsyncPostgresClient) -> None:
            await c.connect()

        ticker_task = asyncio.create_task(_ticker())
        connect_tasks = [asyncio.create_task(_connect_client(c)) for c in clients]
        await asyncio.wait_for(all_accepted.wait(), timeout=5.0)

        with pytest.raises(InterfaceError):
            await clients[0].connect()

        await asyncio.sleep(0)
        gate.set()
        await asyncio.gather(*connect_tasks)
        await ticker_task

        assert ticks > 0
        assert all(not c.closed for c in clients)
        assert all(c.parameters.get("client_encoding") == "UTF8" for c in clients)
        await asyncio.gather(*(c.close() for c in clients))
        assert all(c.closed for c in clients)


async def test_native_async_ready_noop_cancel_and_callback_setup_failure() -> None:
    """Verify cancelling an already-Ready connect preserves the session and callback setup failure aborts the worker."""
    eof_observed = asyncio.Event()

    async def _handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        raw_len = await reader.readexactly(4)
        total_len = struct.unpack(">i", raw_len)[0]
        _ = await reader.readexactly(total_len - 4)
        writer.write(auth_ok_and_ready("17.2"))
        await writer.drain()
        data = await reader.read(16)
        if not data or data == b"X\x00\x00\x00\x04":
            eof_observed.set()
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(_handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async with server:
        client = AsyncPostgresClient(
            user="alice",
            database="appdb",
            host="127.0.0.1",
            port=port,
            sslmode="disable",
        )
        await client.connect()
        connected_closed = client.closed
        assert connected_closed is False

        async def _connect_ready() -> None:
            await client.connect()

        noop_task = asyncio.create_task(_connect_ready())
        noop_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await noop_task
        after_cancel_closed = client.closed
        assert after_cancel_closed is False
        assert not eof_observed.is_set()

        await client.close()
        assert client.closed is True
        await asyncio.wait_for(eof_observed.wait(), timeout=2.0)

        client_fail = AsyncPostgresClient(
            user="alice",
            database="appdb",
            host="127.0.0.1",
            port=port,
            sslmode="disable",
        )

        class _RejectingDrainerLoop(asyncio.SelectorEventLoop):
            def __setattr__(self, name: str, value: object) -> None:
                if name == "_vertebra_postgres_completion_drainer":
                    msg = "cb-fail"
                    raise RuntimeError(msg)
                super().__setattr__(name, value)

        async def _attempt_fail_connect() -> None:
            with pytest.raises(RuntimeError, match="cb-fail"):
                client_fail.connect()

        def _run_on_rejecting_loop() -> None:
            bad_loop = _RejectingDrainerLoop()
            try:
                bad_loop.run_until_complete(_attempt_fail_connect())
            finally:
                bad_loop.close()

        await asyncio.to_thread(_run_on_rejecting_loop)

        assert client_fail.closed is True
        with pytest.raises(InterfaceError, match="closed"):
            await client_fail.connect()


async def test_native_async_cancel_inflight_and_queued_completion_race() -> None:
    """Verify in-flight cancellation and queued-completion cancellation race both leave client closed and close socket."""
    accepted_inflight = asyncio.Event()
    eof_inflight = asyncio.Event()
    hold_inflight = asyncio.Event()

    async def _inflight_server(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        raw_len = await reader.readexactly(4)
        total_len = struct.unpack(">i", raw_len)[0]
        _ = await reader.readexactly(total_len - 4)
        accepted_inflight.set()
        try:
            await hold_inflight.wait()
        finally:
            _ = await reader.read(16)
            eof_inflight.set()
            writer.close()

    srv1 = await asyncio.start_server(_inflight_server, "127.0.0.1", 0)
    port1 = srv1.sockets[0].getsockname()[1]

    async def _connect_coro(c: AsyncPostgresClient) -> None:
        await c.connect()

    async with srv1:
        c1 = AsyncPostgresClient(
            user="alice",
            database="appdb",
            host="127.0.0.1",
            port=port1,
            sslmode="disable",
        )
        t1 = asyncio.create_task(_connect_coro(c1))
        await asyncio.wait_for(accepted_inflight.wait(), timeout=5.0)
        t1.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t1
        hold_inflight.set()
        await asyncio.wait_for(eof_inflight.wait(), timeout=2.0)
        assert c1.closed is True

    eof_queued = asyncio.Event()

    async def _queued_server(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        raw_len = await reader.readexactly(4)
        total_len = struct.unpack(">i", raw_len)[0]
        _ = await reader.readexactly(total_len - 4)
        writer.write(auth_ok_and_ready("17.2"))
        await writer.drain()
        _ = await reader.read(16)
        eof_queued.set()
        writer.close()

    srv2 = await asyncio.start_server(_queued_server, "127.0.0.1", 0)
    port2 = srv2.sockets[0].getsockname()[1]

    async with srv2:
        loop = asyncio.get_running_loop()
        saved_drainer = getattr(loop, "_vertebra_postgres_completion_drainer", None)
        if saved_drainer is not None:
            delattr(loop, "_vertebra_postgres_completion_drainer")

        orig_add_reader = loop.add_reader
        orig_call_soon_ts = loop.call_soon_threadsafe
        held_callbacks: list[Callable[[], object]] = []
        queued_event = threading.Event()

        def _reject_drainer_reader(fd: Any, callback: Callable[..., Any], *args: Any) -> Any:
            if type(callback).__name__ in ("_DbCompletionDrainer", "_CompletionDrainer"):
                raise NotImplementedError
            return orig_add_reader(fd, callback, *args)

        def _hold_drainer_wakeup(callback: Callable[..., Any], *args: Any) -> Any:
            if type(callback).__name__ in ("_DbCompletionDrainer", "_CompletionDrainer"):
                held_callbacks.append(lambda: callback(*args))
                queued_event.set()
                return None
            return orig_call_soon_ts(callback, *args)

        object.__setattr__(loop, "add_reader", _reject_drainer_reader)
        object.__setattr__(loop, "call_soon_threadsafe", _hold_drainer_wakeup)
        try:
            c2 = AsyncPostgresClient(
                user="alice",
                database="appdb",
                host="127.0.0.1",
                port=port2,
                sslmode="disable",
            )
            t2 = asyncio.create_task(_connect_coro(c2))
            await asyncio.to_thread(queued_event.wait, 5.0)
            assert queued_event.is_set()
            assert c2.closed is True

            t2.cancel()
            for cb in held_callbacks:
                cb()
            with pytest.raises(asyncio.CancelledError):
                await t2
            await asyncio.wait_for(eof_queued.wait(), timeout=2.0)
            assert c2.closed is True
        finally:
            object.__setattr__(loop, "add_reader", orig_add_reader)
            object.__setattr__(loop, "call_soon_threadsafe", orig_call_soon_ts)
            if hasattr(loop, "_vertebra_postgres_completion_drainer"):
                delattr(loop, "_vertebra_postgres_completion_drainer")
            if saved_drainer is not None:
                object.__setattr__(loop, "_vertebra_postgres_completion_drainer", saved_drainer)


@pytest.mark.parametrize("client_cls", [SyncPostgresClient, AsyncPostgresClient])
def test_native_constructor_signature_parity(client_cls: type[Any]) -> None:
    """Verify SyncPostgresClient and AsyncPostgresClient expose identical keyword-only signatures."""
    sig = inspect.signature(client_cls)
    expected: list[tuple[str, Any]] = [
        ("user", inspect.Parameter.empty),
        ("database", inspect.Parameter.empty),
        ("host", "localhost"),
        ("port", 5432),
        ("password", None),
        ("unix_socket", None),
        ("sslmode", "verify-full"),
        ("tls_profile", "compatible"),
        ("ca_pem", None),
        ("client_cert_pem", None),
        ("client_key_pem", None),
        ("server_name", None),
        ("channel_binding", "prefer"),
        ("connect_timeout", 10.0),
        ("application_name", "vertebra"),
        ("session_gucs", None),
        ("keepalives", True),
        ("keepalives_idle", None),
        ("keepalives_interval", None),
        ("keepalives_count", None),
        ("cloud_sql_instance", None),
        ("cloud_sql_ip_type", "PRIVATE"),
        ("alloydb_instance_uri", None),
        ("alloydb_ip_type", "PRIVATE"),
        ("enable_iam_auth", False),
        ("cloud_auth_options", None),
        ("iam_auth_options", None),
    ]
    actual = [(p.name, p.default) for p in sig.parameters.values()]
    assert actual == expected
    assert all(p.kind == inspect.Parameter.KEYWORD_ONLY for p in sig.parameters.values())

    with pytest.raises(TypeError):
        client_cls("alice", "appdb")

    with pytest.raises(TypeError):
        client_cls(user="alice", database="appdb", extra=1)


@pytest.mark.parametrize("client_cls", [SyncPostgresClient, AsyncPostgresClient])
@pytest.mark.parametrize(
    ("bad_kwargs", "expected_exc", "forbidden_secret"),
    [
        ({"session_gucs": {"k": 1}}, TypeError, None),
        ({"iam_auth_options": {1: "v"}}, TypeError, None),
        ({"port": True}, TypeError, None),
        ({"keepalives_idle": False}, TypeError, None),
        ({"connect_timeout": True}, TypeError, None),
        ({"keepalives": 1}, TypeError, None),
        ({"enable_iam_auth": 0}, TypeError, None),
        ({"port": 70000}, ValueError, None),
        ({"sslmode": "bogus"}, ValueError, None),
        ({"password": "s3cr3t\x00bad"}, ValueError, "s3cr3t"),
        ({"client_key_pem": b"PRIVATE-KEY-SECRET"}, ValueError, "PRIVATE-KEY-SECRET"),
    ],
)
def test_native_constructor_type_vs_value_errors_and_redaction(
    client_cls: type[Any],
    bad_kwargs: dict[str, Any],
    expected_exc: type[Exception],
    forbidden_secret: str | None,
) -> None:
    """Verify TypeError vs ValueError boundaries and secret redaction across both constructors."""
    base: dict[str, Any] = {"user": "alice", "database": "appdb"}
    base.update(bad_kwargs)
    with pytest.raises(expected_exc) as exc_info:
        client_cls(**base)
    if forbidden_secret is not None:
        assert forbidden_secret not in str(exc_info.value)


def test_native_constructor_zero_io_and_guc_snapshot_isolation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify constructors perform zero DNS/network I/O and snapshot session_gucs at construction time."""
    dns_calls = 0
    orig_getaddrinfo = socket.getaddrinfo

    def _spy_getaddrinfo(*args: Any, **kwargs: Any) -> Any:
        nonlocal dns_calls
        dns_calls += 1
        return orig_getaddrinfo(*args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", _spy_getaddrinfo)

    _ = SyncPostgresClient(
        user="alice",
        database="appdb",
        cloud_sql_instance="proj:us-central1:inst",
    )
    _ = AsyncPostgresClient(
        user="alice",
        database="appdb",
        alloydb_instance_uri="projects/p/locations/r/clusters/c/instances/i",
    )
    assert dns_calls == 0

    monkeypatch.setattr(socket, "getaddrinfo", orig_getaddrinfo)

    startup_seen: dict[str, str] = {}
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(2)
        port = srv.getsockname()[1]

        def _server() -> None:
            nonlocal startup_seen
            conn, _ = srv.accept()
            with conn:
                startup_seen = read_startup_map(conn)
                conn.sendall(auth_ok_and_ready("17.2"))
                _ = conn.recv(16)

        worker = threading.Thread(target=_server, daemon=True)
        worker.start()

        gucs = {"app.tag": "initial"}
        client = SyncPostgresClient(
            user="alice",
            database="appdb",
            host="127.0.0.1",
            port=port,
            sslmode="disable",
            session_gucs=gucs,
        )
        gucs["app.tag"] = "mutated"
        client.connect()
        assert startup_seen["app.tag"] == "initial"
        client.close()
        worker.join(timeout=2.0)


@pytest.mark.skipif(sys.platform == "win32", reason="Unix domain sockets require POSIX")
def test_native_constructor_unix_socket_reachability() -> None:
    """Verify SyncPostgresClient connects over a Unix domain socket with sslmode='disable' and session_gucs."""
    startup_seen: dict[str, str] = {}
    with tempfile.TemporaryDirectory(prefix="vtb-pg-") as tmp_dir:
        sock_path = Path(tmp_dir) / ".s.PGSQL.5432"
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as srv:
            srv.bind(str(sock_path))
            srv.listen(2)

            def _server() -> None:
                nonlocal startup_seen
                conn, _ = srv.accept()
                with conn:
                    startup_seen = read_startup_map(conn)
                    conn.sendall(auth_ok_and_ready("17.2"))
                    _ = conn.recv(16)

            worker = threading.Thread(target=_server, daemon=True)
            worker.start()

            client = SyncPostgresClient(
                user="alice",
                database="appdb",
                unix_socket=str(sock_path),
                sslmode="disable",
                session_gucs={"application_name": "unix-override", "app.env": "ci"},
            )
            client.connect()
            assert startup_seen["application_name"] == "unix-override"
            assert startup_seen["app.env"] == "ci"
            client.close()
            worker.join(timeout=2.0)


async def test_postgres_drivers_take_one_lease_per_checkout_and_cache_no_statement_plan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sync and async PostgreSQL drivers take one broker lease per checkout and use the pool single-call path."""
    cluster = FakePostgresCluster()
    sync_broker = LeaseBroker(pool_size=2, max_overflow=0, stmt_capacity=16)
    sync_pool = FakeSyncPostgresPool(cluster)
    sync_dml_calls = 0
    real_sync_dml = sync_pool.execute_dml

    def _spy_sync_dml(*args: Any, **kwargs: Any) -> Any:
        nonlocal sync_dml_calls
        sync_dml_calls += 1
        return real_sync_dml(*args, **kwargs)

    monkeypatch.setattr(sync_pool, "execute_dml", _spy_sync_dml)
    sync_driver = SyncPostgreSQLDriver(PostgreSQLConfig(), pool=sync_pool, broker=sync_broker)

    def _forbid_sync_session_client(self: SyncPostgreSQLDriver) -> Any:
        msg = "driver must use pool single-call path"
        raise AssertionError(msg)

    monkeypatch.setattr(SyncPostgreSQLDriver, "_acquire_session_client", _forbid_sync_session_client)
    try:
        assert sync_driver.execute("CREATE TABLE pg_lease_items (id INTEGER)") == 0
        assert sync_driver.execute("INSERT INTO pg_lease_items VALUES ($1)", (1,)) == 1
        assert sync_driver.execute("INSERT INTO pg_lease_items VALUES ($1)", (2,)) == 1
        sc = sync_broker.statement_cache()
        assert sc is not None
        assert sc.stats().hits == 0
        assert sc.stats().inserts == 0
        assert sync_broker.stats().active_leases == 0
        assert sync_broker.stats().total_acquired == 3
        assert sync_broker.stats().total_released == 3
        assert sync_dml_calls == 3
    finally:
        sync_driver.close()

    async_broker = LeaseBroker(pool_size=2, max_overflow=0, stmt_capacity=16)
    async_pool = FakeAsyncPostgresPool(cluster)
    async_dml_calls = 0
    real_async_dml = async_pool.execute_dml

    async def _spy_async_dml(*args: Any, **kwargs: Any) -> Any:
        nonlocal async_dml_calls
        async_dml_calls += 1
        return await real_async_dml(*args, **kwargs)

    monkeypatch.setattr(async_pool, "execute_dml", _spy_async_dml)
    async_driver = AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=async_pool, broker=async_broker)

    async def _forbid_async_session_client(self: AsyncPostgreSQLDriver) -> Any:
        msg = "driver must use pool single-call path"
        raise AssertionError(msg)

    monkeypatch.setattr(AsyncPostgreSQLDriver, "_acquire_session_client", _forbid_async_session_client)
    try:
        assert await async_driver.execute("INSERT INTO pg_lease_items VALUES ($1)", (3,)) == 1
        assert await async_driver.execute("INSERT INTO pg_lease_items VALUES ($1)", (4,)) == 1
        async_sc = async_broker.statement_cache()
        assert async_sc is not None
        assert async_sc.stats().hits == 0
        assert async_sc.stats().inserts == 0
        assert async_broker.stats().active_leases == 0
        assert async_broker.stats().total_acquired == 2
        assert async_broker.stats().total_released == 2
        assert async_dml_calls == 2
    finally:
        await async_driver.close()


@pytest.mark.parametrize("expected_err", [OSError("no passwd entry"), KeyError("USER"), ImportError("no pwd")])
def test_postgres_options_os_username_expected_errors_raise_config_error(
    monkeypatch: pytest.MonkeyPatch,
    expected_err: Exception,
) -> None:
    """Convert expected getpass.getuser OS, key, and import failures into ImproperConfigurationError."""

    def _fail() -> str:
        raise expected_err

    monkeypatch.setattr("vertebra.db.adapters.postgres.options.getpass.getuser", _fail)
    cfg = PostgreSQLConfig(dsn="postgresql://127.0.0.1:5432/appdb")
    with pytest.raises(ImproperConfigurationError, match="Unable to determine PostgreSQL user"):
        build_native_client_options(cfg, env={})


def test_postgres_options_os_username_unexpected_error_propagates(monkeypatch: pytest.MonkeyPatch) -> None:
    """Propagate unexpected runtime failures from getpass.getuser without wrapping."""

    def _boom() -> str:
        msg = "unexpected getpass bug"
        raise RuntimeError(msg)

    monkeypatch.setattr("vertebra.db.adapters.postgres.options.getpass.getuser", _boom)
    cfg = PostgreSQLConfig(dsn="postgresql://127.0.0.1:5432/appdb")
    with pytest.raises(RuntimeError, match="unexpected getpass bug"):
        build_native_client_options(cfg, env={})


def test_sync_and_async_query_and_transaction_facades() -> None:
    """Verify query, query_multi, and transaction/savepoint methods across SyncPostgresClient and AsyncPostgresClient."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(2)
    port = srv.getsockname()[1]

    def _serve_one(conn: socket.socket) -> None:
        with conn:
            read_startup(conn)
            conn.sendall(auth_ok_and_ready())

            f1 = read_until_sync_or_query(conn)
            assert [t for t, _ in f1] == [b"P", b"D", b"B", b"D", b"E", b"C", b"S"]
            conn.sendall(
                b"".join(
                    (
                        frame(b"1", b""),
                        frame(b"t", struct.pack("!h", 1) + struct.pack("!I", 23)),
                        row_desc((("val", 23, 0), ("val", 25, 0))),
                        frame(b"2", b""),
                        row_desc((("val", 23, 0), ("val", 25, 0))),
                        data_row_text((b"42", b"forty-two")),
                        frame(b"C", b"SELECT 1\x00"),
                        frame(b"3", b""),
                        frame(b"Z", b"I"),
                    )
                )
            )

            f2 = read_until_sync_or_query(conn)
            assert f2[0][0] == b"Q"
            conn.sendall(
                b"".join(
                    (
                        row_desc((("a", 23, 0),)),
                        data_row_text((b"1",)),
                        frame(b"C", b"SELECT 1\x00"),
                        row_desc((("b", 23, 0),)),
                        data_row_text((b"2",)),
                        frame(b"C", b"SELECT 1\x00"),
                        frame(b"Z", b"I"),
                    )
                )
            )

            f3 = read_until_sync_or_query(conn)
            assert f3[0] == (b"Q", b"BEGIN\x00")
            conn.sendall(frame(b"C", b"BEGIN\x00") + frame(b"Z", b"T"))

            f4 = read_until_sync_or_query(conn)
            assert f4[0] == (b"Q", b"SAVEPOINT vtb_sp_1\x00")
            conn.sendall(frame(b"C", b"SAVEPOINT\x00") + frame(b"Z", b"T"))

            f5 = read_until_sync_or_query(conn)
            assert f5[0] == (b"Q", b"RELEASE SAVEPOINT vtb_sp_1\x00")
            conn.sendall(frame(b"C", b"RELEASE\x00") + frame(b"Z", b"T"))

            f6 = read_until_sync_or_query(conn)
            assert f6[0] == (b"Q", b"COMMIT\x00")
            conn.sendall(frame(b"C", b"COMMIT\x00") + frame(b"Z", b"I"))

            f7 = read_until_sync_or_query(conn)
            assert f7[0][0] == b"X"

    def _accept_two() -> None:
        conn1, _ = srv.accept()
        _serve_one(conn1)
        conn2, _ = srv.accept()
        _serve_one(conn2)
        srv.close()

    bg = threading.Thread(target=_accept_two, daemon=True)
    bg.start()

    client = SyncPostgresClient(
        host="127.0.0.1",
        port=port,
        user="postgres",
        database="appdb",
        sslmode="disable",
        channel_binding="disable",
    )
    client.connect()
    try:
        res = client.query("SELECT $1::int4, 'forty-two'::text", [42])
        assert isinstance(res, PostgresQueryResult)
        assert res.rows == ((42, "forty-two"),)
        assert res.transaction_status == "I"
        assert len(res.columns) == 2
        assert res.columns[0].name == "val"
        assert res.columns[1].name == "val"
        assert _project_public_row(res.rows[0]) == (42, "forty-two")

        multi = client.query_multi("SELECT 1 AS a; SELECT 2 AS b")
        assert len(multi) == 2
        assert multi[0].columns[0].name == "a"
        assert multi[0].rows == ((1,),)
        assert multi[1].columns[0].name == "b"
        assert multi[1].rows == ((2,),)

        client.begin()
        client.savepoint(1)
        client.release_savepoint(1)
        client.commit()
        with pytest.raises(InterfaceError):
            client.commit()
    finally:
        client.close()

    async def _run_async() -> None:
        aclient = AsyncPostgresClient(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
        )
        await aclient.connect()
        try:
            ares = await aclient.query("SELECT $1::int4, 'forty-two'::text", [42])
            assert isinstance(ares, PostgresQueryResult)
            assert ares.rows == ((42, "forty-two"),)

            amulti = await aclient.query_multi("SELECT 1 AS a; SELECT 2 AS b")
            assert len(amulti) == 2

            await aclient.begin()
            await aclient.savepoint(1)
            await aclient.release_savepoint(1)
            await aclient.commit()
            with pytest.raises(InterfaceError):
                await aclient.commit()
        finally:
            await aclient.close()

    asyncio.run(_run_async())
    bg.join(timeout=5.0)


def test_jiff_session_timezone_fold_resolution_and_wire_text_rebind_refusal() -> None:
    """Verify America/New_York EDT/EST fold resolution and DataError refusal on wire_text rebind."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)
    port = srv.getsockname()[1]
    query_frames_received: list[bytes] = []

    def _serve() -> None:
        conn, _ = srv.accept()
        with conn:
            read_startup(conn)
            conn.sendall(
                b"".join(
                    (
                        frame(b"R", struct.pack("!i", 0)),
                        frame(b"S", b"client_encoding\x00UTF8\x00"),
                        frame(b"S", b"DateStyle\x00Postgres, MDY\x00"),
                        frame(b"S", b"TimeZone\x00America/New_York\x00"),
                        frame(b"S", b"timezone_abbreviations\x00India\x00"),
                        frame(b"K", struct.pack("!ii", 701, 702)),
                        frame(b"Z", b"I"),
                    )
                )
            )

            g1 = read_until_sync_or_query(conn)
            query_frames_received.append(g1[0][0])
            cols = (("edt", 1184, 0), ("est", 1184, 0), ("amb", 1184, 0), ("far", 1184, 0))
            conn.sendall(
                b"".join(
                    (
                        frame(b"1", b""),
                        frame(b"t", struct.pack("!h", 0)),
                        row_desc(cols),
                        frame(b"2", b""),
                        row_desc(cols),
                        data_row_text(
                            (
                                b"Sun Nov 01 01:30:00 2026 EDT",
                                b"Sun Nov 01 01:30:00 2026 EST",
                                b"Wed Jul 09 07:30:00 2026 CST",
                                b"Wed Jul 09 07:30:00 12000 EDT",
                            )
                        ),
                        frame(b"C", b"SELECT 1\x00"),
                        frame(b"3", b""),
                        frame(b"Z", b"I"),
                    )
                )
            )

            g_begin = read_until_sync_or_query(conn)
            assert g_begin[0] == (b"Q", b"BEGIN\x00")
            conn.sendall(frame(b"C", b"BEGIN\x00") + frame(b"Z", b"T"))

            g_rb = read_until_sync_or_query(conn)
            assert g_rb[0] == (b"Q", b"ROLLBACK\x00")
            conn.sendall(frame(b"C", b"ROLLBACK\x00") + frame(b"Z", b"I"))

            g_end = read_until_sync_or_query(conn)
            assert g_end[0][0] == b"X"
        srv.close()

    bg = threading.Thread(target=_serve, daemon=True)
    bg.start()

    client = SyncPostgresClient(
        host="127.0.0.1",
        port=port,
        user="postgres",
        database="appdb",
        sslmode="disable",
        channel_binding="disable",
    )
    client.connect()
    try:
        res = client.query("SELECT edt, est, amb, far")
        edt_val, est_val, amb_val, far_val = res.rows[0]
        assert edt_val == datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
        assert est_val == datetime(2026, 11, 1, 6, 30, tzinfo=UTC)
        assert amb_val == PgTemporal(
            kind="timestamptz",
            value=None,
            special="wire_text",
            wire_text="Wed Jul 09 07:30:00 2026 CST",
            date_style="Postgres, MDY",
            time_zone="America/New_York",
        )
        assert far_val == PgTemporal(
            kind="timestamptz",
            value=None,
            special="wire_text",
            wire_text="Wed Jul 09 07:30:00 12000 EDT",
            date_style="Postgres, MDY",
            time_zone="America/New_York",
        )

        with pytest.raises(DataError):
            client.query("SELECT $1::timestamptz", [amb_val])

        scope_id = client.pipeline_begin()
        try:
            with pytest.raises(DataError):
                client.pipeline_results(
                    scope_id,
                    [PostgresPipelineOperation(sql="SELECT $1::timestamptz", parameters=(amb_val,))],
                )
        finally:
            client.pipeline_finish(scope_id, False)

        assert query_frames_received == [b"P"]
        assert isinstance(amb_val, PgTemporal)
        assert isinstance(amb_val.wire_text, str)
    finally:
        client.close()
    bg.join(timeout=5.0)


def test_postgres_jsonb_pgcopy_and_arrow_shm_cursor() -> None:
    """Verify PostgreSQL JSONB wire helpers, PGCOPY binary framing, and zero-copy Arrow SHM cursor."""
    encoded_jsonb = PostgreSQLCore.encode_jsonb({"tenant": "acme", "active": True})
    assert encoded_jsonb[:1] == b"\x01"
    stripped = PostgreSQLCore.strip_jsonb_header(memoryview(encoded_jsonb))
    assert bytes(stripped).startswith(b"{")

    rows = [(1, "alpha", b"\x00\xff"), (2, None, "beta")]
    copy_buf = PostgreSQLCore.encode_pgcopy_rows(rows)
    decoded_rows = PostgreSQLCore.decode_pgcopy_rows(copy_buf)
    assert len(decoded_rows) == 2
    assert decoded_rows[0][0] == b"1"
    assert decoded_rows[0][1] == b"alpha"
    assert decoded_rows[1][1] is None

    dict_rows = [{"id": idx, "name": f"row-{idx}"} for idx in range(10)]
    region_view = write_arrow_shm(dict_rows)
    cursor = read_arrow_shm(region_view, len(region_view))
    assert isinstance(cursor, ArrowCursor)
    assert len(cursor) == 10
    assert len(cursor.buffer_view()) == len(region_view)
    assert cursor.to_pylist() == dict_rows


def test_postgres_pooler_modes_and_jsonb_strip() -> None:
    """Verify PgBouncer/PgCat/pgdog pooler modes, direct_dsn fallback, and binary JSONB stripping."""
    pg_cfg = PostgreSQLConfig(
        dsn="postgresql://app:secret@pgbouncer:6432/prod",
        direct_dsn="postgresql://app:secret@pg-primary:5432/prod",
        pooler_mode="transaction",
    )
    assert pg_cfg.effective_statement_cache_size == 0
    assert pg_cfg.effective_direct_dsn == "postgresql://app:secret@pg-primary:5432/prod"
    assert bytes(SyncPostgreSQLDriver.strip_jsonb_header(b'\x01{"ok":true}')) == b'{"ok":true}'
    assert (
        PostgreSQLConfig.compute_worker_pool_budget(
            100, replica_count=3, workers_per_replica=3, reserved_admin_connections=10
        )
        == 10
    )
    with pytest.raises((MissingDependencyError, Exception)):
        SyncPostgreSQLDriver().execute_tuples("SELECT 1")
    with pytest.raises((MissingDependencyError, Exception)):
        SyncMySQLDriver().execute_tuples("SELECT 1")
    with pytest.raises((MissingDependencyError, OSError, OperationalError)):
        SyncRedisDriver(RedisConfig(url="redis://127.0.0.1:1/0")).get("k")
    with pytest.raises((MissingDependencyError, OSError, OperationalError)):
        SyncValkeyDriver(ValkeyConfig(url="valkey://127.0.0.1:1/0")).set("k", "v")
    with pytest.raises((MissingDependencyError, OSError, OperationalError)):
        SyncRedisDriver(RedisConfig(url="redis://127.0.0.1:1/0")).publish("chan", b"msg")


@pytest.mark.parametrize(
    "factory",
    [
        pytest.param(lambda: SyncPostgreSQLDriver(PostgreSQLConfig(dsn="memory://")), id="sync-postgres"),
        pytest.param(lambda: AsyncPostgreSQLDriver(PostgreSQLConfig(dsn="MEMORY://")), id="async-postgres"),
        pytest.param(lambda: SyncMySQLDriver(MySQLConfig(dsn="memory://")), id="sync-mysql"),
        pytest.param(lambda: AsyncMySQLDriver(MySQLConfig(dsn="memory://")), id="async-mysql"),
    ],
)
def test_postgres_and_mysql_drivers_reject_memory_dsn(factory: Callable[[], object]) -> None:
    """PostgreSQL and MySQL sync and async drivers reject memory:// DSNs at construction."""
    with pytest.raises(ImproperConfigurationError, match="memory://"):
        factory()


def test_postgres_pool_without_execution_surface_raises() -> None:
    """SyncPostgreSQLDriver raises ImproperConfigurationError when its pool exposes no execution method."""
    driver = SyncPostgreSQLDriver(PostgreSQLConfig(), pool=object())
    with pytest.raises(ImproperConfigurationError, match="pool must provide"):
        driver.execute_with_description("SELECT 1")


async def test_async_postgres_pool_without_execution_surface_raises() -> None:
    """AsyncPostgreSQLDriver raises ImproperConfigurationError when its pool exposes no execution method."""
    driver = AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=object())
    with pytest.raises(ImproperConfigurationError, match="pool must provide"):
        await driver.execute_with_description("SELECT 1")


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_wire_projections_route_by_transaction(
    mode: Literal["sync", "async"], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Forward wire options separately from SQL annotations on pooled and pinned reads."""

    class Record(msgspec.Struct):
        key: int

    cluster = FakePostgresCluster()
    pool: FakeSyncPostgresPool | FakeAsyncPostgresPool
    driver: SyncPostgreSQLDriver | AsyncPostgreSQLDriver
    client_type: type[FakeSyncPostgresClient | FakeAsyncPostgresClient]
    if mode == "sync":
        pool = FakeSyncPostgresPool(cluster)
        driver = SyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool)
        client_type = FakeSyncPostgresClient
    else:
        pool = FakeAsyncPostgresPool(cluster)
        driver = AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool)
        client_type = FakeAsyncPostgresClient
    recorder = Mock if mode == "sync" else AsyncMock
    sql = "SELECT $1 AS key"
    params = (9,)

    class Options(TypedDict):
        timeout: float
        parameter_oids: tuple[int, ...]

    options: Options = {"timeout": 2.0, "parameter_oids": (23,)}
    try:
        for target in (type(pool), client_type):
            if target is client_type:
                await settle(mode, driver.begin())
            for method, response in (
                ("fetch_json_bytes", RawJsonResponse(b'[{"key":9}]', status=201)),
                ("fetch_msgpack_bytes", RawMsgPackResponse(msgspec.msgpack.encode([{"key": 9}]), status=201)),
                ("fetch_raw_json_value", RawJsonResponse(b"9", status=201)),
            ):
                fetch = recorder(return_value=response)
                monkeypatch.setattr(target, method, fetch, raising=False)
                actual = await settle(mode, getattr(driver, method)(sql, params, status=201, **options))
                assert actual is response
                fetch.assert_called_once_with(sql, params, status=201, **options)

            structs = recorder(return_value=[Record(9)])
            monkeypatch.setattr(target, "fetch_structs", structs, raising=False)
            assert await settle(mode, driver.fetch_structs(sql, params, Record, json_decode_mode="raw", **options)) == [
                Record(9)
            ]
            structs.assert_called_once_with(sql, params, schema_type=Record, json_decode_mode="raw", **options)

            rows = [(msgspec.Raw(b"9"),)]
            fetch_rows = recorder(return_value=(rows, ("key",)))
            monkeypatch.setattr(target, "fetch_rows", fetch_rows)
            assert await settle(
                mode, driver.execute_with_description(sql, params, json_decode_mode="raw", **options)
            ) == (rows, ("key",))
            fetch_rows.assert_called_once_with(sql, params, json_decode_mode="raw", **options)
            assert await settle(mode, driver.execute_tuples(sql, params, json_decode_mode="raw", **options)) == rows
            fetch_rows.assert_called_with(sql, params, json_decode_mode="raw", **options)
            assert await settle(mode, driver.execute_tuples(sql, params, **options)) == rows
            fetch_rows.assert_called_with(sql, params, **options)
        await settle(mode, driver.commit())
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("exit_mode", ["context_ok", "context_error", "close", "gc_finalizer"])
def test_sync_postgres_cursor_checkout_lease_lifecycle(exit_mode: str) -> None:
    """Sync unpinned pooled cursor acquires a checkout lease and releases it on close, exit, error, or GC."""
    cluster = FakePostgresCluster()
    cluster._conn.execute("CREATE TABLE cursor_lease_items (id INTEGER)")
    broker = LeaseBroker(pool_size=1, max_overflow=0, stmt_capacity=4)
    pool = FakeSyncPostgresPool(cluster, max_size=1)
    driver = SyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool, broker=broker)
    try:
        with pytest.raises(InterfaceError, match="lazy_begin needs a session; this driver is pooled"):
            driver.cursor(lazy_begin=True)
        assert broker.stats().active_leases == 0

        if exit_mode == "context_ok":
            ctx_sync_cur: Any = driver.cursor()
            with ctx_sync_cur as cur:
                assert broker.stats().active_leases == 1
                cur.execute("INSERT INTO cursor_lease_items VALUES ($1)", (1,))
                cur.execute("SELECT id FROM cursor_lease_items")
                assert cur.fetchall() == [(1,)]
                assert broker.stats().active_leases == 1
            assert broker.stats().active_leases == 0
            assert broker.stats().total_acquired == 1
            assert broker.stats().total_released == 1
        elif exit_mode == "context_error":
            err_sync_cur: Any = driver.cursor()
            with pytest.raises(RuntimeError, match="cursor-abort"), err_sync_cur as cur:
                assert broker.stats().active_leases == 1
                cur.execute("SELECT 1")
                raise RuntimeError("cursor-abort")
            assert broker.stats().active_leases == 0
            assert broker.stats().total_acquired == 1
            assert broker.stats().total_released == 1
        elif exit_mode == "close":
            cur = driver.cursor()
            assert broker.stats().active_leases == 1
            cur.execute("SELECT 1 AS v")
            assert cur.fetchall() == [(1,)]
            cur.close()
            cur.close()
            assert broker.stats().active_leases == 0
            assert broker.stats().total_acquired == 1
            assert broker.stats().total_released == 1
        else:

            def _drop_unclosed_cursor() -> None:
                temp_cur = driver.cursor()
                assert broker.stats().active_leases == 1
                temp_cur.execute("SELECT 1")

            _drop_unclosed_cursor()
            gc.collect()
            assert broker.stats().active_leases == 0
            assert broker.stats().total_acquired == 1
            assert broker.stats().total_released == 1

        next_cm: Any = driver.cursor()
        with next_cm as next_cur:
            assert broker.stats().active_leases == 1
            next_cur.execute("SELECT 2")
            assert next_cur.fetchall() == [(2,)]
        assert broker.stats().active_leases == 0
        assert broker.stats().total_acquired == 2
        assert broker.stats().total_released == 2
    finally:
        driver.close()


@pytest.mark.parametrize("broker_kind", ["native", "async_transport"])
@pytest.mark.parametrize(
    "op_mode", ["execute", "execute_error", "executemany", "callproc", "context_ok", "context_error"]
)
async def test_async_postgres_cursor_deferred_checkout_lease_lifecycle(
    broker_kind: str,
    op_mode: str,
) -> None:
    """Async unpinned pooled cursor defers lease acquisition to async execution or __aenter__ and releases cleanly."""
    cluster = FakePostgresCluster()
    cluster._conn.execute("CREATE TABLE async_cursor_lease_items (id INTEGER PRIMARY KEY)")
    cluster._conn.execute("INSERT INTO async_cursor_lease_items (id) VALUES (99)")
    broker: Any = (
        LeaseBroker(pool_size=1, max_overflow=0, stmt_capacity=4) if broker_kind == "native" else AsyncRecordingBroker()
    )

    class _CallprocAsyncPool(FakeAsyncPostgresPool):
        def cursor(self, *, lazy_begin: bool = False) -> Any:
            inner = super().cursor(lazy_begin=lazy_begin)
            if op_mode != "callproc":
                return inner

            class _CallprocCursor:
                def __init__(self, wrapped: Any) -> None:
                    self._wrapped = wrapped

                async def callproc(self, name: str, params: tuple[Any, ...] = ()) -> tuple[str, tuple[Any, ...]]:
                    await self._wrapped.execute("SELECT 1")
                    return name, params

                async def close(self) -> None:
                    await self._wrapped.close()

                def __getattr__(self, name: str) -> Any:
                    return getattr(self._wrapped, name)

            return _CallprocCursor(inner)

    pool = _CallprocAsyncPool(cluster, max_size=1)
    driver = AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool, broker=broker)

    def _lease_counts() -> tuple[int, int, int]:
        if broker_kind == "native":
            st = broker.stats()
            return st.active_leases, st.total_acquired, st.total_released
        acq = len(broker.acquire_calls)
        rel = len(broker.release_calls)
        return acq - rel, acq, rel

    try:
        with pytest.raises(InterfaceError, match="lazy_begin needs a session; this driver is pooled"):
            driver.cursor(lazy_begin=True)
        assert _lease_counts() == (0, 0, 0)

        cur: Any = driver.cursor()
        assert _lease_counts() == (0, 0, 0)

        if op_mode == "execute":
            await cur.execute("SELECT 7 AS v")
            assert await cur.fetchall() == [(7,)]
            assert _lease_counts() == (0, 1, 1)
            await cur.close()
        elif op_mode == "execute_error":
            with pytest.raises(DatabaseError):
                await cur.execute("INSERT INTO async_cursor_lease_items VALUES ($1)", (99,))
            assert _lease_counts() == (0, 1, 1)
        elif op_mode == "executemany":
            await cur.executemany("INSERT INTO async_cursor_lease_items VALUES ($1)", [(1,), (2,)])
            assert _lease_counts() == (0, 1, 1)
            await cur.close()
        elif op_mode == "callproc":
            res = await cur.callproc("ping_proc", (42,))
            assert res == ("ping_proc", (42,))
            assert _lease_counts() == (0, 1, 1)
            await cur.close()
        elif op_mode == "context_ok":
            async with cur as ctx_cur:
                assert _lease_counts() == (1, 1, 0)
                await ctx_cur.execute("INSERT INTO async_cursor_lease_items VALUES ($1)", (10,))
                await ctx_cur.execute("SELECT id FROM async_cursor_lease_items ORDER BY id")
                assert await ctx_cur.fetchall() == [(10,), (99,)]
                assert _lease_counts() == (1, 1, 0)
            assert _lease_counts() == (0, 1, 1)
        else:
            with pytest.raises(RuntimeError, match="async-cursor-abort"):
                async with cur as ctx_cur:
                    assert _lease_counts() == (1, 1, 0)
                    await ctx_cur.execute("SELECT 1")
                    raise RuntimeError("async-cursor-abort")
            assert _lease_counts() == (0, 1, 1)

        follow_cm: Any = driver.cursor()
        async with follow_cm as follow_cur:
            assert _lease_counts() == (1, 2, 1)
            await follow_cur.execute("SELECT 9 AS v")
            assert await follow_cur.fetchall() == [(9,)]
        assert _lease_counts() == (0, 2, 2)
    finally:
        await driver.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("scope", ["unleased_pool", "transaction", "tenant_scope"])
async def test_postgres_pinned_and_unleased_cursor_contracts(
    mode: Literal["sync", "async"],
    scope: str,
) -> None:
    """Unleased pooled cursors return raw native cursors and pinned sessions never double-lease pool_size=1."""
    cluster = FakePostgresCluster()
    cluster._conn.execute("CREATE TABLE scoped_cursor_items (id INTEGER)")
    pool = FakeSyncPostgresPool(cluster, max_size=1) if mode == "sync" else FakeAsyncPostgresPool(cluster, max_size=1)

    if scope == "unleased_pool":
        driver: Any = (
            SyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool, broker=None)
            if mode == "sync"
            else AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool, broker=None)
        )
        try:
            unleased_cur: Any = driver.cursor()
            expected_type: type[Any] = FakeSyncPostgresCursor if mode == "sync" else FakeAsyncPostgresCursor
            assert type(unleased_cur) is expected_type
            await settle(mode, unleased_cur.execute("SELECT 11"))
            assert await settle(mode, unleased_cur.fetchall()) == [(11,)]
            await settle(mode, unleased_cur.close())
            with pytest.raises(InterfaceError, match="lazy_begin needs a session; this driver is pooled"):
                driver.cursor(lazy_begin=True)
        finally:
            await settle(mode, driver.close())
        return

    broker = LeaseBroker(pool_size=1, max_overflow=0, stmt_capacity=4)
    driver = (
        SyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool, broker=broker)
        if mode == "sync"
        else AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool, broker=broker)
    )
    try:
        if scope == "transaction":
            cm: Any = driver.transaction()
        else:
            cfg = TenantScopeConfig(setting_name="app.tenant_id")
            cm = (
                SyncTenantConnectionScope(driver, "tenant-pool1", cfg)
                if mode == "sync"
                else AsyncTenantConnectionScope(driver, "tenant-pool1", cfg)
            )
        if mode == "sync":
            with cm:
                assert broker.stats().active_leases == 1
                cur = driver.cursor(lazy_begin=True)
                expected_type = FakeSyncPostgresCursor
                assert type(cur) is expected_type
                cur.execute("SELECT 12")
                assert cur.fetchall() == [(12,)]
                cur.close()
                assert broker.stats().active_leases == 1
                assert broker.stats().total_acquired == 1
        else:
            async with cm:
                assert broker.stats().active_leases == 1
                cur = driver.cursor(lazy_begin=True)
                expected_type = FakeAsyncPostgresCursor
                assert type(cur) is expected_type
                await cur.execute("SELECT 12")
                assert await cur.fetchall() == [(12,)]
                await cur.close()
                assert broker.stats().active_leases == 1
                assert broker.stats().total_acquired == 1
        assert broker.stats().active_leases == 0
        assert broker.stats().total_acquired == 1
        assert broker.stats().total_released == 1
    finally:
        await settle(mode, driver.close())


async def test_async_postgres_driver_isolates_tx_savepoint_and_tenant_state_per_task() -> None:
    """Two concurrent tasks sharing one AsyncPostgreSQLDriver never observe each other's tx or tenant state."""

    class _MultiSessionAsyncPool(FakeAsyncPostgresPool):
        async def acquire(self) -> Any:
            client = FakeAsyncPostgresClient(FakePostgresCluster(), release_hook=self._release_client)
            self.active.append(client)
            return client

    cluster = FakePostgresCluster()
    pool = _MultiSessionAsyncPool(cluster)
    driver = AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool)
    cfg = TenantScopeConfig(setting_name="app.tenant_id")

    task_a_ready = asyncio.Event()
    task_b_checked_tx_free = asyncio.Event()
    task_b_in_tx = asyncio.Event()
    release_all = asyncio.Event()

    observed: dict[str, Any] = {}

    async def worker_a() -> None:
        async with AsyncTenantConnectionScope(driver, "tenant-a", cfg):
            tenant_conn_a = driver._tenant_conn
            assert tenant_conn_a is not None
            await driver.begin()
            sp_a = await driver.savepoint()
            observed["a_tx_conn"] = driver._tx_conn
            observed["a_tenant_conn"] = tenant_conn_a
            observed["a_savepoints"] = list(driver._savepoint_tokens)
            observed["a_context"] = dict(driver._session_context)
            task_a_ready.set()
            await asyncio.wait_for(release_all.wait(), timeout=5.0)
            assert driver.in_transaction is True
            assert driver._tx_conn is tenant_conn_a
            assert driver._session_context == {"app.tenant_id": "tenant-a"}
            assert driver._savepoint_tokens == [sp_a]
            await driver.release_savepoint(sp_a)
            await driver.commit()

    async def worker_b() -> None:
        await asyncio.wait_for(task_a_ready.wait(), timeout=5.0)
        initial_in_tx = driver.in_transaction
        assert initial_in_tx is False
        initial_tx_conn = driver._tx_conn
        assert initial_tx_conn is None
        initial_tenant_conn = driver._tenant_conn
        assert initial_tenant_conn is None
        assert driver._get_session_state() is None
        async with AsyncTenantConnectionScope(driver, "tenant-b", cfg):
            tenant_conn_b = driver._tenant_conn
            assert tenant_conn_b is not None
            scoped_in_tx = driver.in_transaction
            assert scoped_in_tx is False
            scoped_tx_conn = driver._tx_conn
            assert scoped_tx_conn is None
            assert driver._session_context == {"app.tenant_id": "tenant-b"}
            task_b_checked_tx_free.set()
            await driver.begin()
            sp_b = await driver.savepoint()
            observed["b_tx_conn"] = driver._tx_conn
            observed["b_tenant_conn"] = tenant_conn_b
            observed["b_savepoints"] = list(driver._savepoint_tokens)
            observed["b_context"] = dict(driver._session_context)
            task_b_in_tx.set()
            await asyncio.wait_for(release_all.wait(), timeout=5.0)
            assert driver.in_transaction is True
            assert driver._tx_conn is tenant_conn_b
            assert driver._session_context == {"app.tenant_id": "tenant-b"}
            assert driver._savepoint_tokens == [sp_b]
            await driver.release_savepoint(sp_b)
            await driver.commit()

    async def read_only_worker() -> None:
        await asyncio.wait_for(task_b_in_tx.wait(), timeout=5.0)
        assert driver.in_transaction is False
        assert driver._get_session_state() is None
        assert await driver.select_value("SELECT 1") == 1
        assert driver._get_session_state() is None

    try:
        t_a = asyncio.create_task(worker_a())
        t_b = asyncio.create_task(worker_b())
        t_ro = asyncio.create_task(read_only_worker())
        await asyncio.wait_for(task_b_checked_tx_free.wait(), timeout=5.0)
        await asyncio.wait_for(t_ro, timeout=5.0)
        release_all.set()
        await asyncio.wait_for(asyncio.gather(t_a, t_b), timeout=5.0)

        assert observed["a_tx_conn"] is not observed["b_tx_conn"]
        assert observed["a_tenant_conn"] is not observed["b_tenant_conn"]
        assert observed["a_context"] == {"app.tenant_id": "tenant-a"}
        assert observed["b_context"] == {"app.tenant_id": "tenant-b"}
        assert observed["a_savepoints"] == [1]
        assert observed["b_savepoints"] == [1]
        assert len(pool.active) == 0
    finally:
        await driver.close()
        assert driver._get_session_state() is None


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_select_routes_msgspec_struct_to_fetch_structs_and_falls_back(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`select(..., schema_type=T)` hydrates raw mismatch tuples once and never re-executes on TypeError."""

    class StructRow(msgspec.Struct, frozen=True):
        key: int

    @dataclass(frozen=True)
    class DataRow:
        key: int

    cluster = FakePostgresCluster()
    pool_cls: Any = FakeSyncPostgresPool if mode == "sync" else FakeAsyncPostgresPool
    driver_cls: Any = SyncPostgreSQLDriver if mode == "sync" else AsyncPostgreSQLDriver
    recorder: Any = MagicMock if mode == "sync" else AsyncMock
    pool = pool_cls(cluster, max_size=2)
    driver = await settle(mode, driver_cls(PostgreSQLConfig(), pool=pool).connect())
    try:
        structs_spy = recorder(return_value=[StructRow(7)])
        monkeypatch.setattr(pool, "fetch_structs", structs_spy)
        assert await settle(mode, driver.select("SELECT 7 AS key", schema_type=StructRow)) == [StructRow(7)]
        structs_spy.assert_called_once()
        assert structs_spy.call_args.kwargs["return_raw_on_mismatch"] is True

        fetch_rows_spy = recorder(return_value=([(7,)], ("key",)))
        monkeypatch.setattr(pool, "fetch_rows", fetch_rows_spy)
        assert await settle(mode, driver.select("SELECT 7 AS key", schema_type=DataRow)) == [DataRow(7)]
        assert structs_spy.call_count == 1
        fetch_rows_spy.assert_called_once()

        mismatch_structs = recorder(return_value=([(7,)], ("key",)))
        monkeypatch.setattr(pool, "fetch_structs", mismatch_structs)
        assert await settle(mode, driver.select("SELECT 7 AS key", schema_type=StructRow)) == [StructRow(7)]
        mismatch_structs.assert_called_once()
        assert mismatch_structs.call_args.kwargs["return_raw_on_mismatch"] is True
        assert fetch_rows_spy.call_count == 1

        failing_structs = recorder(side_effect=TypeError("unsupported cell"))
        monkeypatch.setattr(pool, "fetch_structs", failing_structs)
        with pytest.raises(TypeError, match="unsupported cell"):
            await settle(mode, driver.select("SELECT 7 AS key", schema_type=StructRow))
        failing_structs.assert_called_once()
        assert fetch_rows_spy.call_count == 1
    finally:
        await settle(mode, driver.close())
        cluster.close()


class _PgInnerStruct(msgspec.Struct, frozen=True):
    x: int


class _PgRenamedStruct(msgspec.Struct, frozen=True, rename="camel"):
    item_id: int


class _PgNestedStruct(msgspec.Struct, frozen=True):
    inner: _PgInnerStruct


class _PgStrictStruct(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    key: int


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("schema_type", "raw_result", "expected"),
    [
        pytest.param(_PgRenamedStruct, ([(7,)], ("itemId",)), [_PgRenamedStruct(item_id=7)], id="renamed"),
        pytest.param(
            _PgNestedStruct,
            ([({"x": 3},)], ("inner",)),
            [_PgNestedStruct(inner=_PgInnerStruct(x=3))],
            id="nested",
        ),
        pytest.param(_PgStrictStruct, ([(9,)], ("key",)), [_PgStrictStruct(key=9)], id="forbid-unknown"),
    ],
)
async def test_select_skips_fetch_structs_for_ineligible_schemas(
    mode: Literal["sync", "async"],
    schema_type: type[Any],
    raw_result: tuple[list[tuple[Any, ...]], tuple[str, ...]],
    expected: list[Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Renamed, nested, and forbid_unknown_fields structs bypass native fetch_structs."""
    cluster = FakePostgresCluster()
    pool_cls: Any = FakeSyncPostgresPool if mode == "sync" else FakeAsyncPostgresPool
    driver_cls: Any = SyncPostgreSQLDriver if mode == "sync" else AsyncPostgreSQLDriver
    recorder: Any = MagicMock if mode == "sync" else AsyncMock
    pool = pool_cls(cluster, max_size=2)
    driver = await settle(mode, driver_cls(PostgreSQLConfig(), pool=pool).connect())
    try:
        structs_spy = recorder(side_effect=AssertionError("fetch_structs must not be called"))
        rows_spy = recorder(return_value=raw_result)
        monkeypatch.setattr(pool, "fetch_structs", structs_spy)
        monkeypatch.setattr(pool, "fetch_rows", rows_spy)
        assert await settle(mode, driver.select("SELECT 1", schema_type=schema_type)) == expected
        structs_spy.assert_not_called()
        rows_spy.assert_called_once()
    finally:
        await settle(mode, driver.close())
        cluster.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_postgres_execute_with_description_list_names(mode: Literal["sync", "async"]) -> None:
    """`execute_with_description` returns tuple column names by default and a list when `list_names=True`."""
    cluster = FakePostgresCluster()
    pool_cls: Any = FakeSyncPostgresPool if mode == "sync" else FakeAsyncPostgresPool
    driver_cls: Any = SyncPostgreSQLDriver if mode == "sync" else AsyncPostgreSQLDriver
    pool = pool_cls(cluster, max_size=2)
    driver = await settle(mode, driver_cls(PostgreSQLConfig(), pool=pool).connect())
    try:
        rows, cols = await settle(mode, driver.execute_with_description("SELECT 1 AS id, 'a' AS label"))
        assert rows == [(1, "a")]
        assert cols == ("id", "label")
        list_rows, list_cols = await settle(
            mode, driver.execute_with_description("SELECT 1 AS id, 'a' AS label", list_names=True)
        )
        assert list_rows == [(1, "a")]
        assert list_cols == ["id", "label"]
    finally:
        await settle(mode, driver.close())
        cluster.close()


async def test_postgres_session_state_child_task_cow_isolation() -> None:
    """Child task session-state updates do not mutate the parent snapshot, and idle resets to None."""
    cluster = FakePostgresCluster()
    pool = FakeAsyncPostgresPool(cluster, max_size=4)
    driver = await AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool).connect()
    try:

        async def _child_tx() -> None:
            await driver.begin()
            assert driver.in_transaction is True
            await driver.rollback()
            assert driver._get_session_state() is None

        await asyncio.create_task(_child_tx())
        assert driver.in_transaction is False
        assert driver._get_session_state() is None

        await driver.begin()
        parent_state = driver._get_session_state()
        assert parent_state is not None
        assert parent_state.savepoint_tokens == ()

        async def _child_savepoint() -> tuple[int, ...]:
            token = await driver.savepoint()
            child_state = driver._get_session_state()
            assert child_state is not None
            assert child_state is not parent_state
            assert child_state.savepoint_tokens == (token,)
            return child_state.savepoint_tokens

        child_tokens = await asyncio.create_task(_child_savepoint())
        assert len(child_tokens) == 1
        assert driver._get_session_state() is parent_state
        assert parent_state.savepoint_tokens == ()

        await driver.rollback()
        assert driver._get_session_state() is None
    finally:
        await driver.close()
        cluster.close()


def test_postgres_sync_cross_thread_cancel_and_cross_context_close() -> None:
    """Sync cancel() and close() reach pinned transaction clients opened in another thread or context."""
    cluster = FakePostgresCluster()
    pool = FakeSyncPostgresPool(cluster, max_size=2)
    driver = SyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool).connect()
    pinned_holder: list[FakeSyncPostgresClient] = []
    begun = threading.Event()
    release = threading.Event()

    def _open_tx() -> None:
        driver.begin()
        pinned_holder.append(pool.active[0])
        begun.set()
        release.wait(timeout=5.0)

    worker = threading.Thread(target=_open_tx)
    worker.start()
    try:
        assert begun.wait(timeout=5.0)
        assert driver.in_transaction is False
        pinned = pinned_holder[0]
        assert bool(pinned.in_transaction) is True

        driver.cancel()
        assert pinned.cancel_calls == 1

        driver.close()
        assert bool(pinned.in_transaction) is False
        assert pool.active == []
        assert pool.closed is True
    finally:
        release.set()
        worker.join(timeout=5.0)
        cluster.close()


async def test_postgres_async_cross_context_cancel_and_close() -> None:
    """Async cancel() and close() reach pinned transaction clients opened in a sibling context."""
    cluster = FakePostgresCluster()
    pool = FakeAsyncPostgresPool(cluster, max_size=2)
    driver = await AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool).connect()
    try:
        other_ctx = contextvars.copy_context()

        async def _begin_in_other() -> FakeAsyncPostgresClient:
            await driver.begin()
            client: FakeAsyncPostgresClient = pool.active[0]
            return client

        pinned = await asyncio.create_task(_begin_in_other(), context=other_ctx)
        assert driver.in_transaction is False
        assert bool(pinned.in_transaction) is True

        await driver.cancel()
        assert pinned.cancel_calls == 1

        await driver.close()
        assert bool(pinned.in_transaction) is False
        assert pool.active == []
        assert pool.closed is True
    finally:
        cluster.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_postgres_commit_raises_interface_error_after_drain_or_cross_context_close(
    mode: Literal["sync", "async"],
) -> None:
    """commit() raises InterfaceError when the pinned transaction was drained or closed from another context."""
    cluster = FakePostgresCluster()
    pool: Any = (
        FakeSyncPostgresPool(cluster, max_size=2) if mode == "sync" else FakeAsyncPostgresPool(cluster, max_size=2)
    )
    driver_cls: Any = SyncPostgreSQLDriver if mode == "sync" else AsyncPostgreSQLDriver
    driver: Any = await settle(mode, driver_cls(PostgreSQLConfig(), pool=pool).connect())
    try:
        await settle(mode, driver.commit())

        await settle(mode, driver.begin())
        drained_tx, _ = driver._drain_pinned_clients()
        assert len(drained_tx) == 1
        with pytest.raises(InterfaceError, match="closed or detached"):
            await settle(mode, driver.commit())
        await settle(mode, drained_tx[0][0].rollback())
        await settle(mode, driver._release_pooled_client(drained_tx[0][0], evict=True))

        other_ctx = contextvars.copy_context()
        if mode == "sync":
            other_ctx.run(driver.begin)
            driver.close()
            with pytest.raises(InterfaceError, match="closed or detached"):
                other_ctx.run(driver.commit)
        else:
            await asyncio.create_task(driver.begin(), context=other_ctx)
            await driver.close()
            with pytest.raises(InterfaceError, match="closed or detached"):
                await asyncio.create_task(driver.commit(), context=other_ctx)
    finally:
        await settle(mode, pool.close())
        cluster.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("tenant_pinned", [False, True], ids=["owned", "tenant-pinned"])
async def test_postgres_begin_rolls_back_and_evicts_when_closed_during_begin(
    monkeypatch: pytest.MonkeyPatch,
    mode: Literal["sync", "async"],
    tenant_pinned: bool,
) -> None:
    """begin() rolls back and evicts the connection if _closed flips while client.begin() executes."""
    cluster = FakePostgresCluster()
    pool: Any = (
        FakeSyncPostgresPool(cluster, max_size=2) if mode == "sync" else FakeAsyncPostgresPool(cluster, max_size=2)
    )
    driver_cls: Any = SyncPostgreSQLDriver if mode == "sync" else AsyncPostgreSQLDriver
    driver: Any = await settle(mode, driver_cls(PostgreSQLConfig(), pool=pool).connect())
    rollbacks: list[Any] = []
    evicted: list[Any] = []
    try:
        if tenant_pinned:
            tenant_client = await settle(mode, driver._acquire_pool_client())
            driver._update_session_state(tenant_conn=tenant_client)

        if mode == "sync":
            orig_begin = FakeSyncPostgresClient.begin
            orig_rollback = FakeSyncPostgresClient.rollback
            orig_evict = pool.evict

            def _closing_begin(self: FakeSyncPostgresClient) -> None:
                orig_begin(self)
                driver._closed = True

            def _spy_rollback(self: FakeSyncPostgresClient) -> None:
                rollbacks.append(self)
                orig_rollback(self)

            def _spy_evict(client: FakeSyncPostgresClient) -> None:
                evicted.append(client)
                orig_evict(client)

            monkeypatch.setattr(FakeSyncPostgresClient, "begin", _closing_begin)
            monkeypatch.setattr(FakeSyncPostgresClient, "rollback", _spy_rollback)
            monkeypatch.setattr(pool, "evict", _spy_evict)
        else:
            orig_abegin = FakeAsyncPostgresClient.begin
            orig_arollback = FakeAsyncPostgresClient.rollback
            orig_aevict = pool.evict

            async def _closing_abegin(self: FakeAsyncPostgresClient) -> None:
                await orig_abegin(self)
                driver._closed = True

            async def _spy_arollback(self: FakeAsyncPostgresClient) -> None:
                rollbacks.append(self)
                await orig_arollback(self)

            async def _spy_aevict(client: FakeAsyncPostgresClient) -> None:
                evicted.append(client)
                await orig_aevict(client)

            monkeypatch.setattr(FakeAsyncPostgresClient, "begin", _closing_abegin)
            monkeypatch.setattr(FakeAsyncPostgresClient, "rollback", _spy_arollback)
            monkeypatch.setattr(pool, "evict", _spy_aevict)

        with pytest.raises(InterfaceError, match="closed"):
            await settle(mode, driver.begin())

        assert len(rollbacks) == 1
        assert evicted == rollbacks
        assert driver.in_transaction is False
        assert not driver._pinned_tx_clients
        assert not driver._pinned_tenant_clients
        assert pool.active == []
    finally:
        await settle(mode, pool.close())
        cluster.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_postgres_select_one_raw_json_mode_and_execute_with_description_list_names(
    monkeypatch: pytest.MonkeyPatch,
    mode: Literal["sync", "async"],
) -> None:
    """select_one/select_one_or_none forward json_decode_mode='raw' and list_names=True works on fast and checked paths."""
    cluster = FakePostgresCluster()
    pool: Any = (
        FakeSyncPostgresPool(cluster, max_size=2) if mode == "sync" else FakeAsyncPostgresPool(cluster, max_size=2)
    )
    driver_cls: Any = SyncPostgreSQLDriver if mode == "sync" else AsyncPostgreSQLDriver
    driver: Any = await settle(mode, driver_cls(PostgreSQLConfig(), pool=pool).connect())
    seen_kwargs: list[dict[str, Any]] = []
    next_rows: list[list[tuple[Any, ...]]] = [[('{"a":1}',)]]
    checked_calls = 0
    try:
        if mode == "sync":

            def _fail_dicts(*_args: Any, **_kwargs: Any) -> Any:
                raise AssertionError("fetch_dicts must not be called when json_decode_mode is passed")

            def _fake_fetch_rows(_sql: str, _params: Any = (), **kwargs: Any) -> Any:
                seen_kwargs.append(dict(kwargs))
                names: list[str] | tuple[str, ...] = ["payload"] if kwargs.get("list_names") else ("payload",)
                return (list(next_rows[0]), names)

            orig_checked = SyncPostgreSQLDriver._single_call_checked

            def _spy_checked(self: SyncPostgreSQLDriver, *args: Any, **kwargs: Any) -> Any:
                nonlocal checked_calls
                checked_calls += 1
                return orig_checked(self, *args, **kwargs)

            monkeypatch.setattr(pool, "fetch_dicts", _fail_dicts)
            monkeypatch.setattr(pool, "fetch_rows", _fake_fetch_rows)
            monkeypatch.setattr(SyncPostgreSQLDriver, "_single_call_checked", _spy_checked)
        else:

            async def _fail_adicts(*_args: Any, **_kwargs: Any) -> Any:
                raise AssertionError("fetch_dicts must not be called when json_decode_mode is passed")

            async def _fake_afetch_rows(_sql: str, _params: Any = (), **kwargs: Any) -> Any:
                seen_kwargs.append(dict(kwargs))
                names: list[str] | tuple[str, ...] = ["payload"] if kwargs.get("list_names") else ("payload",)
                return (list(next_rows[0]), names)

            orig_achecked = AsyncPostgreSQLDriver._single_call_checked

            async def _spy_achecked(self: AsyncPostgreSQLDriver, *args: Any, **kwargs: Any) -> Any:
                nonlocal checked_calls
                checked_calls += 1
                return await orig_achecked(self, *args, **kwargs)

            monkeypatch.setattr(pool, "fetch_dicts", _fail_adicts)
            monkeypatch.setattr(pool, "fetch_rows", _fake_afetch_rows)
            monkeypatch.setattr(AsyncPostgreSQLDriver, "_single_call_checked", _spy_achecked)

        assert await settle(mode, driver.select_one("SELECT payload", json_decode_mode="raw")) == {"payload": '{"a":1}'}
        assert await settle(mode, driver.select_one_or_none("SELECT payload", json_decode_mode="raw")) == {
            "payload": '{"a":1}'
        }
        next_rows[0] = []
        assert await settle(mode, driver.select_one_or_none("SELECT payload", json_decode_mode="raw")) is None
        assert [kw.get("json_decode_mode") for kw in seen_kwargs] == ["raw", "raw", "raw"]

        seen_kwargs.clear()
        checked_calls = 0
        next_rows[0] = [(1,)]
        assert driver._fast_pool is pool
        fast_rows, fast_names = await settle(mode, driver.execute_with_description("SELECT 1", list_names=True))
        assert fast_rows == [(1,)]
        assert fast_names == ["payload"]
        assert isinstance(fast_names, list)
        assert checked_calls == 0
        assert seen_kwargs[-1]["list_names"] is True

        driver._fast_pool = None
        checked_rows, checked_names = await settle(mode, driver.execute_with_description("SELECT 1", list_names=True))
        assert checked_rows == [(1,)]
        assert checked_names == ["payload"]
        assert isinstance(checked_names, list)
        assert checked_calls == 1
        assert seen_kwargs[-1]["list_names"] is True
    finally:
        await settle(mode, driver.close())
        cluster.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_postgres_contextvar_does_not_grow_across_drivers(mode: Literal["sync", "async"]) -> None:
    """Creating, mutating, and closing many PostgreSQL drivers keeps contextvars HAMT size constant."""
    driver_cls: Any = SyncPostgreSQLDriver if mode == "sync" else AsyncPostgreSQLDriver

    class _NoopPool:
        closed = True

    pool = _NoopPool()
    warmup = driver_cls(PostgreSQLConfig(), pool=pool)
    warmup._set_session_context_entry("app.tenant_id", "warmup")
    await settle(mode, warmup.close())
    baseline_len = len(contextvars.copy_context())
    assert driver_cls._state_var.get() is None

    for idx in range(1000):
        driver = driver_cls(PostgreSQLConfig(), pool=pool)
        driver._set_session_context_entry("app.tenant_id", f"t-{idx}")
        driver._in_transaction = True
        driver._in_transaction = False
        await settle(mode, driver.close())

    assert len(contextvars.copy_context()) == baseline_len
    assert driver_cls._state_var.get() is None

    unclosed = driver_cls(PostgreSQLConfig(), pool=pool)
    unclosed._set_session_context_entry("app.tenant_id", "gc-me")
    del unclosed
    gc.collect()
    sweeper = driver_cls(PostgreSQLConfig(), pool=pool)
    sweeper._set_session_context_entry("app.tenant_id", "sweep")
    assert len(driver_cls._state_var.get() or {}) == 1
    await settle(mode, sweeper.close())
    assert driver_cls._state_var.get() is None
