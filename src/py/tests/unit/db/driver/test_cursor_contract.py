"""Engine-parametrized PEP 249 cursor contract tests and MySQL cursor tests."""

import asyncio
import gc
import json
import socket
import struct
import threading
import uuid
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any, Literal

import msgspec
import pytest

from tests._support import enter_context, settle
from tests._support.sql_adapters.mssql import LoopbackTdsServer
from tests._support.sql_adapters.oracle import reserve_closed_local_port
from tests._support.sql_adapters.spanner import in_process_spanner_wire_server
from tests.unit.db.adapters.postgres._doubles.wire import (
    CLIENT_FACTORIES as PG_CLIENT_FACTORIES,
)
from tests.unit.db.adapters.postgres._doubles.wire import (
    auth_ok_and_ready as pg_auth_ok_and_ready,
)
from tests.unit.db.adapters.postgres._doubles.wire import (
    data_row_text as pg_data_row_text,
)
from tests.unit.db.adapters.postgres._doubles.wire import (
    extract_sql_from_frames as pg_extract_sql,
)
from tests.unit.db.adapters.postgres._doubles.wire import (
    frame as pg_frame,
)
from tests.unit.db.adapters.postgres._doubles.wire import (
    read_startup as pg_read_startup,
)
from tests.unit.db.adapters.postgres._doubles.wire import (
    read_until_sync_or_query as pg_read_until_sync,
)
from tests.unit.db.adapters.postgres._doubles.wire import (
    row_desc as pg_row_desc,
)
from tests.unit.db.adapters.postgres._doubles.wire import (
    run_loopback_pg,
)
from vertebra.db import (
    ConnectionFailure,
    IntegrityError,
    InterfaceError,
    NotSupportedError,
    ProgrammingError,
    dbapi,
)
from vertebra.db.adapters.bigquery._native import AsyncBigQueryClient, SyncBigQueryClient
from vertebra.db.adapters.duckdb._native import AsyncDuckDBClient, SyncDuckDBClient
from vertebra.db.adapters.mssql._native import AsyncMSSQLClient, SyncMSSQLClient
from vertebra.db.adapters.mysql import AsyncMySQLDriver, MySQLConfig, SyncMySQLDriver
from vertebra.db.adapters.mysql._native import (
    AsyncMySQLClient,
    AsyncMySQLCursor,
    MySQLWireTestServer,
    SyncMySQLClient,
    SyncMySQLCursor,
    compile_binds,
)
from vertebra.db.adapters.oracle._native import AsyncOracleClient, SyncOracleClient
from vertebra.db.adapters.spanner import SpannerCore
from vertebra.db.adapters.spanner._native import AsyncSpannerClient, SyncSpannerClient
from vertebra.db.adapters.sqlite._native import AsyncSQLiteClient, SyncSQLiteClient

ALL_ENGINES: tuple[str, ...] = (
    "mssql",
    "mysql",
    "oracle",
    "duckdb",
    "sqlite",
    "bigquery",
    "spanner",
    "postgres",
)
ROW_DRAIN_ENGINES: tuple[str, ...] = (
    "mssql",
    "mysql",
    "duckdb",
    "sqlite",
    "bigquery",
    "spanner",
    "postgres",
)
LAZY_BEGIN_ENGINES: tuple[str, ...] = (
    "mssql",
    "mysql",
    "oracle",
    "duckdb",
    "sqlite",
    "spanner",
    "postgres",
)
MODES: tuple[Literal["sync", "async"], ...] = ("sync", "async")


class _ContractBigQueryServer:
    """Minimal BigQuery REST v2 loopback server with fast shutdown polling."""

    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                _ = (format, args)

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
                body = json.loads(raw) if raw else {}
                parent.requests.append({"path": self.path, "body": body})
                payload: dict[str, Any] = {
                    "jobComplete": True,
                    "jobReference": {"projectId": "test-proj", "jobId": "bq-contract-job", "location": "US"},
                    "schema": {
                        "fields": [
                            {"name": "n", "type": "INT64", "mode": "REQUIRED"},
                        ]
                    },
                    "rows": [{"f": [{"v": str(idx)}]} for idx in (1, 2, 3, 4, 5)],
                    "totalRows": "5",
                }
                encoded = json.dumps(payload).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

        self._server = HTTPServer(("127.0.0.1", 0), Handler)
        self.rest_endpoint = f"http://127.0.0.1:{self._server.server_port}"
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        self._thread.start()

    def close(self) -> None:
        """Shut down the loopback HTTP server."""
        self._server.shutdown()
        self._server.server_close()


def _pg_extended_ok(
    cols: tuple[tuple[str, int, int], ...],
    rows: Sequence[tuple[bytes | None, ...]],
    tag: bytes,
    tx_status: bytes = b"I",
    *,
    is_simple: bool = False,
) -> bytes:
    """Encode a minimal PostgreSQL extended or simple query reply sequence."""
    parts: list[bytes] = []
    if is_simple:
        if cols:
            parts.append(pg_row_desc(cols))
            parts.extend(pg_data_row_text(row) for row in rows)
        parts.append(pg_frame(b"C", tag + b"\x00"))
        parts.append(pg_frame(b"Z", tx_status))
        return b"".join(parts)
    parts.append(pg_frame(b"1", b""))
    parts.append(pg_frame(b"t", struct.pack("!h", 0)))
    parts.append(pg_row_desc(cols) if cols else pg_frame(b"n", b""))
    parts.append(pg_frame(b"2", b""))
    parts.append(pg_row_desc(cols) if cols else pg_frame(b"n", b""))
    parts.extend(pg_data_row_text(row) for row in rows)
    parts.append(pg_frame(b"C", tag + b"\x00"))
    parts.append(pg_frame(b"3", b""))
    parts.append(pg_frame(b"Z", tx_status))
    return b"".join(parts)


class _CursorFixture:
    """Uniform handle wrapping one native engine client and its backing server."""

    def __init__(
        self,
        engine: str,
        mode: Literal["sync", "async"],
        client: Any,
        *,
        select_sql: str,
        dml_sql: str,
        empty_many_sql: str,
        cursor_kwargs: dict[str, Any] | None = None,
        server: Any = None,
        pg_commands: list[str] | None = None,
    ) -> None:
        self.engine = engine
        self.mode = mode
        self.client = client
        self.select_sql = select_sql
        self.dml_sql = dml_sql
        self.empty_many_sql = empty_many_sql
        self.cursor_kwargs = cursor_kwargs or {}
        self.server = server
        self.pg_commands = pg_commands if pg_commands is not None else []


@asynccontextmanager
async def _open_cursor_fixture(
    engine: str,
    mode: Literal["sync", "async"],
    *,
    connect: bool = False,
) -> AsyncIterator[_CursorFixture]:
    """Open a native client for ``engine`` in ``mode`` and tear down resources cleanly."""
    if engine == "sqlite":
        client: Any = SyncSQLiteClient(":memory:") if mode == "sync" else AsyncSQLiteClient(":memory:")
        try:
            await settle(mode, client.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)"))
            yield _CursorFixture(
                engine,
                mode,
                client,
                select_sql="SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5",
                dml_sql="INSERT INTO items VALUES (1)",
                empty_many_sql="INSERT INTO items VALUES (?)",
            )
        finally:
            await settle(mode, client.close())
        return

    if engine == "duckdb":
        client = (
            SyncDuckDBClient(":memory:", threads=1, max_connections=1)
            if mode == "sync"
            else AsyncDuckDBClient(":memory:", threads=1, max_connections=1)
        )
        try:
            await settle(mode, client.execute("CREATE TABLE items (id INTEGER)"))
            yield _CursorFixture(
                engine,
                mode,
                client,
                select_sql="SELECT i AS n FROM range(1, 6) t(i) ORDER BY i",
                dml_sql="INSERT INTO items VALUES (1)",
                empty_many_sql="INSERT INTO items VALUES (?)",
            )
        finally:
            await settle(mode, client.close())
        return

    if engine == "mssql":
        server = LoopbackTdsServer()
        client = SyncMSSQLClient(server.dsn) if mode == "sync" else AsyncMSSQLClient(server.dsn)
        try:
            yield _CursorFixture(
                engine,
                mode,
                client,
                select_sql="SELECT_ITEMS",
                dml_sql="INSERT INTO #lazy_t VALUES (1)",
                empty_many_sql="INSERT INTO #lazy_t VALUES (?)",
                server=server,
            )
        finally:
            await settle(mode, client.close())
            server.close()
        return

    if engine == "mysql":
        mysql_srv = MySQLWireTestServer()
        client = SyncMySQLClient(mysql_srv.dsn) if mode == "sync" else AsyncMySQLClient(mysql_srv.dsn)
        try:
            cur = client.cursor()
            await settle(mode, cur.execute("CREATE TEMPORARY TABLE c_items (id INT AUTO_INCREMENT PRIMARY KEY, v INT)"))
            await settle(
                mode,
                cur.executemany("INSERT INTO c_items (v) VALUES (?)", [(1,), (2,), (3,), (4,), (5,)]),
            )
            await settle(mode, cur.close())
            yield _CursorFixture(
                engine,
                mode,
                client,
                select_sql="SELECT v FROM c_items ORDER BY id",
                dml_sql="INSERT INTO c_items (v) VALUES (1)",
                empty_many_sql="INSERT INTO c_items (v) VALUES (?)",
                server=mysql_srv,
            )
        finally:
            await settle(mode, client.close())
            mysql_srv.close()
        return

    if engine == "oracle":
        client_cls: Any = SyncOracleClient if mode == "sync" else AsyncOracleClient
        client = client_cls(
            host="127.0.0.1",
            port=reserve_closed_local_port(),
            service_name="FREEPDB1",
            user="hr",
            password="test-token-placeholder",
            connect_timeout=0.25,
        )
        try:
            yield _CursorFixture(
                engine,
                mode,
                client,
                select_sql="SELECT 1 FROM dual",
                dml_sql="INSERT INTO t VALUES (1)",
                empty_many_sql="INSERT INTO t (id) VALUES (:1)",
            )
        finally:
            await settle(mode, client.close())
        return

    if engine == "bigquery":
        bq_srv = _ContractBigQueryServer()
        client = (
            SyncBigQueryClient(
                project_id="test-proj",
                rest_endpoint=bq_srv.rest_endpoint,
                storage_endpoint="http://127.0.0.1:9",
            )
            if mode == "sync"
            else AsyncBigQueryClient(
                project_id="test-proj",
                rest_endpoint=bq_srv.rest_endpoint,
                storage_endpoint="http://127.0.0.1:9",
            )
        )
        try:
            yield _CursorFixture(
                engine,
                mode,
                client,
                select_sql="SELECT n FROM items",
                dml_sql="UPDATE items SET n = 1",
                empty_many_sql="UPDATE items SET n = 1",
                server=bq_srv,
            )
        finally:
            client.close()
            bq_srv.close()
        return

    if engine == "spanner":
        with in_process_spanner_wire_server() as (endpoint, admin_endpoint, handler):
            client_cls = SyncSpannerClient if mode == "sync" else AsyncSpannerClient
            client = client_cls(
                database="projects/p/instances/i/databases/d",
                endpoint=endpoint,
                admin_endpoint=admin_endpoint,
            )
            try:
                yield _CursorFixture(
                    engine,
                    mode,
                    client,
                    select_sql="SELECT n FROM t WHERE MULTI_ROWS",
                    dml_sql="UPDATE t SET v = 1 WHERE true",
                    empty_many_sql="INSERT INTO t (id) VALUES (@a)",
                    cursor_kwargs={"param_encoder": SpannerCore.encode_parameters_json},
                    server=handler,
                )
            finally:
                client.close()
        return

    pg_commands: list[str] = []

    def _serve_pg(conn: socket.socket) -> None:
        pg_read_startup(conn)
        conn.sendall(pg_auth_ok_and_ready())
        tx_status = b"I"
        prepared: dict[bytes, str] = {}
        while True:
            try:
                frames = pg_read_until_sync(conn)
            except (EOFError, OSError):
                break
            if any(tag == b"X" for tag, _ in frames):
                break
            is_simple = any(tag == b"Q" for tag, _ in frames)
            sql = pg_extract_sql(frames, prepared)
            pg_commands.append(sql)
            upper = sql.upper()
            if upper == "BEGIN":
                tx_status = b"T"
                conn.sendall(_pg_extended_ok((), [], b"BEGIN", tx_status, is_simple=is_simple))
            elif upper == "ROLLBACK":
                tx_status = b"I"
                conn.sendall(_pg_extended_ok((), [], b"ROLLBACK", tx_status, is_simple=is_simple))
            elif upper == "COMMIT":
                tx_status = b"I"
                conn.sendall(_pg_extended_ok((), [], b"COMMIT", tx_status, is_simple=is_simple))
            elif upper.startswith("SELECT"):
                rows = [(str(idx).encode(),) for idx in (1, 2, 3, 4, 5)]
                conn.sendall(_pg_extended_ok((("n", 23, 0),), rows, b"SELECT 5", tx_status))
            else:
                conn.sendall(_pg_extended_ok((), [], b"INSERT 0 1", tx_status))

    if connect:
        port, thread, _errors, _ = run_loopback_pg(_serve_pg)
        client = PG_CLIENT_FACTORIES[mode](port, connect_timeout=0.5)
        await settle(mode, client.connect())
        try:
            yield _CursorFixture(
                engine,
                mode,
                client,
                select_sql="SELECT n FROM seq",
                dml_sql="INSERT INTO t VALUES (1)",
                empty_many_sql="INSERT INTO t VALUES (%s)",
                pg_commands=pg_commands,
            )
        finally:
            await settle(mode, client.close())
            thread.join(timeout=2.0)
        return

    client = PG_CLIENT_FACTORIES[mode](1, connect_timeout=0.25)
    try:
        yield _CursorFixture(
            engine,
            mode,
            client,
            select_sql="SELECT n FROM seq",
            dml_sql="INSERT INTO t VALUES (1)",
            empty_many_sql="INSERT INTO t VALUES (%s)",
            pg_commands=pg_commands,
        )
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize("engine", ALL_ENGINES)
@pytest.mark.parametrize("mode", MODES)
async def test_cursor_fresh_defaults_and_empty_draining(
    engine: str,
    mode: Literal["sync", "async"],
) -> None:
    """Every native cursor starts with PEP 249 defaults and empty fetch results."""
    async with _open_cursor_fixture(engine, mode) as fx:
        cur = fx.client.cursor(**fx.cursor_kwargs)
        try:
            desc = cur.description
            assert desc is None
            assert cur.rowcount == -1
            last_id = cur.lastrowid
            assert last_id is None
            assert cur.arraysize == 1
            assert await settle(mode, cur.fetchone()) is None
            assert await settle(mode, cur.fetchmany()) == []
            assert await settle(mode, cur.fetchmany(0)) == []
            assert await settle(mode, cur.fetchall()) == []
        finally:
            await settle(mode, cur.close())


@pytest.mark.parametrize("engine", ALL_ENGINES)
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("bad_arraysize", [0, -1])
async def test_cursor_invalid_arraysize_and_fetchmany_raise_programming_error(
    engine: str,
    mode: Literal["sync", "async"],
    bad_arraysize: int,
) -> None:
    """Non-positive arraysize and negative fetchmany size raise ProgrammingError across all engines."""
    async with _open_cursor_fixture(engine, mode) as fx:
        cur = fx.client.cursor(**fx.cursor_kwargs)
        try:
            with pytest.raises(ProgrammingError) as arr_exc:
                cur.arraysize = bad_arraysize
            assert isinstance(arr_exc.value, dbapi.ProgrammingError)
            assert cur.arraysize == 1
            with pytest.raises(ProgrammingError) as fetch_exc:
                await settle(mode, cur.fetchmany(-1))
            assert isinstance(fetch_exc.value, dbapi.ProgrammingError)
        finally:
            await settle(mode, cur.close())


@pytest.mark.parametrize("engine", ROW_DRAIN_ENGINES)
@pytest.mark.parametrize("mode", MODES)
async def test_cursor_fetch_draining_order_and_arraysize(
    engine: str,
    mode: Literal["sync", "async"],
) -> None:
    """fetchone, fetchmany, and fetchall drain rows in order and honor arraysize and fetchmany(0)."""
    async with _open_cursor_fixture(engine, mode, connect=True) as fx:
        cur = fx.client.cursor(**fx.cursor_kwargs)
        try:
            assert await settle(mode, cur.execute(fx.select_sql)) is cur
            desc = cur.description
            assert desc is not None
            assert all(len(col) == 7 for col in desc)

            if engine == "mssql":
                expected: list[tuple[Any, ...]] = [(1, "alpha"), (2, "beta")]
                assert await settle(mode, cur.fetchmany(0)) == []
                assert await settle(mode, cur.fetchone()) == expected[0]
                cur.arraysize = 2
                assert cur.arraysize == 2
                assert await settle(mode, cur.fetchmany()) == [expected[1]]
                assert await settle(mode, cur.fetchone()) is None
                assert await settle(mode, cur.fetchall()) == []
            else:
                assert await settle(mode, cur.fetchmany(0)) == []
                assert await settle(mode, cur.fetchone()) == (1,)
                cur.arraysize = 2
                assert cur.arraysize == 2
                assert await settle(mode, cur.fetchmany()) == [(2,), (3,)]
                assert await settle(mode, cur.fetchmany(1)) == [(4,)]
                assert await settle(mode, cur.fetchall()) == [(5,)]
                assert await settle(mode, cur.fetchone()) is None
                assert await settle(mode, cur.fetchmany()) == []
                assert await settle(mode, cur.fetchall()) == []
        finally:
            await settle(mode, cur.close())


@pytest.mark.parametrize("engine", ALL_ENGINES)
@pytest.mark.parametrize("mode", MODES)
async def test_cursor_executemany_empty_is_noop(
    engine: str,
    mode: Literal["sync", "async"],
) -> None:
    """Executemany with an empty sequence returns self, clears description, and reports rowcount 0."""
    async with _open_cursor_fixture(engine, mode, connect=(engine == "postgres")) as fx:
        cur = fx.client.cursor(**fx.cursor_kwargs)
        try:
            if engine == "bigquery":
                before = len(fx.server.requests)
            elif engine == "mysql":
                before = fx.server.execute_count
            elif engine == "spanner":
                before = fx.server.rpc_count
            else:
                before = 0
            ret = await settle(mode, cur.executemany(fx.empty_many_sql, []))
            assert ret is cur
            desc = cur.description
            assert desc is None
            assert cur.rowcount == 0
            if engine == "bigquery":
                assert len(fx.server.requests) == before
            elif engine == "mysql":
                assert fx.server.execute_count == before
            elif engine == "spanner":
                assert fx.server.rpc_count == before
        finally:
            await settle(mode, cur.close())


@pytest.mark.parametrize("engine", ALL_ENGINES)
@pytest.mark.parametrize("mode", MODES)
async def test_cursor_close_idempotent_and_rejects_subsequent_calls(
    engine: str,
    mode: Literal["sync", "async"],
) -> None:
    """close() is idempotent and subsequent operations raise InterfaceError across all engines."""
    async with _open_cursor_fixture(engine, mode) as fx:
        cur = fx.client.cursor(**fx.cursor_kwargs)
        await settle(mode, cur.close())
        await settle(mode, cur.close())
        for method, args in (
            ("execute", (fx.select_sql,)),
            ("executemany", (fx.empty_many_sql, [(1,)])),
            ("fetchone", ()),
            ("fetchmany", ()),
            ("fetchall", ()),
        ):
            with pytest.raises(InterfaceError) as exc_info:
                await settle(mode, getattr(cur, method)(*args))
            assert isinstance(exc_info.value, dbapi.InterfaceError)


@pytest.mark.parametrize("engine", ALL_ENGINES)
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("raise_exc", [False, True])
async def test_cursor_context_manager_closes_and_propagates(
    engine: str,
    mode: Literal["sync", "async"],
    raise_exc: bool,
) -> None:
    """Sync and async cursor context managers yield self, close on exit, and propagate exceptions."""
    async with _open_cursor_fixture(engine, mode) as fx:
        cur = fx.client.cursor(**fx.cursor_kwargs)
        if raise_exc:
            with pytest.raises(RuntimeError, match="boom"):
                async with enter_context(mode, cur) as entered:
                    assert entered is cur
                    raise RuntimeError("boom")
        else:
            async with enter_context(mode, cur) as entered:
                assert entered is cur
        with pytest.raises(InterfaceError):
            await settle(mode, cur.fetchone())
        exit_fn = cur.__exit__ if mode == "sync" else cur.__aexit__
        exit_res = await settle(mode, exit_fn(None, None, None))
        if engine == "sqlite" and mode == "async":
            assert exit_res is None
        else:
            assert exit_res is False


@pytest.mark.parametrize("engine", LAZY_BEGIN_ENGINES)
@pytest.mark.parametrize("mode", MODES)
async def test_cursor_lazy_begin_defers_transaction_start(
    engine: str,
    mode: Literal["sync", "async"],
) -> None:
    """lazy_begin=True defers transaction creation until the first statement executes."""
    async with _open_cursor_fixture(engine, mode, connect=(engine == "postgres")) as fx:
        cur = fx.client.cursor(lazy_begin=True, **fx.cursor_kwargs)
        try:
            if engine == "spanner":
                assert fx.server.rpc_count == 0
                await settle(mode, cur.execute(fx.dml_sql))
                assert fx.server.sql_requests[-1].transaction._pb.WhichOneof("selector") == "begin"
            elif engine == "postgres":
                assert fx.pg_commands == []
                await settle(mode, cur.execute(fx.dml_sql))
                assert fx.pg_commands[0].upper() == "BEGIN"
                await settle(mode, fx.client.rollback())
            elif engine == "oracle":
                in_tx_before = fx.client.in_transaction
                assert in_tx_before is False
                with pytest.raises(ConnectionFailure):
                    await settle(mode, cur.execute(fx.dml_sql))
                in_tx_after = fx.client.in_transaction
                assert in_tx_after is True
                await settle(mode, fx.client.rollback())
                in_tx_done = fx.client.in_transaction
                assert in_tx_done is False
            else:
                in_tx_before = fx.client.in_transaction
                assert in_tx_before is False
                await settle(mode, cur.execute(fx.dml_sql))
                in_tx_after = fx.client.in_transaction
                assert in_tx_after is True
                await settle(mode, fx.client.rollback())
                in_tx_done = fx.client.in_transaction
                assert in_tx_done is False
        finally:
            await settle(mode, cur.close())


@pytest.mark.parametrize("mode", MODES)
async def test_bigquery_cursor_rejects_lazy_begin(mode: Literal["sync", "async"]) -> None:
    """BigQuery cursors reject lazy_begin=True with NotSupportedError without network I/O."""
    async with _open_cursor_fixture("bigquery", mode) as fx:
        with pytest.raises(NotSupportedError):
            fx.client.cursor(lazy_begin=True)
        assert fx.server.requests == []


@pytest.mark.parametrize(
    ("sql", "params", "expected_sql", "expected_params"),
    [
        ("SELECT :a", {"a": 1}, "SELECT ?", (1,)),
        ("SELECT %(a)s, :b", {"a": 1, "b": "x"}, "SELECT ?, ?", (1, "x")),
        ("SELECT ? + ?", (1, 2), "SELECT ? + ?", (1, 2)),
        ("SELECT 1", None, "SELECT 1", ()),
        (
            "SELECT :u",
            {"u": uuid.UUID("12345678-1234-5678-1234-567812345678")},
            "SELECT ?",
            ("12345678-1234-5678-1234-567812345678",),
        ),
        ("SELECT :b", {"b": bytearray(b"hi")}, "SELECT ?", (b"hi",)),
    ],
)
def test_mysql_cursor_compile_binds(
    sql: str,
    params: Any,
    expected_sql: str,
    expected_params: tuple[Any, ...],
) -> None:
    """Verify compile_binds rewrites named placeholders and coerces bind values for MySQL."""
    out_sql, out_params = compile_binds(sql, params)
    assert out_sql == expected_sql
    assert out_params == expected_params


@pytest.mark.parametrize("mode", MODES)
async def test_mysql_cursor_wire_matrix_and_concurrent_guard(mode: Literal["sync", "async"]) -> None:
    """Verify MySQL cursor DML, lastrowid, named/positional binds, errors, and async in-flight guard."""
    mysql_srv = MySQLWireTestServer()
    client: Any = SyncMySQLClient(mysql_srv.dsn) if mode == "sync" else AsyncMySQLClient(mysql_srv.dsn)
    cursor_cls: type[Any] = SyncMySQLCursor if mode == "sync" else AsyncMySQLCursor
    table = "t" if mode == "sync" else "at_t"
    pk_table = "pk_t" if mode == "sync" else "apk_t"
    try:
        cur = client.cursor()
        assert isinstance(cur, cursor_cls)
        assert await settle(mode, cur.execute("SELECT 2 AS a, 'x' AS b")) is cur
        assert await settle(mode, cur.fetchall()) == [(2, "x")]
        desc = cur.description
        assert desc is not None
        assert [col[0] for col in desc] == ["a", "b"]
        assert all(len(col) == 7 and col[2:] == (None, None, None, None, None) for col in desc)

        await settle(mode, cur.execute(f"CREATE TEMPORARY TABLE {table} (id INT AUTO_INCREMENT PRIMARY KEY, v INT)"))
        ddl_desc = cur.description
        assert ddl_desc is None
        assert await settle(mode, cur.fetchall()) == []

        await settle(mode, cur.execute(f"INSERT INTO {table} (v) VALUES (?)", (10,)))
        assert cur.rowcount == 1
        last_id = cur.lastrowid
        assert last_id is not None and last_id >= 1

        await settle(mode, cur.execute(f"INSERT INTO {table} (v) VALUES (?)", (20,)))
        assert cur.rowcount == 1

        await settle(mode, cur.execute(f"UPDATE {table} SET v = ? WHERE v >= ?", (99, 10)))
        assert cur.rowcount == 2
        upd_lastrowid = cur.lastrowid
        assert upd_lastrowid is None

        await settle(mode, cur.execute(f"SELECT v FROM {table} WHERE v = -1"))
        empty_desc = cur.description
        assert empty_desc is not None
        assert await settle(mode, cur.fetchall()) == []

        await settle(mode, cur.execute("SELECT ? AS a, ? AS b", (1, 2)))
        assert await settle(mode, cur.fetchall()) == [(1, 2)]

        await settle(mode, cur.execute("SELECT :a AS a, :b AS b", {"a": 1, "b": 2}))
        assert await settle(mode, cur.fetchall()) == [(1, 2)]

        await settle(mode, cur.executemany(f"INSERT INTO {table} (v) VALUES (?)", [(101,), (102,), (103,)]))
        assert cur.rowcount == 3
        many_desc = cur.description
        assert many_desc is None

        await settle(mode, cur.execute(f"SELECT v FROM {table} ORDER BY id"))
        cur.arraysize = 2
        first_batch = await settle(mode, cur.fetchmany())
        assert len(first_batch) == 2
        assert await settle(mode, cur.fetchone()) is not None
        remaining = await settle(mode, cur.fetchall())
        assert len(first_batch) + 1 + len(remaining) == 5

        await settle(mode, cur.execute(f"CREATE TEMPORARY TABLE {pk_table} (id INT PRIMARY KEY, v INT)"))
        await settle(mode, cur.execute(f"INSERT INTO {pk_table} (id, v) VALUES (?, ?)", (1, 10)))
        await settle(mode, cur.execute("SELECT 1 AS ok"))
        ok_desc = cur.description
        assert ok_desc is not None
        with pytest.raises(IntegrityError):
            await settle(mode, cur.execute(f"INSERT INTO {pk_table} (id, v) VALUES (?, ?)", (1, 20)))
        err_desc = cur.description
        assert err_desc is None
        assert cur.rowcount == -1
        err_lastrowid = cur.lastrowid
        assert err_lastrowid is None

        await settle(mode, cur.execute("SELECT 1 AS ok"))
        with pytest.raises(ProgrammingError):
            await settle(mode, cur.execute("SELEC 1"))
        syntax_desc = cur.description
        assert syntax_desc is None
        assert cur.rowcount == -1
        syntax_lastrowid = cur.lastrowid
        assert syntax_lastrowid is None

        with pytest.raises(InterfaceError):
            await settle(mode, cur.execute("SELECT ?", "not-a-sequence"))

        if mode == "async":
            pending = cur.execute("SELECT 1 AS a")
            with pytest.raises(InterfaceError, match="cursor is already executing"):
                cur.execute("SELECT 2 AS b")
            await pending
            assert await cur.fetchall() == [(1,)]

        await settle(mode, cur.close())
    finally:
        await settle(mode, client.close())
        mysql_srv.close()


@pytest.mark.parametrize("mode", MODES)
async def test_mysql_cursor_lazy_begin_and_lease_lifecycle(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async MySQL lazy_begin transactions and lease attachment/release/GC drop."""
    mysql_srv = MySQLWireTestServer()
    client_cls: Any = SyncMySQLClient if mode == "sync" else AsyncMySQLClient
    table_name = "lb_t" if mode == "sync" else "alb_t"
    client = client_cls(mysql_srv.dsn)
    try:
        default_cur = client.cursor()
        await settle(
            mode, default_cur.execute(f"CREATE TEMPORARY TABLE {table_name} (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
        )
        in_tx = client.in_transaction
        assert in_tx is False
        await settle(mode, default_cur.execute(f"INSERT INTO {table_name} (v) VALUES (?)", (1,)))
        in_tx = client.in_transaction
        assert in_tx is False
        await settle(mode, default_cur.close())

        tx_cur = client.cursor(lazy_begin=True)
        await settle(mode, tx_cur.execute(f"INSERT INTO {table_name} (v) VALUES (?)", (2,)))
        in_tx = client.in_transaction
        assert in_tx is True
        await settle(mode, client.rollback())
        in_tx = client.in_transaction
        assert in_tx is False

        check_cur = client.cursor()
        await settle(mode, check_cur.execute(f"SELECT v FROM {table_name} ORDER BY id"))
        assert await settle(mode, check_cur.fetchall()) == [(1,)]
        await settle(mode, check_cur.close())

        await settle(mode, tx_cur.execute(f"INSERT INTO {table_name} (v) VALUES (?)", (3,)))
        in_tx = client.in_transaction
        assert in_tx is True
        await settle(mode, client.commit())
        in_tx = client.in_transaction
        assert in_tx is False

        await settle(mode, tx_cur.execute(f"INSERT INTO {table_name} (v) VALUES (?)", (4,)))
        in_tx = client.in_transaction
        assert in_tx is True
        await settle(mode, client.commit())
        in_tx = client.in_transaction
        assert in_tx is False

        await settle(mode, tx_cur.execute(f"SELECT v FROM {table_name} ORDER BY id"))
        assert await settle(mode, tx_cur.fetchall()) == [(1,), (3,), (4,)]
        await settle(mode, client.rollback())

        calls: list[str] = []
        client.attach_lease(lambda: calls.append("first"))
        client.release_lease()
        client.release_lease()
        assert calls == ["first"]

        client.attach_lease(lambda: calls.append("second"))
        client.attach_lease(lambda: calls.append("third"))
        assert calls == ["first", "second"]

        await settle(mode, client.close())
        assert calls == ["first", "second", "third"]

        with pytest.raises(ConnectionFailure):
            await settle(mode, tx_cur.execute("SELECT 1"))
        assert tx_cur.description is None
        assert tx_cur.rowcount == -1
        assert tx_cur.lastrowid is None

        drop_calls: list[int] = []
        ephemeral = client_cls(mysql_srv.dsn)
        ephemeral.attach_lease(lambda: drop_calls.append(1))
        del ephemeral
        gc.collect()
        assert drop_calls == [1]
    finally:
        await settle(mode, client.close())
        mysql_srv.close()


@pytest.mark.parametrize("method", ["fetchone", "fetchmany", "fetchall", "close"])
def test_mysql_async_cursor_ready_methods_complete_without_loop(method: str) -> None:
    """Verify AsyncMySQLCursor fetch and close methods finish on the first __await__ step without a loop."""
    mysql_srv = MySQLWireTestServer()
    client = AsyncMySQLClient(mysql_srv.dsn)
    cur = client.cursor()

    async def _execute() -> None:
        await cur.execute("SELECT 2 AS a, 'x' AS b")

    async def _close_client() -> None:
        await client.close()

    try:
        asyncio.run(_execute())
        step = getattr(cur, method)().__await__()
        with pytest.raises(StopIteration) as exc_info:
            next(step)
        expected: dict[str, Any] = {
            "fetchone": (2, "x"),
            "fetchmany": [(2, "x")],
            "fetchall": [(2, "x")],
            "close": None,
        }
        assert exc_info.value.value == expected[method]
    finally:
        asyncio.run(_close_client())
        mysql_srv.close()


async def test_mysql_async_cursor_state_errors_raise_on_await() -> None:
    """Verify AsyncMySQLCursor state errors raise when awaited."""
    mysql_srv = MySQLWireTestServer()
    client = AsyncMySQLClient(mysql_srv.dsn)
    try:
        cur = client.cursor()
        assert await cur.fetchall() == []
        await cur.execute("SELECT 1 AS a")
        with pytest.raises(ProgrammingError):
            await cur.fetchmany(-1)
        await cur.close()
        with pytest.raises(InterfaceError):
            await cur.fetchone()
    finally:
        await client.close()
        mysql_srv.close()


@pytest.mark.parametrize("params", [(), [], {}])
async def test_mysql_async_cursor_empty_container_matches_no_parameters(
    params: tuple[()] | list[Any] | dict[str, Any],
) -> None:
    """Verify empty exact parameter containers bind identically to omitted parameters on MySQL."""
    mysql_srv = MySQLWireTestServer()
    client = AsyncMySQLClient(mysql_srv.dsn)
    try:
        cur = client.cursor()
        await cur.execute("SELECT 1 AS a", params)
        assert await cur.fetchall() == [(1,)]
    finally:
        await client.close()
        mysql_srv.close()


class _MySQLSchemaRow(msgspec.Struct, frozen=True):
    a: int
    b: str = ""


@pytest.mark.parametrize("mode", MODES)
async def test_mysql_driver_native_cursor_query_matrix(mode: Literal["sync", "async"]) -> None:
    """Verify SyncMySQLDriver and AsyncMySQLDriver execute all query methods through the native cursor."""
    mysql_srv = MySQLWireTestServer()
    cfg = MySQLConfig.from_url(mysql_srv.dsn)
    driver: Any = SyncMySQLDriver(cfg) if mode == "sync" else AsyncMySQLDriver(cfg)
    cursor_cls: type[Any] = SyncMySQLCursor if mode == "sync" else AsyncMySQLCursor
    try:
        cur = driver.cursor()
        assert isinstance(cur, cursor_cls)
        await settle(mode, cur.close())

        lazy_cur = driver.cursor(lazy_begin=True)
        assert isinstance(lazy_cur, cursor_cls)
        await settle(mode, lazy_cur.close())

        assert await settle(mode, driver.select("SELECT 1 AS a")) == [{"a": 1}]
        assert await settle(mode, driver.select("SELECT 1 AS a", schema_type=_MySQLSchemaRow)) == [
            _MySQLSchemaRow(a=1, b="")
        ]
        assert await settle(mode, driver.select("SELECT :a AS a", {"a": 5})) == [{"a": 5}]

        await settle(
            mode,
            driver.execute("CREATE TABLE t13_items (id INT AUTO_INCREMENT PRIMARY KEY, label VARCHAR(64) NOT NULL)"),
        )
        assert await settle(mode, driver.execute("INSERT INTO t13_items (label) VALUES (?)", ("first",))) == 1
        first_id = driver.lastrowid
        assert first_id is not None and first_id >= 1

        assert await settle(mode, driver.execute("INSERT INTO t13_items (label) VALUES (?)", ("second",))) == 1
        second_id = driver.lastrowid
        assert second_id is not None and second_id > first_id

        assert await settle(mode, driver.execute("UPDATE t13_items SET label = ?", ("updated",))) == 2
        assert await settle(
            mode,
            driver.execute_with_description("SELECT id AS a, label AS b FROM t13_items ORDER BY id"),
        ) == ([(first_id, "updated"), (second_id, "updated")], ("a", "b"))
        assert await settle(mode, driver.execute_tuples("SELECT id AS a, label AS b FROM t13_items ORDER BY id")) == [
            (first_id, "updated"),
            (second_id, "updated"),
        ]
        assert await settle(
            mode,
            driver.select("SELECT id AS a, label AS b FROM t13_items ORDER BY id", schema_type=_MySQLSchemaRow),
        ) == [
            _MySQLSchemaRow(a=first_id, b="updated"),
            _MySQLSchemaRow(a=second_id, b="updated"),
        ]
        assert await settle(
            mode,
            driver.execute_with_description("SELECT id AS a, label AS b FROM t13_items WHERE id = ?", (999,)),
        ) == ([], ("a", "b"))
        assert (
            await settle(
                mode,
                driver.execute_many("INSERT INTO t13_items (label) VALUES (?)", [("m1",), ("m2",), ("m3",)]),
            )
            == 3
        )

        assert await settle(
            mode, driver.select_one("SELECT id AS a, label AS b FROM t13_items ORDER BY id LIMIT 1")
        ) == {
            "a": first_id,
            "b": "updated",
        }
        assert await settle(
            mode,
            driver.select_one(
                "SELECT id AS a, label AS b FROM t13_items ORDER BY id LIMIT 1",
                schema_type=_MySQLSchemaRow,
            ),
        ) == _MySQLSchemaRow(a=first_id, b="updated")
        assert await settle(mode, driver.select_one_or_none("SELECT id FROM t13_items WHERE id = ?", (999,))) is None
        assert len(await settle(mode, driver.select_many("SELECT id, label FROM t13_items ORDER BY id", size=2))) == 2
        assert await settle(mode, driver.select_value("SELECT COUNT(*) FROM t13_items", value_type=int)) == 5
        assert await settle(mode, driver.select_value_or_none("SELECT id FROM t13_items WHERE id = ?", (999,))) is None

        limited_rows, total = await settle(
            mode,
            driver.select_with_total("SELECT id, label FROM t13_items ORDER BY id LIMIT 2"),
        )
        assert len(limited_rows) == 2
        assert total == 5

        with pytest.raises(IntegrityError):
            await settle(mode, driver.execute("INSERT INTO t13_items (id, label) VALUES (?, ?)", (first_id, "dup")))
    finally:
        await settle(mode, driver.close())
        mysql_srv.close()
