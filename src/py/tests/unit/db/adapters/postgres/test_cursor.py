"""Unit and loopback tests for native PostgreSQL cursors."""

import asyncio
import gc
import math
import socket
import struct
import threading
import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Literal, cast

import pytest

from tests.unit.db._doubles import settle
from tests.unit.db.adapters.postgres._doubles.wire import (
    CLIENT_FACTORIES,
    auth_ok_and_ready,
    data_row_text,
    error_response,
    extract_sql_from_frames,
    frame,
    make_async_client,
    make_sync_client,
    read_startup,
    read_until_sync_or_query,
    row_desc,
    run_loopback_pg,
)
from vertebra._postgres import (
    AsyncPostgresClient,
    AsyncPostgresCursor,
    AsyncPostgresPool,
    SyncPostgresClient,
    SyncPostgresCursor,
    SyncPostgresPool,
)
from vertebra._vertebra import (
    DataError,
    IntegrityError,
    InterfaceError,
    OperationalError,
    ProgrammingError,
)
from vertebra.db import dbapi
from vertebra.db.adapters.postgres import (
    AsyncPostgreSQLDriver,
    PostgreSQLConfig,
    SyncPostgreSQLDriver,
)
from vertebra.db.adapters.postgres.types import (
    PG_UNCHANGED_TOAST,
)


def _extract_bind_params_from_frames(frames: list[tuple[bytes, bytes]]) -> list[bytes | None]:
    """Decode parameter payloads from the first Bind ('B') frame."""
    for tag, body in frames:
        if tag != b"B":
            continue
        idx = body.index(b"\x00") + 1
        idx = body.index(b"\x00", idx) + 1
        (num_fmt,) = struct.unpack("!h", body[idx : idx + 2])
        idx += 2 + 2 * num_fmt
        (num_params,) = struct.unpack("!h", body[idx : idx + 2])
        idx += 2
        values: list[bytes | None] = []
        for _ in range(num_params):
            (plen,) = struct.unpack("!i", body[idx : idx + 4])
            idx += 4
            if plen < 0:
                values.append(None)
            else:
                values.append(body[idx : idx + plen])
                idx += plen
        return values
    return []


def _extract_parse_oids_from_frames(frames: list[tuple[bytes, bytes]]) -> list[int] | None:
    """Decode declared parameter OIDs from the first Parse ('P') frame."""
    for tag, body in frames:
        if tag != b"P":
            continue
        idx = body.index(b"\x00") + 1
        idx = body.index(b"\x00", idx) + 1
        (num_params,) = struct.unpack("!h", body[idx : idx + 2])
        idx += 2
        return [struct.unpack("!I", body[idx + 4 * i : idx + 4 * (i + 1)])[0] for i in range(num_params)]
    return None


def _make_loopback_client(is_async: bool, port: int) -> Any:
    """Construct a sync or async native Postgres client targeting the loopback port."""
    cls: type[Any] = AsyncPostgresClient if is_async else SyncPostgresClient
    return cls(
        user="postgres",
        database="app",
        host="127.0.0.1",
        port=port,
        sslmode="disable",
        connect_timeout=5.0,
    )


def _make_loopback_pool(is_async: bool, port: int, *, statement_cache_size: int = 0) -> Any:
    """Construct a sync or async native Postgres pool targeting the loopback port."""
    cls: type[Any] = AsyncPostgresPool if is_async else SyncPostgresPool
    return cls(
        user="postgres",
        database="appdb",
        host="127.0.0.1",
        port=port,
        sslmode="disable",
        channel_binding="disable",
        min_size=0,
        max_size=1,
        connect_timeout=1.0,
        acquire_timeout=1.0,
        reset_timeout=1.0,
        close_timeout=1.0,
        statement_cache_size=statement_cache_size,
    )


def _extended_ok(
    param_oids: tuple[int, ...],
    cols: tuple[tuple[str, int, int], ...],
    rows: Sequence[tuple[bytes | None, ...]],
    command_tag: bytes,
    tx_status: bytes = b"I",
    *,
    is_simple: bool = False,
    has_parse: bool = True,
    has_describe: bool = False,
) -> bytes:
    """Encode an extended (parsed or cached) or simple query reply sequence ending in ReadyForQuery."""
    parts: list[bytes] = []
    if is_simple:
        if cols:
            parts.append(row_desc(cols))
            parts.extend(data_row_text(row) for row in rows)
        parts.append(frame(b"C", command_tag + b"\x00"))
        parts.append(frame(b"Z", tx_status))
        return b"".join(parts)

    if has_parse:
        parts.append(frame(b"1", b""))
        oid_body = struct.pack("!h", len(param_oids)) + b"".join(struct.pack("!I", oid) for oid in param_oids)
        parts.append(frame(b"t", oid_body))
        if cols:
            parts.append(row_desc(cols))
        else:
            parts.append(frame(b"n", b""))
        parts.append(frame(b"2", b""))
        if cols:
            parts.append(row_desc(cols))
        else:
            parts.append(frame(b"n", b""))
    else:
        parts.append(frame(b"2", b""))
        if has_describe:
            if cols:
                parts.append(row_desc(cols))
            else:
                parts.append(frame(b"n", b""))
    parts.extend(data_row_text(row) for row in rows)
    parts.append(frame(b"C", command_tag + b"\x00"))
    if has_parse:
        parts.append(frame(b"3", b""))
    parts.append(frame(b"Z", tx_status))
    return b"".join(parts)


_CURSOR_CLASSES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncPostgresCursor,
    "async": AsyncPostgresCursor,
}


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cursor_lifecycle_and_constructor_guard(mode: Literal["sync", "async"]) -> None:
    """Verify cursor creation does no I/O, constructor is hidden, and closed/state errors match PEP 249."""
    cursor_cls = _CURSOR_CLASSES[mode]
    with pytest.raises(TypeError):
        cursor_cls()

    client = CLIENT_FACTORIES[mode](1)
    cur = client.cursor()
    assert isinstance(cur, cursor_cls)
    assert cur.description is None
    assert cur.rowcount == -1
    assert cur.lastrowid is None
    assert cur.arraysize == 1

    assert await settle(mode, cur.fetchone()) is None
    assert await settle(mode, cur.fetchmany()) == []
    assert await settle(mode, cur.fetchall()) == []
    with pytest.raises(ProgrammingError):
        cur.arraysize = 0
    with pytest.raises(ProgrammingError):
        cur.arraysize = -5
    assert cur.arraysize == 1

    cur.arraysize = 4
    assert cur.arraysize == 4

    await settle(mode, cur.close())
    await settle(mode, cur.close())

    with pytest.raises(InterfaceError):
        cur.execute("SELECT 1")
    with pytest.raises(InterfaceError):
        cur.executemany("INSERT INTO t VALUES (%s)", [(1,)])
    with pytest.raises(InterfaceError):
        await settle(mode, cur.fetchone())
    with pytest.raises(InterfaceError):
        await settle(mode, cur.fetchmany())
    with pytest.raises(InterfaceError):
        await settle(mode, cur.fetchall())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cursor_select_and_fetch_modes(mode: Literal["sync", "async"]) -> None:
    """Verify SELECT tuples, 7-item description, fetchone/fetchmany/fetchall, and row replacement."""

    def _serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())

        f1 = read_until_sync_or_query(conn)
        assert extract_sql_from_frames(f1) == "SELECT 1 AS a, 'x' AS b"
        conn.sendall(
            _extended_ok(
                (),
                (("a", 23, 0), ("b", 25, 0)),
                [(b"1", b"x")],
                b"SELECT 1",
            )
        )

        f2 = read_until_sync_or_query(conn)
        assert extract_sql_from_frames(f2) == "SELECT n FROM seq"
        conn.sendall(
            _extended_ok(
                (),
                (("n", 23, 0),),
                [(b"1",), (b"2",), (b"3",), (b"4",), (b"5",)],
                b"SELECT 5",
            )
        )

        f3 = read_until_sync_or_query(conn)
        assert extract_sql_from_frames(f3) == "SELECT 99 AS z"
        conn.sendall(_extended_ok((), (("z", 23, 0),), [(b"99",)], b"SELECT 1"))

        read_until_sync_or_query(conn)

    port, thread, errors, _ = run_loopback_pg(_serve)
    client = CLIENT_FACTORIES[mode](port)
    await settle(mode, client.connect())
    try:
        cur = client.cursor()
        returned = await settle(mode, cur.execute("SELECT 1 AS a, 'x' AS b"))
        assert returned is cur
        assert cur.description == (
            ("a", 23, None, None, None, None, None),
            ("b", 25, None, None, None, None, None),
        )
        assert cur.rowcount == 1
        assert cur.lastrowid is None
        assert await settle(mode, cur.fetchall()) == [(1, "x")]
        assert await settle(mode, cur.fetchall()) == []
        assert await settle(mode, cur.fetchone()) is None

        await settle(mode, cur.execute("SELECT n FROM seq"))
        assert cur.rowcount == 5
        assert await settle(mode, cur.fetchone()) == (1,)
        cur.arraysize = 2
        assert await settle(mode, cur.fetchmany(0)) == []
        with pytest.raises(ProgrammingError):
            await settle(mode, cur.fetchmany(-1))
        assert await settle(mode, cur.fetchmany()) == [(2,), (3,)]
        assert await settle(mode, cur.fetchall()) == [(4,), (5,)]

        await settle(mode, cur.execute("SELECT 99 AS z"))
        assert cur.rowcount == 1
        assert await settle(mode, cur.fetchall()) == [(99,)]
    finally:
        await settle(mode, client.close())
        thread.join(timeout=5.0)
    assert not errors


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("sql", "cols", "rows", "tag", "expected_rowcount", "expect_desc", "expected_rows"),
    [
        ("CREATE TEMP TABLE t (id int)", (), [], b"CREATE TABLE", -1, False, None),
        ("INSERT INTO t VALUES (1), (2), (3)", (), [], b"INSERT 0 3", 3, False, None),
        (
            "INSERT INTO t VALUES (10), (20) RETURNING id",
            (("id", 23, 0),),
            [(b"10",), (b"20",)],
            b"INSERT 0 2",
            2,
            True,
            [(10,), (20,)],
        ),
        ("SELECT 1 WHERE false", (("col", 23, 0),), [], b"SELECT 0", 0, True, []),
    ],
)
async def test_cursor_command_dml_returning_and_empty_set(
    mode: Literal["sync", "async"],
    sql: str,
    cols: tuple[tuple[str, int, int], ...],
    rows: list[tuple[bytes | None, ...]],
    tag: bytes,
    expected_rowcount: int,
    expect_desc: bool,
    expected_rows: list[tuple[Any, ...]] | None,
) -> None:
    """Verify DDL command, DML count, RETURNING, and empty SELECT contracts."""

    def _serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        frames = read_until_sync_or_query(conn)
        assert extract_sql_from_frames(frames) == sql
        conn.sendall(_extended_ok((), cols, rows, tag))
        read_until_sync_or_query(conn)

    port, thread, errors, _ = run_loopback_pg(_serve)
    client = CLIENT_FACTORIES[mode](port)
    await settle(mode, client.connect())
    try:
        cur = client.cursor()
        await settle(mode, cur.execute(sql))
        assert cur.rowcount == expected_rowcount
        if expect_desc:
            assert cur.description is not None
            assert await settle(mode, cur.fetchall()) == expected_rows
        else:
            assert cur.description is None
            assert await settle(mode, cur.fetchall()) == []
            assert cur.rowcount == expected_rowcount
    finally:
        await settle(mode, client.close())
        thread.join(timeout=5.0)
    assert not errors


def test_sync_cursor_named_format_and_normalized_parameters() -> None:
    """Verify named, format, and non-primitive parameter rewriting, normalization, and error conversion."""
    seen_sql: list[str] = []
    seen_params: list[list[bytes | None]] = []

    def _serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())

        f1 = read_until_sync_or_query(conn)
        seen_sql.append(extract_sql_from_frames(f1))
        seen_params.append(_extract_bind_params_from_frames(f1))
        conn.sendall(_extended_ok((23, 23), (("s", 23, 0),), [(b"5",)], b"SELECT 1"))

        f2 = read_until_sync_or_query(conn)
        seen_sql.append(extract_sql_from_frames(f2))
        seen_params.append(_extract_bind_params_from_frames(f2))
        conn.sendall(_extended_ok((23, 23), (("s", 23, 0),), [(b"10",)], b"SELECT 1"))

        f3 = read_until_sync_or_query(conn)
        seen_sql.append(extract_sql_from_frames(f3))
        seen_params.append(_extract_bind_params_from_frames(f3))
        conn.sendall(_extended_ok((17,), (("b", 25, 0),), [(b"ok",)], b"SELECT 1"))

        read_until_sync_or_query(conn)

    port, thread, errors, _ = run_loopback_pg(_serve)
    client = make_sync_client(port)
    client.connect()
    try:
        cur = client.cursor()
        cur.execute("SELECT %(a)s + %(b)s", {"a": 2, "b": 3})
        assert cur.fetchall() == [(5,)]

        cur.execute("SELECT %s::int + %s::int", (4, 6))
        assert cur.fetchall() == [(10,)]

        cur.execute("SELECT %s", (bytearray(b"abc"),))
        assert cur.fetchall() == [("ok",)]

        with pytest.raises(InterfaceError):
            cur.execute("SELECT %s", (PG_UNCHANGED_TOAST,))
        assert cur.description is None
        assert cur.rowcount == -1
        assert cur.fetchone() is None
    finally:
        client.close()
        thread.join(timeout=5.0)

    assert not errors
    assert seen_sql == [
        "SELECT $1 + $2",
        "SELECT $1::int + $2::int",
        "SELECT $1",
    ]
    assert len(seen_params[0]) == 2
    assert len(seen_params[1]) == 2
    assert seen_params[2] == [b"\\x616263"]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cursor_executemany_counts_and_empty(mode: Literal["sync", "async"]) -> None:
    """Verify executemany sums row counts across parameter sets, handles empty input, and rejects bad params."""
    exec_count = 0

    def _serve(conn: socket.socket) -> None:
        nonlocal exec_count
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        prepared: dict[bytes, str] = {}
        while True:
            frames = read_until_sync_or_query(conn)
            if any(tag == b"X" for tag, _ in frames):
                break
            has_parse = any(tag == b"P" for tag, _ in frames)
            has_describe = any(tag == b"D" for tag, _ in frames)
            exec_count += 1
            assert extract_sql_from_frames(frames, prepared) == "INSERT INTO t VALUES ($1)"
            conn.sendall(
                _extended_ok(
                    (23,),
                    (),
                    [],
                    b"INSERT 0 1",
                    has_parse=has_parse,
                    has_describe=has_describe,
                )
            )

    port, thread, errors, _ = run_loopback_pg(_serve)
    client = CLIENT_FACTORIES[mode](port)
    await settle(mode, client.connect())
    try:
        cur = client.cursor()
        if mode == "async":
            with pytest.raises(InterfaceError):
                cur.execute("SELECT 1", timeout=cast("Any", "bad"))
            with pytest.raises(InterfaceError):
                cur.executemany("INSERT INTO t VALUES (%s)", cast("Any", 123))

        ret = await settle(mode, cur.executemany("INSERT INTO t VALUES (%s)", [(1,), (2,), (3,)]))
        assert ret is cur
        assert cur.rowcount == 3
        assert cur.description is None
        assert await settle(mode, cur.fetchall()) == []

        ret_empty = await settle(mode, cur.executemany("INSERT INTO t VALUES (%s)", []))
        assert ret_empty is cur
        assert cur.rowcount == 0
        assert cur.description is None
    finally:
        await settle(mode, client.close())
        thread.join(timeout=5.0)
    assert not errors
    assert exec_count == 3


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cursor_server_errors_and_result_clearing(mode: Literal["sync", "async"]) -> None:
    """Verify IntegrityError(23505) and ProgrammingError(42601) match dbapi classes and clear state."""

    def _serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())

        read_until_sync_or_query(conn)
        conn.sendall(_extended_ok((), (("a", 23, 0),), [(b"1",)], b"SELECT 1"))

        read_until_sync_or_query(conn)
        conn.sendall(error_response("23505", "duplicate key value violates unique constraint") + frame(b"Z", b"I"))

        read_until_sync_or_query(conn)
        conn.sendall(_extended_ok((), (("a", 23, 0),), [(b"2",)], b"SELECT 1"))

        read_until_sync_or_query(conn)
        conn.sendall(error_response("42601", "syntax error at or near SELEC") + frame(b"Z", b"I"))

        read_until_sync_or_query(conn)

    port, thread, errors, _ = run_loopback_pg(_serve)
    client = CLIENT_FACTORIES[mode](port)
    await settle(mode, client.connect())
    try:
        cur = client.cursor()
        await settle(mode, cur.execute("SELECT 1 AS a"))
        first_desc = cur.description
        assert first_desc is not None

        with pytest.raises(IntegrityError) as exc_info:
            await settle(mode, cur.execute("INSERT INTO t VALUES (1)"))
        assert exc_info.value.sqlstate == "23505"
        assert dbapi.IntegrityError is IntegrityError
        assert type(exc_info.value) is dbapi.IntegrityError
        after_integrity_desc = cur.description
        assert after_integrity_desc is None
        assert cur.rowcount == -1
        assert await settle(mode, cur.fetchone()) is None

        await settle(mode, cur.execute("SELECT 2 AS a"))
        second_desc = cur.description
        assert second_desc is not None
        with pytest.raises(ProgrammingError):
            await settle(mode, cur.execute("SELEC 1"))
        assert cur.description is None
        assert cur.rowcount == -1
        assert await settle(mode, cur.fetchone()) is None
    finally:
        await settle(mode, client.close())
        thread.join(timeout=5.0)
    assert not errors


def test_sync_cursor_timeout_matches_client_query() -> None:
    """Verify cursor timeout raises the same OperationalError subclass as SyncPostgresClient.query."""

    def _run_timeout(use_cursor: bool) -> type[BaseException]:
        release = threading.Event()

        def _serve(conn: socket.socket) -> None:
            read_startup(conn)
            conn.sendall(auth_ok_and_ready())
            read_until_sync_or_query(conn)
            release.wait(timeout=5.0)

        port, thread, _errors, _ = run_loopback_pg(_serve)
        client = make_sync_client(port, connect_timeout=0.1)
        client.connect()
        try:
            if use_cursor:
                cur = client.cursor()
                with pytest.raises(OperationalError) as exc_info:
                    cur.execute("SELECT pg_sleep(1)", timeout=0.05)
                assert cur.description is None
                assert cur.rowcount == -1
                return type(exc_info.value)
            with pytest.raises(OperationalError) as exc_info:
                client.query("SELECT pg_sleep(1)", timeout=0.05)
            return type(exc_info.value)
        finally:
            release.set()
            client.close()
            thread.join(timeout=5.0)

    cursor_exc_type = _run_timeout(use_cursor=True)
    client_exc_type = _run_timeout(use_cursor=False)
    assert cursor_exc_type is client_exc_type
    assert issubclass(cursor_exc_type, OperationalError)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cursor_lazy_begin_and_default_cursor(mode: Literal["sync", "async"]) -> None:
    """Verify lazy_begin opens transactions on demand, reopens after commit, clears on failed begin, and default opens none."""
    seen_commands: list[str] = []

    def _serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        tx_status = b"I"
        inserted_rows: list[int] = []
        committed_rows: list[int] = []
        fail_next_begin = False
        prepared: dict[bytes, str] = {}

        while True:
            frames = read_until_sync_or_query(conn)
            if any(tag == b"X" for tag, _ in frames):
                break
            is_simple = any(tag == b"Q" for tag, _ in frames)
            has_parse = any(tag == b"P" for tag, _ in frames)
            has_describe = any(tag == b"D" for tag, _ in frames)
            sql = extract_sql_from_frames(frames, prepared)
            seen_commands.append(sql)

            if sql.upper() == "BEGIN":
                if fail_next_begin:
                    fail_next_begin = False
                    conn.sendall(error_response("40001", "begin failed") + frame(b"Z", b"I"))
                else:
                    tx_status = b"T"
                    conn.sendall(
                        _extended_ok(
                            (),
                            (),
                            [],
                            b"BEGIN",
                            tx_status,
                            is_simple=is_simple,
                            has_parse=has_parse,
                            has_describe=has_describe,
                        )
                    )
            elif sql.upper() == "ROLLBACK":
                inserted_rows.clear()
                tx_status = b"I"
                conn.sendall(
                    _extended_ok(
                        (),
                        (),
                        [],
                        b"ROLLBACK",
                        tx_status,
                        is_simple=is_simple,
                        has_parse=has_parse,
                        has_describe=has_describe,
                    )
                )
            elif sql.upper() == "COMMIT":
                committed_rows.extend(inserted_rows)
                inserted_rows.clear()
                tx_status = b"I"
                conn.sendall(
                    _extended_ok(
                        (),
                        (),
                        [],
                        b"COMMIT",
                        tx_status,
                        is_simple=is_simple,
                        has_parse=has_parse,
                        has_describe=has_describe,
                    )
                )
            elif sql == "SELECT arm_fail_begin":
                fail_next_begin = True
                conn.sendall(
                    _extended_ok(
                        (),
                        (("ok", 23, 0),),
                        [(b"1",)],
                        b"SELECT 1",
                        tx_status,
                        has_parse=has_parse,
                        has_describe=has_describe,
                    )
                )
            elif sql == "SELECT COUNT(*) FROM t":
                total = len(committed_rows) + len(inserted_rows)
                if has_parse:
                    c_cols = (("c", 23, 0),)
                    c_rows = [(str(total).encode(),)]
                else:
                    c_cols = (("c", 23, 1),)
                    c_rows = [(struct.pack("!i", total),)]
                conn.sendall(
                    _extended_ok(
                        (),
                        c_cols,
                        c_rows,
                        b"SELECT 1",
                        tx_status,
                        has_parse=has_parse,
                        has_describe=has_describe,
                    )
                )
            else:
                inserted_rows.append(1)
                if tx_status == b"I":
                    committed_rows.extend(inserted_rows)
                    inserted_rows.clear()
                param_oids = (23,) if "$1" in sql else ()
                conn.sendall(
                    _extended_ok(
                        param_oids,
                        (),
                        [],
                        b"INSERT 0 1",
                        tx_status,
                        has_parse=has_parse,
                        has_describe=has_describe,
                    )
                )

    port, thread, errors, _ = run_loopback_pg(_serve)
    client = CLIENT_FACTORIES[mode](port)
    await settle(mode, client.connect())
    try:
        default_cur = client.cursor()
        await settle(mode, default_cur.execute("INSERT INTO t VALUES (1)"))
        assert seen_commands == ["INSERT INTO t VALUES (1)"]

        lazy_cur = client.cursor(lazy_begin=True)
        await settle(mode, lazy_cur.execute("INSERT INTO t VALUES (2)"))
        await settle(mode, lazy_cur.execute("SELECT COUNT(*) FROM t"))
        assert await settle(mode, lazy_cur.fetchall()) == [(2,)]
        await settle(mode, client.rollback())

        await settle(mode, default_cur.execute("SELECT COUNT(*) FROM t"))
        assert await settle(mode, default_cur.fetchall()) == [(1,)]

        await settle(mode, lazy_cur.execute("INSERT INTO t VALUES (3)"))
        await settle(mode, client.commit())

        await settle(mode, lazy_cur.executemany("INSERT INTO t VALUES (%s)", [(4,), (5,)]))
        assert lazy_cur.rowcount == 2
        await settle(mode, client.commit())

        await settle(mode, default_cur.execute("SELECT COUNT(*) FROM t"))
        assert await settle(mode, default_cur.fetchall()) == [(4,)]

        await settle(mode, lazy_cur.execute("SELECT COUNT(*) FROM t"))
        assert lazy_cur.description is not None
        await settle(mode, client.rollback())

        await settle(mode, default_cur.execute("SELECT arm_fail_begin"))
        assert await settle(mode, default_cur.fetchall()) == [(1,)]
        with pytest.raises(OperationalError):
            await settle(mode, lazy_cur.execute("INSERT INTO t VALUES (6)"))
        assert lazy_cur.description is None
        assert lazy_cur.rowcount == -1
    finally:
        await settle(mode, client.close())
        thread.join(timeout=5.0)

    assert not errors
    begin_count = sum(1 for cmd in seen_commands if cmd.upper() == "BEGIN")
    assert begin_count == 5


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cursor_client_lease_attach_release_close_and_drop(mode: Literal["sync", "async"]) -> None:
    """Verify attach_lease, release_lease, close, and GC drop release semantics on sync and async clients."""
    calls_a = 0

    def _release_a() -> None:
        nonlocal calls_a
        calls_a += 1

    client1 = CLIENT_FACTORIES[mode](1)
    client1.attach_lease(_release_a)
    client1.release_lease()
    client1.release_lease()
    assert calls_a == 1

    calls_b = 0

    def _release_b() -> None:
        nonlocal calls_b
        calls_b += 1

    client2 = CLIENT_FACTORIES[mode](1)
    client2.attach_lease(_release_b)
    del client2
    gc.collect()
    assert calls_b == 1

    calls_c = 0
    calls_d = 0

    def _release_c() -> None:
        nonlocal calls_c
        calls_c += 1

    def _release_d() -> None:
        nonlocal calls_d
        calls_d += 1

    client3 = CLIENT_FACTORIES[mode](1)
    client3.attach_lease(_release_c)
    client3.attach_lease(_release_d)
    assert calls_c == 1
    assert calls_d == 0
    await settle(mode, client3.close())
    await settle(mode, client3.close())
    assert calls_d == 1


@pytest.mark.anyio
async def test_async_cursor_concurrent_execute_raises_interface_error() -> None:
    """Verify starting a second execute while one is in flight raises InterfaceError with the expected message."""
    query_received = threading.Event()
    release_response = threading.Event()

    def _serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())

        read_until_sync_or_query(conn)
        query_received.set()
        assert release_response.wait(timeout=5.0)
        conn.sendall(_extended_ok((), (("v", 23, 0),), [(b"7",)], b"SELECT 1"))

        read_until_sync_or_query(conn)

    port, thread, errors, _ = run_loopback_pg(_serve)
    client = make_async_client(port)
    await client.connect()
    try:
        cur = client.cursor()

        async def _run_first() -> AsyncPostgresCursor:
            return await cur.execute("SELECT 7 AS v")

        first_task = asyncio.create_task(_run_first())
        assert await asyncio.to_thread(query_received.wait, 5.0)

        with pytest.raises(InterfaceError, match="cursor is already executing"):
            await cur.execute("SELECT 8")

        release_response.set()
        await first_task
        assert await cur.fetchall() == [(7,)]
    finally:
        release_response.set()
        await client.close()
        thread.join(timeout=5.0)
    assert not errors


@pytest.mark.anyio
async def test_async_cursor_cancellation_cancels_server_and_recovers() -> None:
    """Verify cancelling an awaiting task sends CancelRequest, clears cursor state, and allows the next execute."""
    sleep_started = threading.Event()
    cancel_received = threading.Event()
    cancel_payload: list[bytes] = []

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(4)
    port = srv.getsockname()[1]

    def _serve_main(conn: socket.socket) -> None:
        with conn:
            read_startup(conn)
            conn.sendall(auth_ok_and_ready())

            f1 = read_until_sync_or_query(conn)
            assert extract_sql_from_frames(f1) == "SELECT 10"
            conn.sendall(_extended_ok((), (("v", 23, 0),), [(b"10",)], b"SELECT 1"))

            f2 = read_until_sync_or_query(conn)
            assert "pg_sleep" in extract_sql_from_frames(f2)
            sleep_started.set()
            assert cancel_received.wait(timeout=5.0)
            conn.sendall(error_response("57014", "canceling statement due to user request") + frame(b"Z", b"I"))

            read_until_sync_or_query(conn)

    def _runner() -> None:
        try:
            main_conn, _ = srv.accept()
            main_thread = threading.Thread(target=_serve_main, args=(main_conn,), daemon=True)
            main_thread.start()

            cancel_conn, _ = srv.accept()
            with cancel_conn:
                data = cancel_conn.recv(16)
                cancel_payload.append(data)
                cancel_received.set()

            main_thread.join(timeout=5.0)
        finally:
            srv.close()

    with ThreadPoolExecutor(max_workers=1) as executor:
        server_future = executor.submit(_runner)

        client = make_async_client(port)
        await client.connect()
        try:
            cur = client.cursor()
            await cur.execute("SELECT 10")
            before_cancel_desc = cur.description
            assert before_cancel_desc is not None

            async def _run_sleep() -> AsyncPostgresCursor:
                return await cur.execute("SELECT pg_sleep(5)")

            task = asyncio.create_task(_run_sleep())
            assert await asyncio.to_thread(sleep_started.wait, 5.0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            assert cur.description is None
            assert cur.rowcount == -1

            with pytest.raises(InterfaceError, match="session is not connected"):
                await cur.execute("SELECT 1")
            assert client.closed
        finally:
            await client.close()
        server_future.result(timeout=5.0)

    assert cancel_payload == [struct.pack("!iiii", 16, 80877102, 101, 202)]


@pytest.mark.anyio
async def test_async_cursor_fetch_ready_does_not_iterate_loop() -> None:
    """Verify fetchone, fetchmany, fetchall, and close return ReadyAwaitable and complete without a loop turn."""

    def _serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        read_until_sync_or_query(conn)
        conn.sendall(
            _extended_ok(
                (),
                (("n", 23, 0),),
                [(b"1",), (b"2",), (b"3",), (b"4",)],
                b"SELECT 4",
            )
        )
        read_until_sync_or_query(conn)

    port, thread, errors, _ = run_loopback_pg(_serve)
    client = make_async_client(port)
    await client.connect()
    try:
        cur = client.cursor()
        await cur.execute("SELECT n FROM seq")
        loop = asyncio.get_running_loop()

        ran: list[int] = []
        aw_one = cur.fetchone()
        assert type(aw_one).__name__ == "ReadyAwaitable"
        loop.call_soon(ran.append, 1)
        assert await aw_one == (1,)
        assert ran == []
        await asyncio.sleep(0)
        assert ran == [1]

        ran.clear()
        aw_many = cur.fetchmany(2)
        assert type(aw_many).__name__ == "ReadyAwaitable"
        loop.call_soon(ran.append, 1)
        assert await aw_many == [(2,), (3,)]
        assert ran == []
        await asyncio.sleep(0)
        assert ran == [1]

        ran.clear()
        aw_all = cur.fetchall()
        assert type(aw_all).__name__ == "ReadyAwaitable"
        loop.call_soon(ran.append, 1)
        assert await aw_all == [(4,)]
        assert ran == []
        await asyncio.sleep(0)
        assert ran == [1]

        ran.clear()
        aw_close = cur.close()
        assert type(aw_close).__name__ == "ReadyAwaitable"
        loop.call_soon(ran.append, 1)
        await aw_close
        assert ran == []
        await asyncio.sleep(0)
        assert ran == [1]
    finally:
        await client.close()
        thread.join(timeout=5.0)
    assert not errors


@pytest.mark.anyio
@pytest.mark.parametrize("method_name", ["fetchone", "fetchmany", "fetchall"])
async def test_async_cursor_fetch_ready_closed_error_on_await(method_name: str) -> None:
    """Verify fetch methods on a closed async cursor return ReadyAwaitable and raise InterfaceError on await."""
    client = make_async_client(1)
    cur = client.cursor()
    await cur.close()
    aw = getattr(cur, method_name)()
    assert type(aw).__name__ == "ReadyAwaitable"
    with pytest.raises(InterfaceError):
        await aw


@pytest.mark.anyio
async def test_async_cursor_fetch_ready_negative_size_error_on_await() -> None:
    """Verify fetchmany(-1) on an open async cursor returns ReadyAwaitable and raises ProgrammingError on await."""
    client = make_async_client(1)
    cur = client.cursor()
    aw = cur.fetchmany(-1)
    assert type(aw).__name__ == "ReadyAwaitable"
    with pytest.raises(ProgrammingError):
        await aw


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("backing", ["session", "pool"])
@pytest.mark.parametrize("parameter_oids", [(1043, 20), (0, 20)])
async def test_cursor_executemany_forwards_parameter_oids_across_batches(
    is_async: bool,
    backing: Literal["session", "pool"],
    parameter_oids: tuple[int, int],
) -> None:
    """Verify explicit parameter_oids propagate to Parse frames for every batch item on session and pool cursors."""
    mode: Literal["sync", "async"] = "async" if is_async else "sync"
    seen_parse_oids: list[list[int]] = []
    seen_params: list[list[bytes | None]] = []
    expected_parse_oids = list(parameter_oids)
    expected_desc_oids = (1043, 20) if parameter_oids == (1043, 20) else (25, 20)

    def _serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        prepared: dict[bytes, str] = {}
        while True:
            frames = read_until_sync_or_query(conn)
            if any(tag == b"X" for tag, _ in frames):
                break
            has_parse = any(tag == b"P" for tag, _ in frames)
            has_describe = any(tag == b"D" for tag, _ in frames)
            if has_parse or any(tag == b"B" for tag, _ in frames):
                assert extract_sql_from_frames(frames, prepared) == "INSERT INTO t VALUES ($1, $2)"
                parse_oids = _extract_parse_oids_from_frames(frames)
                if parse_oids is not None:
                    seen_parse_oids.append(parse_oids)
                seen_params.append(_extract_bind_params_from_frames(frames))
                conn.sendall(
                    _extended_ok(
                        expected_desc_oids,
                        (),
                        [],
                        b"INSERT 0 1",
                        has_parse=has_parse,
                        has_describe=has_describe,
                    )
                )
            else:
                conn.sendall(_extended_ok((), (), [], b"DISCARD ALL", is_simple=True))

    port, thread, errors, _ = run_loopback_pg(_serve)
    resource = _make_loopback_client(is_async, port) if backing == "session" else _make_loopback_pool(is_async, port)
    if backing == "session":
        await settle(mode, resource.connect())
    try:
        cur = resource.cursor()
        returned = await settle(
            mode,
            cur.executemany(
                "INSERT INTO t VALUES (%s, %s)",
                [("alpha", 1), ("beta", 2), ("gamma", 3)],
                parameter_oids=parameter_oids,
            ),
        )
        assert returned is cur
        assert cur.rowcount == 3
    finally:
        await settle(mode, resource.close())
        thread.join(timeout=5.0)
    assert not errors
    expected_parses = 1 if backing == "session" else 3
    assert seen_parse_oids == [expected_parse_oids] * expected_parses
    if backing == "session":
        assert seen_params == [
            [b"alpha", b"1"],
            [b"beta", struct.pack("!q", 2)],
            [b"gamma", struct.pack("!q", 3)],
        ]
    else:
        assert seen_params == [[b"alpha", b"1"], [b"beta", b"2"], [b"gamma", b"3"]]


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("backing", ["session", "pool"])
@pytest.mark.parametrize(
    ("seq_of_params", "parameter_oids", "expected_exc"),
    [
        ([(1, 2)], (23,), DataError),
        ([(1, 2)], (23, 23, 23), DataError),
        ([], (23,), DataError),
        ([], (23, 23, 23), DataError),
        ([], (True, 23), DataError),
        ([], "bad", InterfaceError),
    ],
)
async def test_cursor_executemany_rejects_invalid_parameter_oids_before_io(
    is_async: bool,
    backing: Literal["session", "pool"],
    seq_of_params: list[tuple[int, int]],
    parameter_oids: Any,
    expected_exc: type[BaseException],
) -> None:
    """Verify mismatched or invalid parameter_oids raise before any SQL executes, even on empty batches."""
    mode: Literal["sync", "async"] = "async" if is_async else "sync"
    executed_queries = 0

    def _serve(conn: socket.socket) -> None:
        nonlocal executed_queries
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        while True:
            frames = read_until_sync_or_query(conn)
            if any(tag == b"X" for tag, _ in frames):
                break
            executed_queries += 1
            conn.sendall(_extended_ok((), (), [], b"INSERT 0 1"))

    if backing == "pool":
        resource = _make_loopback_pool(is_async, 1)
        try:
            cur = resource.cursor()
            with pytest.raises(expected_exc):
                await settle(
                    mode,
                    cur.executemany(
                        "INSERT INTO t VALUES (%s, %s)",
                        seq_of_params,
                        parameter_oids=parameter_oids,
                    ),
                )
        finally:
            await settle(mode, resource.close())
        return

    port, thread, errors, _ = run_loopback_pg(_serve)
    resource = _make_loopback_client(is_async, port)
    await settle(mode, resource.connect())
    try:
        cur = resource.cursor()
        with pytest.raises(expected_exc):
            await settle(
                mode,
                cur.executemany(
                    "INSERT INTO t VALUES (%s, %s)",
                    seq_of_params,
                    parameter_oids=parameter_oids,
                ),
            )
    finally:
        await settle(mode, resource.close())
        thread.join(timeout=5.0)
    assert not errors
    assert executed_queries == 0


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("backing", ["session", "pool"])
async def test_cursor_executemany_enforces_cumulative_timeout_budget(
    is_async: bool,
    backing: Literal["session", "pool"],
) -> None:
    """Verify positive timeout enforces a cumulative CommandBudget across batch items on session and pool cursors."""
    mode: Literal["sync", "async"] = "async" if is_async else "sync"
    release = threading.Event()
    batch_queries = 0

    def _serve(conn: socket.socket) -> None:
        nonlocal batch_queries
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        prepared: dict[bytes, str] = {}
        while True:
            frames = read_until_sync_or_query(conn)
            if any(tag == b"X" for tag, _ in frames):
                break
            has_parse = any(tag == b"P" for tag, _ in frames)
            has_describe = any(tag == b"D" for tag, _ in frames)
            if has_parse or any(tag == b"B" for tag, _ in frames):
                assert extract_sql_from_frames(frames, prepared) == "INSERT INTO t VALUES ($1)"
                batch_queries += 1
                time.sleep(0.045)
                if batch_queries >= 2:
                    release.wait(timeout=5.0)
                conn.sendall(
                    _extended_ok(
                        (23,),
                        (),
                        [],
                        b"INSERT 0 1",
                        has_parse=has_parse,
                        has_describe=has_describe,
                    )
                )
            else:
                conn.sendall(_extended_ok((), (), [], b"DISCARD ALL", is_simple=True))

    port, thread, _errors, _ = run_loopback_pg(_serve)
    resource = _make_loopback_client(is_async, port) if backing == "session" else _make_loopback_pool(is_async, port)
    if backing == "session":
        await settle(mode, resource.connect())
    try:
        cur = resource.cursor()
        with pytest.raises(OperationalError):
            await settle(
                mode,
                cur.executemany(
                    "INSERT INTO t VALUES (%s)",
                    [(1,), (2,), (3,)],
                    timeout=0.07,
                ),
            )
        assert cur.description is None
        assert cur.rowcount == -1
        assert batch_queries == 2
    finally:
        release.set()
        await settle(mode, resource.close())
        thread.join(timeout=5.0)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("backing", ["session", "pool"])
@pytest.mark.parametrize("bad_timeout", [0.0, -0.5, math.nan, math.inf, -math.inf, True, "bad"])
async def test_cursor_executemany_rejects_invalid_timeout_on_empty_batch(
    is_async: bool,
    backing: Literal["session", "pool"],
    bad_timeout: Any,
) -> None:
    """Verify non-positive, NaN, infinite, bool, and non-numeric timeouts fail fast even on empty batches."""
    mode: Literal["sync", "async"] = "async" if is_async else "sync"
    executed_queries = 0

    def _serve(conn: socket.socket) -> None:
        nonlocal executed_queries
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        while True:
            frames = read_until_sync_or_query(conn)
            if any(tag == b"X" for tag, _ in frames):
                break
            executed_queries += 1
            conn.sendall(_extended_ok((), (), [], b"INSERT 0 1"))

    if backing == "pool":
        resource = _make_loopback_pool(is_async, 1)
        try:
            cur = resource.cursor()
            with pytest.raises((InterfaceError, ValueError)):
                await settle(
                    mode,
                    cur.executemany("INSERT INTO t VALUES (%s)", [], timeout=bad_timeout),
                )
        finally:
            await settle(mode, resource.close())
        return

    port, thread, errors, _ = run_loopback_pg(_serve)
    resource = _make_loopback_client(is_async, port)
    await settle(mode, resource.connect())
    try:
        cur = resource.cursor()
        with pytest.raises((InterfaceError, ValueError)):
            await settle(
                mode,
                cur.executemany("INSERT INTO t VALUES (%s)", [], timeout=bad_timeout),
            )
    finally:
        await settle(mode, resource.close())
        thread.join(timeout=5.0)
    assert not errors
    assert executed_queries == 0


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True])
async def test_driver_execute_many_forwards_parameter_oids_and_timeout(is_async: bool) -> None:
    """Verify SyncPostgreSQLDriver and AsyncPostgreSQLDriver forward parameter_oids and timeout end-to-end."""
    mode: Literal["sync", "async"] = "async" if is_async else "sync"
    seen_parse_oids: list[list[int] | None] = []
    release = threading.Event()
    slow_mode = False

    def _serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        prepared: dict[bytes, str] = {}
        while True:
            frames = read_until_sync_or_query(conn)
            if any(tag == b"X" for tag, _ in frames):
                break
            has_parse = any(tag == b"P" for tag, _ in frames)
            has_describe = any(tag == b"D" for tag, _ in frames)
            if has_parse or any(tag == b"B" for tag, _ in frames):
                assert extract_sql_from_frames(frames, prepared) == "INSERT INTO t VALUES ($1, $2)"
                seen_parse_oids.append(_extract_parse_oids_from_frames(frames))
                if slow_mode:
                    release.wait(timeout=5.0)
                conn.sendall(
                    _extended_ok(
                        (1043, 20),
                        (),
                        [],
                        b"INSERT 0 1",
                        has_parse=has_parse,
                        has_describe=has_describe,
                    )
                )
            else:
                conn.sendall(_extended_ok((), (), [], b"DISCARD ALL", is_simple=True))

    port, thread, _errors, _ = run_loopback_pg(_serve)
    pool = _make_loopback_pool(is_async, port)
    driver: Any = (
        AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool)
        if is_async
        else SyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool)
    )
    try:
        empty_count = await settle(
            mode,
            driver.execute_many(
                "INSERT INTO t VALUES (%s, %s)",
                [],
                parameter_oids=(1043, 20),
                timeout=1.0,
            ),
        )
        assert empty_count == 0
        with pytest.raises((InterfaceError, ValueError)):
            await settle(
                mode,
                driver.execute_many("INSERT INTO t VALUES (%s, %s)", [], timeout=-1.0),
            )
        with pytest.raises(DataError):
            await settle(
                mode,
                driver.execute_many("INSERT INTO t VALUES (%s, %s)", [], parameter_oids=(23,)),
            )

        affected = await settle(
            mode,
            driver.execute_many(
                "INSERT INTO t VALUES (%s, %s)",
                [("one", 1), ("two", 2)],
                parameter_oids=(1043, 20),
                timeout=2.0,
            ),
        )
        assert affected == 2
        assert seen_parse_oids == [[1043, 20], [1043, 20]]

        slow_mode = True
        with pytest.raises(OperationalError):
            await settle(
                mode,
                driver.execute_many(
                    "INSERT INTO t VALUES (%s, %s)",
                    [("slow", 3)],
                    parameter_oids=(1043, 20),
                    timeout=0.05,
                ),
            )
    finally:
        release.set()
        await settle(mode, driver.close())
        thread.join(timeout=5.0)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize(
    ("sql", "parameter_oids", "expected_exc"),
    [
        ("SELECT 1", (), None),
        ("SELECT 1", (23,), DataError),
        ("INSERT INTO t VALUES (%s, %s)", (23, 25), None),
        ("INSERT INTO t VALUES (%s, %s)", (23,), DataError),
        ("INSERT INTO t VALUES (%s, %s)", (23, 25, 20), DataError),
        ("INSERT INTO t VALUES ($1, $2)", (23, 25), None),
        ("INSERT INTO t VALUES ($1, $2)", (23,), DataError),
        ("INSERT INTO t VALUES ($1, $2)", (23, 25, 20), DataError),
        ("INSERT INTO t VALUES (%(a)s, %(b)s, %(a)s)", (23, 25), None),
        ("INSERT INTO t VALUES (%(a)s, %(b)s)", (23,), DataError),
        ("INSERT INTO t VALUES (%(a)s, %(b)s)", (23, 25, 20), DataError),
        ("SELECT %(unclosed", (23,), ProgrammingError),
        ("SELECT %()s", (23,), ProgrammingError),
        ("SELECT $0", (23,), ProgrammingError),
        ("SELECT %s, $1", (23, 25), ProgrammingError),
    ],
)
async def test_driver_empty_execute_many_validates_all_placeholder_styles(
    is_async: bool,
    sql: str,
    parameter_oids: tuple[int, ...],
    expected_exc: type[BaseException] | None,
) -> None:
    """Verify empty execute_many validates parameter_oids across all placeholder styles and malformed SQL."""
    mode: Literal["sync", "async"] = "async" if is_async else "sync"
    driver: Any = (
        AsyncPostgreSQLDriver(PostgreSQLConfig(dsn="postgresql://postgres@127.0.0.1:1/appdb"))
        if is_async
        else SyncPostgreSQLDriver(PostgreSQLConfig(dsn="postgresql://postgres@127.0.0.1:1/appdb"))
    )
    try:
        if expected_exc is None:
            assert await settle(mode, driver.execute_many(sql, [], parameter_oids=parameter_oids)) == 0
        else:
            with pytest.raises(expected_exc):
                await settle(mode, driver.execute_many(sql, [], parameter_oids=parameter_oids))
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("raise_exc", [False, True])
def test_sync_cursor_context_manager_closes_on_exit(raise_exc: bool) -> None:
    """Verify SyncPostgresCursor closes reliably and never suppresses exceptions on exit."""

    def _serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        read_until_sync_or_query(conn)
        conn.sendall(
            _extended_ok(
                (),
                (("n", 23, 0),),
                [(b"1",), (b"2",)],
                b"SELECT 2",
            )
        )
        read_until_sync_or_query(conn)

    port, thread, errors, _ = run_loopback_pg(_serve)
    client = make_sync_client(port)
    client.connect()
    try:
        cursor = client.cursor()
        if raise_exc:
            with pytest.raises(RuntimeError, match="boom"), cursor as entered:
                assert entered is cursor
                entered.execute("SELECT 1")
                assert entered.fetchone() == (1,)
                raise RuntimeError("boom")
        else:
            with cursor as entered:
                assert entered is cursor
                entered.execute("SELECT 1")
                assert entered.fetchone() == (1,)

        assert cursor.__exit__(None, None, None) is False
        with pytest.raises(InterfaceError):
            cursor.fetchone()
        with pytest.raises(InterfaceError):
            cursor.execute("SELECT 1")
    finally:
        client.close()
        thread.join(timeout=5.0)
    assert not errors


@pytest.mark.anyio
@pytest.mark.parametrize("raise_exc", [False, True])
async def test_async_cursor_context_manager_closes_on_exit(raise_exc: bool) -> None:
    """Verify AsyncPostgresCursor closes reliably and never suppresses exceptions on async exit."""

    def _serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        read_until_sync_or_query(conn)
        conn.sendall(
            _extended_ok(
                (),
                (("n", 23, 0),),
                [(b"1",), (b"2",)],
                b"SELECT 2",
            )
        )
        read_until_sync_or_query(conn)

    port, thread, errors, _ = run_loopback_pg(_serve)
    client = make_async_client(port)
    await client.connect()
    try:
        cursor = client.cursor()
        if raise_exc:
            with pytest.raises(RuntimeError, match="boom"):
                async with cursor as entered:
                    assert entered is cursor
                    await entered.execute("SELECT 1")
                    assert await entered.fetchone() == (1,)
                    raise RuntimeError("boom")
        else:
            async with cursor as entered:
                assert entered is cursor
                await entered.execute("SELECT 1")
                assert await entered.fetchone() == (1,)

        exit_aw = cursor.__aexit__(None, None, None)
        assert type(exit_aw).__name__ == "ReadyAwaitable"
        assert await exit_aw is False
        with pytest.raises(InterfaceError):
            await cursor.fetchone()
        with pytest.raises(InterfaceError):
            cursor.execute("SELECT 1")
    finally:
        await client.close()
        thread.join(timeout=5.0)
    assert not errors
