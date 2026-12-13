"""Unit and loopback tests for native PostgreSQL single-call query APIs."""

from __future__ import annotations

import asyncio
import socket
import struct
import threading
import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Literal

import pytest

from tests.unit.db._doubles import settle
from tests.unit.db.adapters.postgres._doubles.data_peers import (
    _bind_frame_stmt_params_and_formats,
    _parse_frame_stmt_and_sql,
    _reply_extended_query,
)
from tests.unit.db.adapters.postgres._doubles.wire import (
    CLIENT_FACTORIES,
    auth_ok_and_ready,
    error_response,
    extract_sql_from_frames,
    frame,
    make_async_client,
    read_startup,
    read_until_sync_or_query,
    run_loopback_pg,
)
from vertebra._vertebra import (
    IntegrityError,
    InterfaceError,
    NotFoundError,
    OperationalError,
    ProgrammingError,
)
from vertebra.db.adapters.postgres.types import (
    PG_UNCHANGED_TOAST,
)


def _reply_per_frame_extended(
    frames: Sequence[tuple[bytes, bytes]],
    param_oids: Sequence[int],
    cols: Sequence[tuple[str, int]],
    rows: Sequence[Sequence[str | None]],
    command_tag: str,
    tx_status: bytes = b"I",
) -> bytes:
    """Answer extended frames per-frame, matching Bind result format codes for cold and cached runs."""
    result_fmts: list[int] = []
    for tag, body in frames:
        if tag == b"B":
            _, _, result_fmts = _bind_frame_stmt_params_and_formats(body)
            break
    if cols:
        return _reply_extended_query(frames, param_oids, cols, rows, command_tag, tx_status, result_fmts)
    pdesc = frame(
        b"t",
        struct.pack("!h", len(param_oids)) + b"".join(struct.pack("!I", oid) for oid in param_oids),
    )
    parts: list[bytes] = []
    for tag, body in frames:
        if tag == b"P":
            parts.append(frame(b"1", b""))
        elif tag == b"D":
            if body[:1] == b"S":
                parts.append(pdesc)
                parts.append(frame(b"n", b""))
            else:
                parts.append(frame(b"n", b""))
        elif tag == b"B":
            parts.append(frame(b"2", b""))
        elif tag == b"E":
            parts.append(frame(b"C", command_tag.encode("ascii") + b"\x00"))
        elif tag == b"C":
            parts.append(frame(b"3", b""))
        elif tag == b"S":
            parts.append(frame(b"Z", tx_status))
    return b"".join(parts)


def _resolve_batch_sql(frames: Sequence[tuple[bytes, bytes]], prepared: dict[str, str]) -> str:
    """Resolve SQL for a cold or cached extended batch, recording newly parsed statement names."""
    for tag, body in frames:
        if tag == b"Q":
            return body.rstrip(b"\x00").decode("utf-8")
        if tag == b"P":
            stmt_name, sql = _parse_frame_stmt_and_sql(body)
            prepared[stmt_name] = sql
            return sql
    for tag, body in frames:
        if tag == b"B":
            stmt_name, _, _ = _bind_frame_stmt_params_and_formats(body)
            return prepared.get(stmt_name, "")
    return ""


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_single_call_select_equality_dicts_and_null(mode: Literal["sync", "async"]) -> None:
    """Verify fetch_rows matches cursor output on cold and cached runs, fetch_dicts builds dicts, and fetch_value returns NULL as None."""

    def _serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        prepared: dict[str, str] = {}
        while True:
            frames = read_until_sync_or_query(conn)
            if any(tag == b"X" for tag, _ in frames):
                break
            sql = _resolve_batch_sql(frames, prepared)
            if sql == "SELECT 1 AS a, 'x' AS b":
                conn.sendall(
                    _reply_per_frame_extended(
                        frames,
                        (),
                        (("a", 23), ("b", 25)),
                        [("1", "x")],
                        "SELECT 1",
                    )
                )
            elif sql == "SELECT 1 AS dup, 2 AS dup":
                conn.sendall(
                    _reply_per_frame_extended(
                        frames,
                        (),
                        (("dup", 23), ("dup", 23)),
                        [("1", "2")],
                        "SELECT 1",
                    )
                )
            elif sql == "SELECT NULL":
                conn.sendall(
                    _reply_per_frame_extended(
                        frames,
                        (),
                        (("val", 25),),
                        [(None,)],
                        "SELECT 1",
                    )
                )
            else:
                raise AssertionError(f"unexpected SQL: {sql!r}")

    port, thread, errors, _ = run_loopback_pg(_serve)
    client = CLIENT_FACTORIES[mode](port)
    await settle(mode, client.connect())
    try:
        sql = "SELECT 1 AS a, 'x' AS b"
        cur = client.cursor()
        await settle(mode, cur.execute(sql))
        cur_rows = await settle(mode, cur.fetchall())
        assert cur.description is not None
        cur_names = tuple(col[0] for col in cur.description)
        await settle(mode, cur.close())

        rows, names = await settle(mode, client.fetch_rows(sql))
        assert rows == cur_rows
        assert names == cur_names

        assert await settle(mode, client.fetch_dicts(sql)) == [{"a": 1, "b": "x"}]
        assert await settle(mode, client.fetch_dicts("SELECT 1 AS dup, 2 AS dup")) == [{"dup": 2}]
        assert await settle(mode, client.fetch_value("SELECT NULL")) is None
    finally:
        await settle(mode, client.close())
        thread.join(timeout=5.0)
    assert not errors


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_single_call_empty_result_no_result_set_dml_and_returning(mode: Literal["sync", "async"]) -> None:
    """Verify empty result sets, DDL without result set, DML counts, and INSERT RETURNING on sync and async clients."""

    def _serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        prepared: dict[str, str] = {}
        while True:
            frames = read_until_sync_or_query(conn)
            if any(tag == b"X" for tag, _ in frames):
                break
            sql = _resolve_batch_sql(frames, prepared)
            if sql == "SELECT 1 AS a WHERE false":
                conn.sendall(_reply_per_frame_extended(frames, (), (("a", 23),), [], "SELECT 0"))
            elif sql == "CREATE TABLE t (id int)":
                conn.sendall(_reply_per_frame_extended(frames, (), (), [], "CREATE TABLE"))
            elif sql == "UPDATE t SET v = 1":
                conn.sendall(_reply_per_frame_extended(frames, (), (), [], "UPDATE 2"))
            elif sql == "INSERT INTO t VALUES (1) RETURNING id":
                conn.sendall(_reply_per_frame_extended(frames, (), (("id", 23),), [("42",)], "INSERT 0 1"))
            else:
                raise AssertionError(f"unexpected SQL: {sql!r}")

    port, thread, errors, _ = run_loopback_pg(_serve)
    client = CLIENT_FACTORIES[mode](port)
    await settle(mode, client.connect())
    try:
        assert await settle(mode, client.fetch_rows("SELECT 1 AS a WHERE false")) == ([], ("a",))
        assert await settle(mode, client.fetch_dicts("SELECT 1 AS a WHERE false")) == []
        with pytest.raises(NotFoundError, match="Query returned no rows"):
            await settle(mode, client.fetch_value("SELECT 1 AS a WHERE false"))

        assert await settle(mode, client.fetch_rows("CREATE TABLE t (id int)")) == ([], ())
        assert await settle(mode, client.fetch_dicts("CREATE TABLE t (id int)")) == []
        with pytest.raises(NotFoundError, match="Query returned no rows"):
            await settle(mode, client.fetch_value("CREATE TABLE t (id int)"))
        assert await settle(mode, client.execute_dml("CREATE TABLE t (id int)")) == (0, None)

        assert await settle(mode, client.execute_dml("UPDATE t SET v = 1")) == (2, None)

        assert await settle(mode, client.fetch_rows("INSERT INTO t VALUES (1) RETURNING id")) == ([(42,)], ("id",))
        assert await settle(mode, client.execute_dml("INSERT INTO t VALUES (1) RETURNING id")) == (1, None)
    finally:
        await settle(mode, client.close())
        thread.join(timeout=5.0)
    assert not errors


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_single_call_parameters_and_validation_errors(mode: Literal["sync", "async"]) -> None:
    """Verify named params, empty params, mismatched positional params, and unsupported parameter errors."""
    seen_sql: list[str] = []

    def _serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        prepared: dict[str, str] = {}
        while True:
            frames = read_until_sync_or_query(conn)
            if any(tag == b"X" for tag, _ in frames):
                break
            sql = _resolve_batch_sql(frames, prepared)
            seen_sql.append(sql)
            if sql == "SELECT $1::int":
                conn.sendall(_reply_per_frame_extended(frames, (23,), (("n", 23),), [("7",)], "SELECT 1"))
            elif sql == "SELECT 1":
                conn.sendall(_reply_per_frame_extended(frames, (), (("v", 23),), [("1",)], "SELECT 1"))
            else:
                raise AssertionError(f"unexpected SQL: {sql!r}")

    port, thread, errors, _ = run_loopback_pg(_serve)
    client = CLIENT_FACTORIES[mode](port)
    await settle(mode, client.connect())
    try:
        assert await settle(mode, client.fetch_value("SELECT %(n)s::int", {"n": 7})) == 7
        assert await settle(mode, client.fetch_value("SELECT 1", ())) == 1

        with pytest.raises(ProgrammingError):
            client.fetch_rows("SELECT 1", (1,))
        with pytest.raises(ProgrammingError):
            client.fetch_value("SELECT 1", (1,))
        with pytest.raises(InterfaceError):
            client.fetch_value("SELECT %s", (PG_UNCHANGED_TOAST,))
    finally:
        await settle(mode, client.close())
        thread.join(timeout=5.0)
    assert not errors
    assert seen_sql == ["SELECT $1::int", "SELECT 1"]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_single_call_timeout_and_server_error(mode: Literal["sync", "async"]) -> None:
    """Verify unique violation raises IntegrityError(23505) and timeout matches cursor exception class."""

    def _serve_unique(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        read_until_sync_or_query(conn)
        conn.sendall(error_response("23505", "duplicate key value violates unique constraint") + frame(b"Z", b"I"))
        read_until_sync_or_query(conn)

    port, thread, errors, _ = run_loopback_pg(_serve_unique)
    client = CLIENT_FACTORIES[mode](port)
    await settle(mode, client.connect())
    try:
        with pytest.raises(IntegrityError) as exc_info:
            await settle(mode, client.execute_dml("INSERT INTO t VALUES (1)"))
        assert exc_info.value.sqlstate == "23505"
    finally:
        await settle(mode, client.close())
        thread.join(timeout=5.0)
    assert not errors

    async def _run_timeout(use_single_call: bool) -> type[BaseException]:
        release = threading.Event()

        def _serve_delay(conn: socket.socket) -> None:
            read_startup(conn)
            conn.sendall(auth_ok_and_ready())
            read_until_sync_or_query(conn)
            release.wait(timeout=5.0)

        t_port, t_thread, _t_errors, _ = run_loopback_pg(_serve_delay)
        t_client = CLIENT_FACTORIES[mode](t_port)
        await settle(mode, t_client.connect())
        try:
            if use_single_call:
                with pytest.raises(OperationalError) as exc_info:
                    await settle(mode, t_client.fetch_value("SELECT pg_sleep(1)", timeout=0.05))
                return type(exc_info.value)
            cur = t_client.cursor()
            with pytest.raises(OperationalError) as exc_info:
                await settle(mode, cur.execute("SELECT pg_sleep(1)", timeout=0.05))
            return type(exc_info.value)
        finally:
            release.set()
            await settle(mode, t_client.close())
            t_thread.join(timeout=5.0)

    single_exc = await _run_timeout(use_single_call=True)
    cursor_exc = await _run_timeout(use_single_call=False)
    assert single_exc is cursor_exc
    assert issubclass(single_exc, OperationalError)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_single_call_in_transaction_rollback(mode: Literal["sync", "async"]) -> None:
    """Verify client single-call methods run inside an open transaction without starting one and respect rollback."""
    seen_commands: list[str] = []

    def _serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        tx_status = b"I"
        staged: list[int] = []
        committed: list[int] = []
        prepared: dict[str, str] = {}
        while True:
            frames = read_until_sync_or_query(conn)
            if any(tag == b"X" for tag, _ in frames):
                break
            sql = _resolve_batch_sql(frames, prepared)
            seen_commands.append(sql)
            upper = sql.upper()
            if upper == "BEGIN":
                tx_status = b"T"
                staged = list(committed)
                conn.sendall(frame(b"C", b"BEGIN\x00") + frame(b"Z", tx_status))
            elif upper == "ROLLBACK":
                tx_status = b"I"
                staged = list(committed)
                conn.sendall(frame(b"C", b"ROLLBACK\x00") + frame(b"Z", tx_status))
            elif upper.startswith("INSERT"):
                if tx_status == b"T":
                    staged.append(1)
                else:
                    committed.append(1)
                    staged = list(committed)
                conn.sendall(_reply_per_frame_extended(frames, (), (), [], "INSERT 0 1", tx_status))
            elif "COUNT(*)" in upper:
                count = len(staged) if tx_status == b"T" else len(committed)
                conn.sendall(
                    _reply_per_frame_extended(frames, (), (("count", 23),), [(str(count),)], "SELECT 1", tx_status)
                )
            else:
                raise AssertionError(f"unexpected SQL: {sql!r}")

    port, thread, errors, _ = run_loopback_pg(_serve)
    client = CLIENT_FACTORIES[mode](port)
    await settle(mode, client.connect())
    try:
        await settle(mode, client.begin())
        assert await settle(mode, client.execute_dml("INSERT INTO t VALUES (1)")) == (1, None)
        assert await settle(mode, client.fetch_value("SELECT COUNT(*) FROM t")) == 1
        await settle(mode, client.rollback())
        assert await settle(mode, client.fetch_value("SELECT COUNT(*) FROM t")) == 0
    finally:
        await settle(mode, client.close())
        thread.join(timeout=5.0)
    assert not errors
    assert sum(1 for cmd in seen_commands if cmd.upper() == "BEGIN") == 1


@pytest.mark.anyio
async def test_async_single_call_cancellation() -> None:
    """Verify cancelling an in-flight fetch_rows sends CancelRequest and cancelling a queued call leaves the client usable."""
    first_started = threading.Event()
    release_first = threading.Event()

    def _serve_queued(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        prepared: dict[str, str] = {}
        while True:
            frames = read_until_sync_or_query(conn)
            if any(tag == b"X" for tag, _ in frames):
                break
            sql = _resolve_batch_sql(frames, prepared)
            if sql == "SELECT 1 AS first":
                first_started.set()
                assert release_first.wait(timeout=5.0)
                conn.sendall(_reply_per_frame_extended(frames, (), (("first", 23),), [("1",)], "SELECT 1"))
            elif sql == "SELECT 3 AS after_cancel":
                conn.sendall(_reply_per_frame_extended(frames, (), (("after_cancel", 23),), [("3",)], "SELECT 1"))
            else:
                raise AssertionError(f"unexpected SQL: {sql!r}")

    q_port, q_thread, q_errors, _ = run_loopback_pg(_serve_queued)
    q_client = make_async_client(q_port)
    await q_client.connect()
    try:

        async def _run_first() -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
            return await q_client.fetch_rows("SELECT 1 AS first")

        async def _run_queued() -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
            return await q_client.fetch_rows("SELECT 2 AS cancelled")

        first_task = asyncio.create_task(_run_first())
        assert await asyncio.to_thread(first_started.wait, 5.0)

        queued_task = asyncio.create_task(_run_queued())
        await asyncio.sleep(0)
        queued_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await queued_task

        release_first.set()
        assert await first_task == ([(1,)], ("first",))
        assert await q_client.fetch_rows("SELECT 3 AS after_cancel") == ([(3,)], ("after_cancel",))
    finally:
        release_first.set()
        await q_client.close()
        q_thread.join(timeout=5.0)
    assert not q_errors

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
            assert "pg_sleep" in extract_sql_from_frames(f1)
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

            async def _run_sleep() -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
                return await client.fetch_rows("SELECT pg_sleep(5)")

            task = asyncio.create_task(_run_sleep())
            assert await asyncio.to_thread(sleep_started.wait, 5.0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            assert await asyncio.to_thread(cancel_received.wait, 5.0)
            deadline = time.monotonic() + 5.0
            while not client.closed and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            assert client.closed
            with pytest.raises(InterfaceError, match="session is not connected"):
                await client.fetch_rows("SELECT 1")
        finally:
            await client.close()
        server_future.result(timeout=5.0)

    assert cancel_payload == [struct.pack("!iiii", 16, 80877102, 101, 202)]


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_wire_options_fail_before_connecting(mode: Literal["sync", "async"]) -> None:
    client = CLIENT_FACTORIES[mode](5432)
    for fetch in (client.fetch_json_bytes, client.fetch_msgpack_bytes, client.fetch_raw_json_value):
        for status in (-1, 99, 600):
            with pytest.raises(ValueError, match="status"):
                fetch("SELECT 1", status=status)
    with pytest.raises(ValueError, match="json_decode_mode"):
        client.fetch_rows("SELECT 1", json_decode_mode="other")
    with pytest.raises(ValueError, match="json_decode_mode"):
        client.fetch_structs("SELECT 1", None, dict, json_decode_mode="other")


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_wire_responses_and_struct_projection(mode: Literal["sync", "async"]) -> None:
    """Run raw, decoded, and typed projections over one real protocol connection."""
    import msgspec

    from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse

    class Record(msgspec.Struct, kw_only=True):
        doc: Any
        id: int

    document = '{"n" : 2}'
    select = "SELECT 1 AS id, doc FROM records"
    scalar = "SELECT doc FROM records"
    cases: dict[str, tuple[Sequence[tuple[str, int]], Sequence[Sequence[str | None]]]] = {
        select: ((("id", 23), ("doc", 114)), [("1", document)]),
        scalar: ((("doc", 114),), [(document,)]),
        "SELECT NULL": ((("doc", 114),), [(None,)]),
        "SELECT 'bad'": ((("doc", 25),), [("bad",)]),
        "SELECT doc FROM empty": ((("doc", 114),), []),
    }

    def serve(conn: socket.socket) -> None:
        read_startup(conn)
        conn.sendall(auth_ok_and_ready())
        prepared: dict[str, str] = {}
        while True:
            frames = read_until_sync_or_query(conn)
            if any(tag == b"X" for tag, _ in frames):
                return
            sql = _resolve_batch_sql(frames, prepared)
            columns, rows = cases[sql]
            conn.sendall(_reply_per_frame_extended(frames, (), columns, rows, f"SELECT {len(rows)}"))

    port, thread, errors, _ = run_loopback_pg(serve)
    client = CLIENT_FACTORIES[mode](port)
    await settle(mode, client.connect())
    try:
        response = await settle(mode, client.fetch_json_bytes(select, status=201))
        assert isinstance(response, RawJsonResponse)
        assert response.status == 201
        assert bytes(response) == b'[{"id":1,"doc":{"n" : 2}}]'
        packed = await settle(mode, client.fetch_msgpack_bytes(select))
        assert isinstance(packed, RawMsgPackResponse)
        assert msgspec.msgpack.decode(packed) == [{"id": 1, "doc": {"n": 2}}]
        raw = await settle(mode, client.fetch_raw_json_value(scalar))
        assert bytes(raw) == document.encode()
        assert bytes(await settle(mode, client.fetch_raw_json_value("SELECT NULL"))) == b"null"
        assert await settle(mode, client.fetch_raw_json_value("SELECT doc FROM empty")) is None
        with pytest.raises(ValueError, match="JSON"):
            await settle(mode, client.fetch_raw_json_value("SELECT 'bad'"))
        rows, names = await settle(mode, client.fetch_rows(select, json_decode_mode="raw"))
        assert names == ("id", "doc")
        assert rows == [(1, msgspec.Raw(document.encode()))]
        structs = await settle(mode, client.fetch_structs(select, None, Record, json_decode_mode="raw"))
        assert structs == [Record(doc=msgspec.Raw(document.encode()), id=1)]
        decoded = await settle(mode, client.fetch_structs(select, None, Record))
        assert decoded == [Record(doc={"n": 2}, id=1)]
    finally:
        await settle(mode, client.close())
        thread.join(timeout=5.0)
    assert not errors
