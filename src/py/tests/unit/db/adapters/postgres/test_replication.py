"""Unit and scripted wire-protocol tests for AsyncPostgresReplication and client replication entrypoints."""

import asyncio
import contextlib
import gc
import socket
import struct
import threading
from collections.abc import Awaitable, Callable, Generator
from dataclasses import dataclass, field
from typing import Any, cast

import pytest

from tests.unit.db.adapters.postgres._doubles.notification_harness import _DrainerController
from vertebra.db import (
    DataError,
    InterfaceError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
)
from vertebra.db.adapters.postgres._native import (
    AsyncPostgresClient,
    AsyncPostgresPool,
    AsyncPostgresReplication,
)
from vertebra.db.adapters.postgres.change_stream import (
    AsyncPostgresChangeStreamSource,
    MemoryPostgresCheckpointStore,
    PostgresChangeConfig,
)
from vertebra.db.adapters.postgres.config import PostgreSQLConfig
from vertebra.db.adapters.postgres.driver import AsyncPostgreSQLDriver
from vertebra.db.adapters.postgres.types import (
    PG_UNCHANGED_TOAST,
    PostgresReplicationIdentity,
    PostgresReplicationRecord,
)


async def _as_coro(awaitable: Awaitable[Any], started: asyncio.Event | None = None) -> Any:
    """Wrap a native TaskAwaitable inside a Python coroutine for asyncio.create_task."""
    if started is not None:
        started.set()
    return await awaitable


def _pg_frame(tag: bytes, body: bytes) -> bytes:
    """Encode a 5-byte PostgreSQL Protocol 3.0 backend wire frame."""
    return tag + struct.pack("!i", len(body) + 4) + body


def _pg_auth_ready(pid: int) -> bytes:
    """Encode AuthenticationOk, ParameterStatus headers, BackendKeyData, and ReadyForQuery('I')."""
    return b"".join(
        (
            _pg_frame(b"R", struct.pack("!i", 0)),
            _pg_frame(b"S", b"server_version\x0016.4\x00"),
            _pg_frame(b"S", b"client_encoding\x00UTF8\x00"),
            _pg_frame(b"S", b"DateStyle\x00ISO, MDY\x00"),
            _pg_frame(b"S", b"TimeZone\x00UTC\x00"),
            _pg_frame(b"K", struct.pack("!ii", pid, 60_000 + pid)),
            _pg_frame(b"Z", b"I"),
        )
    )


def _pg_error(severity: str, sqlstate: str, message: str) -> bytes:
    """Encode a PostgreSQL ErrorResponse ('E') backend frame."""
    body = (
        b"S"
        + severity.encode("ascii")
        + b"\x00V"
        + severity.encode("ascii")
        + b"\x00C"
        + sqlstate.encode("ascii")
        + b"\x00M"
        + message.encode("utf-8")
        + b"\x00\x00"
    )
    return _pg_frame(b"E", body)


def _pg_text_row_description(columns: list[tuple[str, int]]) -> bytes:
    """Encode a PostgreSQL RowDescription ('T') frame with text-format columns."""
    out = bytearray(struct.pack("!h", len(columns)))
    for name, oid in columns:
        out.extend(name.encode("utf-8") + b"\x00")
        out.extend(struct.pack("!ihihih", 0, 0, oid, -1, -1, 0))
    return _pg_frame(b"T", bytes(out))


def _pg_data_row(
    cells: list[str | None],
    columns: list[tuple[str, int]] | None = None,
    result_formats: list[int] | None = None,
) -> bytes:
    """Encode a PostgreSQL DataRow ('D') frame honoring binary bool/int4 when requested."""
    out = bytearray(struct.pack("!h", len(cells)))
    for idx, cell in enumerate(cells):
        if cell is None:
            out.extend(struct.pack("!i", -1))
            continue
        fmt = 0
        if result_formats:
            fmt = (
                result_formats[0]
                if len(result_formats) == 1
                else (result_formats[idx] if idx < len(result_formats) else 0)
            )
        oid = columns[idx][1] if columns and idx < len(columns) else 25
        if fmt == 1 and oid == 16:
            raw = b"\x01" if cell.lower() in ("t", "true", "1") else b"\x00"
        elif fmt == 1 and oid == 23:
            raw = struct.pack("!i", int(cell))
        else:
            raw = cell.encode("utf-8")
        out.extend(struct.pack("!i", len(raw)) + raw)
    return _pg_frame(b"D", bytes(out))


def _pg_extended_select(
    columns: list[tuple[str, int]],
    rows: list[list[str | None]],
    *,
    tag: str = "SELECT 1",
    has_parse: bool = True,
    has_describe_stmt: bool = True,
    has_describe_portal: bool = False,
    has_close_portal: bool = False,
    param_oids: list[int] | None = None,
    result_formats: list[int] | None = None,
) -> bytes:
    """Encode ParseComplete/ParameterDescription/RowDescription/BindComplete/DataRow/CommandComplete/CloseComplete/ReadyForQuery."""
    out = bytearray()
    if has_parse:
        out.extend(_pg_frame(b"1", b""))
    if has_describe_stmt:
        oids = [25] if param_oids is None else param_oids
        out.extend(_pg_frame(b"t", struct.pack(f"!h{len(oids)}i", len(oids), *oids)))
        out.extend(_pg_text_row_description(columns))
    out.extend(_pg_frame(b"2", b""))
    if has_describe_portal:
        out.extend(_pg_text_row_description(columns))
    for row in rows:
        out.extend(_pg_data_row(row, columns=columns, result_formats=result_formats))
    out.extend(_pg_frame(b"C", tag.encode("utf-8") + b"\x00"))
    if has_close_portal:
        out.extend(_pg_frame(b"3", b""))
    out.extend(_pg_frame(b"Z", b"I"))
    return bytes(out)


def _pg_identify_system(
    systemid: str,
    timeline: str,
    xlogpos: str,
    dbname: str | None,
) -> bytes:
    """Encode a full IDENTIFY_SYSTEM RowDescription + DataRow + CommandComplete + ReadyForQuery reply."""
    cols = [("systemid", 25), ("timeline", 23), ("xlogpos", 25), ("dbname", 25)]
    return b"".join(
        (
            _pg_text_row_description(cols),
            _pg_data_row([systemid, timeline, xlogpos, dbname]),
            _pg_frame(b"C", b"IDENTIFY_SYSTEM\x00"),
            _pg_frame(b"Z", b"I"),
        )
    )


def _pg_xlog_data(lsn: int, payload: bytes) -> bytes:
    """Wrap one pgoutput message payload inside a CopyData('d') XLogData('w') wire frame."""
    header = struct.pack("!BQQq", ord("w"), lsn, lsn, 0)
    return _pg_frame(b"d", header + payload)


def _pgoutput_relation(
    relation_oid: int,
    namespace: str,
    name: str,
    replica_identity: bytes,
    columns: list[tuple[bool, str, int, int]],
) -> bytes:
    """Encode a pgoutput v1 Relation ('R') payload."""
    out = bytearray()
    out.extend(b"R")
    out.extend(struct.pack("!I", relation_oid))
    out.extend(namespace.encode("utf-8") + b"\x00")
    out.extend(name.encode("utf-8") + b"\x00")
    out.extend(replica_identity)
    out.extend(struct.pack("!H", len(columns)))
    for is_key, col_name, type_oid, type_mod in columns:
        out.extend(struct.pack("!B", 1 if is_key else 0))
        out.extend(col_name.encode("utf-8") + b"\x00")
        out.extend(struct.pack("!Ii", type_oid, type_mod))
    return bytes(out)


def _pgoutput_tuple(cells: list[tuple[str, bytes | None]]) -> bytes:
    """Encode pgoutput TupleData cells tagged with 'n', 'u', 't', or 'b'."""
    out = bytearray(struct.pack("!H", len(cells)))
    for kind, data in cells:
        if kind == "n":
            out.extend(b"n")
        elif kind == "u":
            out.extend(b"u")
        else:
            assert data is not None
            out.extend(kind.encode("ascii"))
            out.extend(struct.pack("!i", len(data)) + data)
    return bytes(out)


def _pgoutput_begin(final_lsn: int, commit_ts_us: int, xid: int) -> bytes:
    """Encode a pgoutput Begin ('B') payload."""
    return b"B" + struct.pack("!QqI", final_lsn, commit_ts_us, xid)


def _pgoutput_insert(relation_oid: int, cells: list[tuple[str, bytes | None]]) -> bytes:
    """Encode a pgoutput Insert ('I') payload."""
    return b"I" + struct.pack("!IB", relation_oid, ord("N")) + _pgoutput_tuple(cells)


def _pgoutput_update(
    relation_oid: int,
    old_kind: bytes | None,
    old_cells: list[tuple[str, bytes | None]] | None,
    new_cells: list[tuple[str, bytes | None]],
) -> bytes:
    """Encode a pgoutput Update ('U') payload with optional key/full old tuple."""
    out = bytearray(b"U" + struct.pack("!I", relation_oid))
    if old_kind is not None and old_cells is not None:
        out.extend(old_kind)
        out.extend(_pgoutput_tuple(old_cells))
    out.extend(b"N")
    out.extend(_pgoutput_tuple(new_cells))
    return bytes(out)


def _pgoutput_delete(
    relation_oid: int,
    old_kind: bytes,
    old_cells: list[tuple[str, bytes | None]],
) -> bytes:
    """Encode a pgoutput Delete ('D') payload."""
    return b"D" + struct.pack("!I", relation_oid) + old_kind + _pgoutput_tuple(old_cells)


def _pgoutput_truncate(relation_oids: list[int], *, cascade: bool, restart_identity: bool) -> bytes:
    """Encode a pgoutput Truncate ('T') payload."""
    options = (1 if cascade else 0) | (2 if restart_identity else 0)
    out = bytearray(b"T" + struct.pack("!IB", len(relation_oids), options))
    for oid in relation_oids:
        out.extend(struct.pack("!I", oid))
    return bytes(out)


def _pgoutput_message(
    *,
    transactional: bool,
    lsn: int,
    prefix: str,
    content: bytes,
) -> bytes:
    """Encode a pgoutput Message ('M') payload."""
    return (
        b"M"
        + struct.pack("!BQ", 1 if transactional else 0, lsn)
        + prefix.encode("utf-8")
        + b"\x00"
        + struct.pack("!i", len(content))
        + content
    )


def _pgoutput_commit(flags: int, commit_lsn: int, commit_end_lsn: int, commit_ts_us: int) -> bytes:
    """Encode a pgoutput Commit ('C') payload."""
    return b"C" + struct.pack("!BQQq", flags, commit_lsn, commit_end_lsn, commit_ts_us)


@dataclass
class _ReplicationPeerSpec:
    """Configurable scripted backend state for logical replication protocol sessions."""

    system_id: str = "7399000000000001"
    timeline: str = "1"
    xlogpos: str = "2/500"
    database: str = "appdb"
    slot_name: str = "vtb_slot"
    publication_name: str = "vtb_pub"
    restart_lsn: str = "1/100"
    confirmed_flush_lsn: str = "1/200"
    active: str = "f"
    slot_exists: bool = True
    slot_type: str = "logical"
    slot_plugin: str = "pgoutput"
    slot_database: str | None = None
    slot_active_sequence: list[str] = field(default_factory=list)
    pub_exists: bool = True
    create_slot_error: tuple[str, str] | None = None
    drop_slot_error: tuple[str, str] | None = None
    ddl_error: tuple[str, str] | None = None
    pub_rows: list[list[str | None]] = field(
        default_factory=lambda: [["vtb_pub", "f", "t", "t", "t", "f", "f", "public", "items", None, None]]
    )
    wal_chunks: list[bytes] = field(default_factory=list)
    start_error: tuple[str, str] | None = None
    hang_before_identify_reply: threading.Event | None = None


class _ReplicationSession:
    """Single accepted backend TCP connection on _ScriptedReplicationServer."""

    def __init__(
        self,
        conn: socket.socket,
        startup_params: dict[str, str],
        on_close: Callable[[], None] | None = None,
    ) -> None:
        """Store startup parameters and initialize synchronization primitives."""
        self._conn = conn
        self.startup_params = startup_params
        self._on_close = on_close
        self._write_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._closed = False
        self._ack_waiters: list[tuple[asyncio.AbstractEventLoop, int, asyncio.Event]] = []
        self._close_waiters: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []
        self.simple_queries: list[str] = []
        self.extended_queries: list[tuple[str, list[str | bool | None]]] = []
        self.prepared_sql: dict[str, str] = {}
        self.standby_acks: list[int] = []
        self.saw_copy_done = False

    @property
    def is_closed(self) -> bool:
        """Return True once the session socket handler has exited."""
        with self._state_lock:
            return self._closed

    def send_raw(self, data: bytes) -> None:
        """Write raw backend frames synchronously under the write lock."""
        with self._write_lock, contextlib.suppress(OSError):
            self._conn.sendall(data)

    def push_xlog(self, lsn: int, payload: bytes) -> None:
        """Push one CopyData XLogData('w') frame over the active CopyBoth stream."""
        self.send_raw(_pg_xlog_data(lsn, payload))

    def close_from_peer(self) -> None:
        """Forcefully shut down and close the backend TCP socket."""
        with self._write_lock:
            with contextlib.suppress(OSError):
                self._conn.shutdown(socket.SHUT_RDWR)
            with contextlib.suppress(OSError):
                self._conn.close()

    def _record_standby_ack(self, flush_lsn: int) -> None:
        """Record one StandbyStatusUpdate ack and wake matching async waiters."""
        with self._state_lock:
            self.standby_acks.append(flush_lsn)
            ack_count = len(self.standby_acks)
            if self._ack_waiters:
                remaining: list[tuple[asyncio.AbstractEventLoop, int, asyncio.Event]] = []
                for loop, target, ev in self._ack_waiters:
                    if ack_count >= target:
                        loop.call_soon_threadsafe(ev.set)
                    else:
                        remaining.append((loop, target, ev))
                self._ack_waiters = remaining

    async def wait_for_ack_count_async(self, count: int, *, timeout: float) -> bool:
        """Await at least count StandbyStatusUpdate acks on this session."""
        loop = asyncio.get_running_loop()
        ev = asyncio.Event()
        with self._state_lock:
            if len(self.standby_acks) >= count:
                return True
            self._ack_waiters.append((loop, count, ev))
        try:
            await asyncio.wait_for(ev.wait(), timeout=timeout)
        except TimeoutError:
            with self._state_lock:
                self._ack_waiters = [item for item in self._ack_waiters if item[2] is not ev]
                return len(self.standby_acks) >= count
        else:
            return True

    async def wait_closed_async(self, *, timeout: float) -> bool:
        """Await session closure on the server without polling."""
        loop = asyncio.get_running_loop()
        ev = asyncio.Event()
        with self._state_lock:
            if self._closed:
                return True
            self._close_waiters.append((loop, ev))
        try:
            await asyncio.wait_for(ev.wait(), timeout=timeout)
        except TimeoutError:
            with self._state_lock:
                self._close_waiters = [item for item in self._close_waiters if item[1] is not ev]
                return self._closed
        else:
            return True

    def _mark_closed(self) -> None:
        """Mark session closed after reader exit."""
        with self._state_lock:
            self._closed = True
            for loop, ev in self._close_waiters:
                loop.call_soon_threadsafe(ev.set)
            self._close_waiters.clear()
        if self._on_close is not None:
            self._on_close()


class _ScriptedReplicationServer:
    """Multi-generation scripted PostgreSQL Protocol 3.0 replication server."""

    def __init__(
        self,
        spec_factory: Callable[[int, dict[str, str]], _ReplicationPeerSpec],
    ) -> None:
        """Bind loopback socket and spawn background accept thread."""
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(16)
        self._sock.settimeout(0.05)
        self.port: int = self._sock.getsockname()[1]
        self._spec_factory = spec_factory
        self._cond = threading.Condition()
        self._stop = threading.Event()
        self._accept_count = 0
        self._sessions: list[_ReplicationSession] = []
        self._workers: list[threading.Thread] = []
        self._accept_waiters: list[tuple[asyncio.AbstractEventLoop, int, asyncio.Event]] = []
        self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._accept_thread.start()

    @property
    def accept_count(self) -> int:
        """Return total accepted TCP connections."""
        with self._cond:
            return self._accept_count

    def session(self, index: int) -> _ReplicationSession:
        """Return accepted session by index."""
        with self._cond:
            return self._sessions[index]

    def session_or_none(self, index: int) -> _ReplicationSession | None:
        """Return accepted session by index when startup completed, or None if dropped early."""
        with self._cond:
            return self._sessions[index] if index < len(self._sessions) else None

    def _notify_state_locked(self) -> None:
        """Notify Condition and async waiters under self._cond."""
        self._cond.notify_all()
        if self._accept_waiters:
            remaining: list[tuple[asyncio.AbstractEventLoop, int, asyncio.Event]] = []
            for loop, count, ev in self._accept_waiters:
                if self._accept_count >= count:
                    loop.call_soon_threadsafe(ev.set)
                else:
                    remaining.append((loop, count, ev))
            self._accept_waiters = remaining

    def _on_session_closed(self) -> None:
        """Wake live-connection waiters when a backend session terminates."""
        with self._cond:
            self._notify_state_locked()

    async def wait_for_accept_count_async(self, count: int, *, timeout: float) -> bool:
        """Wait asynchronously until at least count TCP sockets have been accepted."""
        loop = asyncio.get_running_loop()
        ev = asyncio.Event()
        with self._cond:
            if self._accept_count >= count:
                return True
            self._accept_waiters.append((loop, count, ev))
        try:
            await asyncio.wait_for(ev.wait(), timeout=timeout)
        except TimeoutError:
            with self._cond:
                self._accept_waiters = [item for item in self._accept_waiters if item[2] is not ev]
                return self._accept_count >= count
        else:
            return True

    def wait_for_live_connections(self, expected: int, *, timeout: float) -> bool:
        """Wait synchronously until live connection count matches expected."""
        with self._cond:
            return self._cond.wait_for(
                lambda: sum(0 if s.is_closed else 1 for s in self._sessions) == expected,
                timeout=timeout,
            )

    def stop(self) -> None:
        """Stop listener socket and close active backend connections."""
        self._stop.set()
        with contextlib.suppress(OSError):
            self._sock.close()
        with self._cond:
            sessions = list(self._sessions)
            workers = list(self._workers)
        for sess in sessions:
            sess.close_from_peer()
        self._accept_thread.join(timeout=2.0)
        for worker in workers:
            worker.join(timeout=2.0)

    def _accept_loop(self) -> None:
        """Accept connections until stopped."""
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            conn.settimeout(0.2)
            with self._cond:
                self._accept_count += 1
                idx = self._accept_count
                self._notify_state_locked()
            t = threading.Thread(target=self._serve, args=(conn, idx), daemon=True)
            with self._cond:
                self._workers.append(t)
            t.start()

    @staticmethod
    def _recv_exact(conn: socket.socket, n: int) -> bytes | None:
        """Read exact byte count or return None on EOF."""
        buf = bytearray()
        while len(buf) < n:
            try:
                chunk = conn.recv(n - len(buf))
            except TimeoutError:
                return None
            except OSError:
                return None
            if not chunk:
                return None
            buf.extend(chunk)
        return bytes(buf)

    @classmethod
    def _recv_exact_poll(cls, conn: socket.socket, n: int, stop: threading.Event) -> bytes | None:
        """Read exact byte count polling socket timeouts until stop or EOF."""
        buf = bytearray()
        while len(buf) < n and not stop.is_set():
            try:
                chunk = conn.recv(n - len(buf))
            except TimeoutError:
                continue
            except OSError:
                return None
            if not chunk:
                return None
            buf.extend(chunk)
        return bytes(buf) if len(buf) == n else None

    @classmethod
    def _read_startup(cls, conn: socket.socket) -> dict[str, str] | None:
        """Read optional SSLRequest ('N') and PostgreSQL 3.0 StartupMessage."""
        hdr = cls._recv_exact(conn, 8)
        if hdr is None:
            return None
        length, code = struct.unpack("!ii", hdr)
        if length == 8 and code == 80877103:
            conn.sendall(b"N")
            hdr = cls._recv_exact(conn, 8)
            if hdr is None:
                return None
            length, code = struct.unpack("!ii", hdr)
        if code != 196608 or length < 8:
            return None
        body = cls._recv_exact(conn, length - 8)
        if body is None:
            return None
        parts = body.rstrip(b"\x00").split(b"\x00")
        params: dict[str, str] = {}
        for i in range(0, len(parts) - 1, 2):
            params[parts[i].decode("utf-8", errors="replace")] = parts[i + 1].decode("utf-8", errors="replace")
        return params

    def _serve(self, conn: socket.socket, idx: int) -> None:
        """Serve catalog preflight queries or CopyBoth replication on a single TCP connection."""
        params = self._read_startup(conn)
        if params is None:
            with contextlib.suppress(OSError):
                conn.close()
            return
        spec = self._spec_factory(idx, params)
        sess = _ReplicationSession(conn, params, on_close=self._on_session_closed)
        with self._cond:
            self._sessions.append(sess)
            self._notify_state_locked()
        try:
            sess.send_raw(_pg_auth_ready(9000 + idx))
            pending_ext: list[tuple[bytes, bytes]] = []
            while not self._stop.is_set():
                hdr = self._recv_exact_poll(conn, 5, self._stop)
                if hdr is None:
                    break
                tag = hdr[:1]
                (length,) = struct.unpack("!i", hdr[1:])
                body = self._recv_exact_poll(conn, length - 4, self._stop) if length > 4 else b""
                if body is None:
                    break
                if tag == b"X":
                    break
                if tag in (b"P", b"B", b"D", b"E", b"C"):
                    pending_ext.append((tag, body))
                    continue
                if tag == b"S":
                    self._handle_extended(sess, spec, pending_ext)
                    pending_ext.clear()
                    continue
                if tag == b"Q":
                    sql = body[:-1].decode("utf-8", errors="replace")
                    with sess._state_lock:
                        sess.simple_queries.append(sql)
                    self._handle_simple(sess, spec, sql)
                    continue
                if tag == b"d" and body[:1] == b"r" and len(body) >= 34:
                    (_, _, flush_lsn, _) = struct.unpack_from("!BQQQ", body, 0)
                    sess._record_standby_ack(flush_lsn)
                    continue
                if tag == b"c":
                    with sess._state_lock:
                        sess.saw_copy_done = True
                    sess.send_raw(_pg_frame(b"c", b"") + _pg_frame(b"C", b"COPY 0\x00") + _pg_frame(b"Z", b"I"))
                    continue
        finally:
            sess._mark_closed()
            with contextlib.suppress(OSError):
                conn.close()

    @staticmethod
    def _parse_bind_params(body: bytes, param_oids: list[int]) -> tuple[list[str | bool | None], list[int]]:
        """Decode binary or text parameter payloads and result formats from a Bind ('B') frame."""
        portal_end = body.index(b"\x00")
        stmt_end = body.index(b"\x00", portal_end + 1)
        pos = stmt_end + 1
        (fmt_count,) = struct.unpack_from("!h", body, pos)
        pos += 2
        formats = list(struct.unpack_from(f"!{fmt_count}h", body, pos))
        pos += 2 * fmt_count
        (param_count,) = struct.unpack_from("!h", body, pos)
        pos += 2
        values: list[str | bool | None] = []
        for idx in range(param_count):
            (val_len,) = struct.unpack_from("!i", body, pos)
            pos += 4
            if val_len < 0:
                values.append(None)
                continue
            raw = body[pos : pos + val_len]
            pos += val_len
            fmt = formats[0] if len(formats) == 1 else (formats[idx] if idx < len(formats) else 0)
            oid = param_oids[idx] if idx < len(param_oids) else 25
            if oid == 16:
                if fmt == 1:
                    values.append(raw != b"\x00")
                else:
                    values.append(raw.decode("utf-8", errors="replace").lower() in ("t", "true", "1"))
            else:
                values.append(raw.decode("utf-8", errors="replace"))
        (res_fmt_count,) = struct.unpack_from("!h", body, pos)
        pos += 2
        result_formats = list(struct.unpack_from(f"!{res_fmt_count}h", body, pos))
        return values, result_formats

    def _handle_extended(
        self,
        sess: _ReplicationSession,
        spec: _ReplicationPeerSpec,
        frames: list[tuple[bytes, bytes]],
    ) -> None:
        """Respond to pg_replication_slots, pg_publication, DDL function calls, and custom-type preload queries."""
        sql = ""
        bind_body: bytes | None = None
        has_parse = False
        has_describe_stmt = False
        has_describe_portal = False
        has_close_portal = False
        for tag, body in frames:
            if tag == b"P":
                has_parse = True
                stmt_end = body.index(b"\x00")
                stmt_name = body[:stmt_end].decode("utf-8", errors="replace")
                sql_end = body.index(b"\x00", stmt_end + 1)
                sql = body[stmt_end + 1 : sql_end].decode("utf-8", errors="replace")
                sess.prepared_sql[stmt_name] = sql
            elif tag == b"B":
                bind_body = body
                if not sql:
                    portal_end = body.index(b"\x00")
                    stmt_end = body.index(b"\x00", portal_end + 1)
                    stmt_name = body[portal_end + 1 : stmt_end].decode("utf-8", errors="replace")
                    sql = sess.prepared_sql.get(stmt_name, "")
            elif tag == b"D" and body[:1] == b"S":
                has_describe_stmt = True
            elif tag == b"D" and body[:1] == b"P":
                has_describe_portal = True
            elif tag == b"C" and body[:1] == b"P":
                has_close_portal = True

        param_oids = [25]
        if "pg_create_logical_replication_slot" in sql:
            param_oids = [19, 19, 16]
        elif "pg_drop_replication_slot" in sql:
            param_oids = [19]

        params, result_formats = self._parse_bind_params(bind_body, param_oids) if bind_body is not None else ([], [])
        with sess._state_lock:
            sess.extended_queries.append((sql, params))

        if "pg_create_logical_replication_slot" in sql:
            if spec.create_slot_error is not None:
                code, msg = spec.create_slot_error
                out = bytearray()
                if has_parse:
                    out.extend(_pg_frame(b"1", b""))
                if has_describe_stmt:
                    out.extend(_pg_frame(b"t", struct.pack("!hiii", 3, 19, 19, 16)))
                    out.extend(_pg_text_row_description([("slot_name", 25), ("lsn", 25)]))
                out.extend(_pg_frame(b"2", b""))
                out.extend(_pg_error("ERROR", code, msg))
                out.extend(_pg_frame(b"Z", b"I"))
                sess.send_raw(bytes(out))
                return
            slot_val = str(params[0]) if params else spec.slot_name
            sess.send_raw(
                _pg_extended_select(
                    [("slot_name", 25), ("lsn", 25)],
                    [[slot_val, "1/300"]],
                    has_parse=has_parse,
                    has_describe_stmt=has_describe_stmt,
                    has_describe_portal=has_describe_portal,
                    has_close_portal=has_close_portal,
                    param_oids=param_oids,
                    result_formats=result_formats,
                )
            )
            return

        if "pg_drop_replication_slot" in sql:
            if spec.drop_slot_error is not None:
                code, msg = spec.drop_slot_error
                out = bytearray()
                if has_parse:
                    out.extend(_pg_frame(b"1", b""))
                if has_describe_stmt:
                    out.extend(_pg_frame(b"t", struct.pack("!hi", 1, 19)))
                    out.extend(_pg_text_row_description([("drop", 23)]))
                out.extend(_pg_frame(b"2", b""))
                out.extend(_pg_error("ERROR", code, msg))
                out.extend(_pg_frame(b"Z", b"I"))
                sess.send_raw(bytes(out))
                return
            sess.send_raw(
                _pg_extended_select(
                    [("drop", 23)],
                    [["1"]],
                    has_parse=has_parse,
                    has_describe_stmt=has_describe_stmt,
                    has_describe_portal=has_describe_portal,
                    has_close_portal=has_close_portal,
                    param_oids=param_oids,
                    result_formats=result_formats,
                )
            )
            return

        rows: list[list[str | None]]
        if "pg_replication_slots" in sql:
            with sess._state_lock:
                active_val = spec.slot_active_sequence.pop(0) if spec.slot_active_sequence else spec.active
            if "restart_lsn" in sql:
                cols = [
                    ("current_database", 19),
                    ("database", 19),
                    ("slot_type", 25),
                    ("plugin", 19),
                    ("active", 16),
                    ("restart_lsn", 25),
                    ("confirmed_flush_lsn", 25),
                    ("wal_status", 25),
                ]
                rows = (
                    [
                        [
                            spec.database,
                            spec.slot_database if spec.slot_database is not None else spec.database,
                            spec.slot_type,
                            spec.slot_plugin,
                            active_val,
                            spec.restart_lsn,
                            spec.confirmed_flush_lsn,
                            "reserved",
                        ]
                    ]
                    if spec.slot_exists
                    else []
                )
            elif "current_database" in sql:
                cols = [
                    ("current_database", 19),
                    ("database", 19),
                    ("slot_type", 25),
                    ("plugin", 19),
                    ("active", 16),
                ]
                rows = (
                    [
                        [
                            spec.database,
                            spec.slot_database if spec.slot_database is not None else spec.database,
                            spec.slot_type,
                            spec.slot_plugin,
                            active_val,
                        ]
                    ]
                    if spec.slot_exists
                    else []
                )
            else:
                cols = [("active", 16)]
                rows = [[active_val]] if spec.slot_exists else []
        elif "pubinsert" in sql:
            cols = [
                ("pubname", 19),
                ("puballtables", 16),
                ("pubinsert", 16),
                ("pubupdate", 16),
                ("pubdelete", 16),
                ("pubtruncate", 16),
                ("pubviaroot", 16),
                ("schemaname", 19),
                ("tablename", 19),
                ("attnames", 1003),
                ("rowfilter", 25),
            ]
            rows = spec.pub_rows
        elif "pg_publication_tables" not in sql and "pg_publication" in sql:
            cols = [("puballtables", 16)]
            rows = [["t"]] if spec.pub_exists else []
        else:
            cols = [
                ("oid", 26),
                ("nspname", 19),
                ("typname", 19),
                ("typtype", 25),
                ("typcategory", 25),
                ("typdelim", 25),
                ("typelem", 26),
                ("typbasetype", 26),
                ("rngsubtype", 26),
                ("mrngtypid", 26),
                ("rngsubtype", 26),
                ("extname", 19),
                ("attname", 19),
                ("atttypid", 26),
                ("atttypmod", 23),
                ("attnum", 21),
            ]
            rows = []

        sess.send_raw(
            _pg_extended_select(
                cols,
                rows,
                has_parse=has_parse,
                has_describe_stmt=has_describe_stmt,
                has_describe_portal=has_describe_portal,
                has_close_portal=has_close_portal,
                param_oids=param_oids,
                result_formats=result_formats,
            )
        )

    def _handle_simple(
        self,
        sess: _ReplicationSession,
        spec: _ReplicationPeerSpec,
        sql: str,
    ) -> None:
        """Respond to IDENTIFY_SYSTEM, START_REPLICATION, or publication DDL simple queries."""
        if sql == "IDENTIFY_SYSTEM":
            if spec.hang_before_identify_reply is not None:
                spec.hang_before_identify_reply.wait(timeout=3.0)
            sess.send_raw(
                _pg_identify_system(
                    spec.system_id,
                    spec.timeline,
                    spec.xlogpos,
                    spec.database,
                )
            )
            return
        if sql.startswith("START_REPLICATION"):
            if spec.start_error is not None:
                code, msg = spec.start_error
                sess.send_raw(_pg_error("ERROR", code, msg) + _pg_frame(b"Z", b"I"))
                return
            out = bytearray()
            out.extend(_pg_frame(b"S", b"wal_sender_timeout\x0030s\x00"))
            out.extend(_pg_frame(b"W", struct.pack("!Bh", 0, 0)))
            for chunk in spec.wal_chunks:
                out.extend(chunk)
            sess.send_raw(bytes(out))
            return
        if sql.startswith(("CREATE PUBLICATION", "DROP PUBLICATION")):
            if spec.ddl_error is not None:
                code, msg = spec.ddl_error
                sess.send_raw(_pg_error("ERROR", code, msg) + _pg_frame(b"Z", b"I"))
                return
            tag = "CREATE PUBLICATION" if sql.startswith("CREATE PUBLICATION") else "DROP PUBLICATION"
            sess.send_raw(_pg_frame(b"C", tag.encode("utf-8") + b"\x00") + _pg_frame(b"Z", b"I"))


@contextlib.contextmanager
def _running_repl_server(
    spec_factory: Callable[[int, dict[str, str]], _ReplicationPeerSpec] | None = None,
) -> Generator[_ScriptedReplicationServer]:
    """Context manager guaranteeing scripted server shutdown even on assertion failures."""
    factory = spec_factory or (lambda _idx, _p: _ReplicationPeerSpec())
    srv = _ScriptedReplicationServer(factory)
    try:
        yield srv
    finally:
        srv.stop()


def test_replication_pre_dial_validations_and_no_loop() -> None:
    """Reject missing loop, closed clients, unsupported pooler modes, and invalid args before dialing."""
    with _running_repl_server() as srv:
        no_loop_client = AsyncPostgresClient(
            host="127.0.0.1",
            port=srv.port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
        )
        with pytest.raises(RuntimeError):
            no_loop_client.replication_identity("vtb_slot", "vtb_pub")
        with pytest.raises(RuntimeError):
            no_loop_client.open_replication("vtb_slot", "vtb_pub")
        assert srv.accept_count == 0

        async def _check_closed_and_args() -> None:
            closed_client = AsyncPostgresClient(
                host="127.0.0.1",
                port=srv.port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            await closed_client.close()
            with pytest.raises(InterfaceError):
                await closed_client.replication_identity("vtb_slot", "vtb_pub")
            with pytest.raises(InterfaceError):
                await closed_client.open_replication("vtb_slot", "vtb_pub")

            direct = AsyncPostgresClient(
                host="127.0.0.1",
                port=srv.port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            try:
                for bad_cap in (0, -1, 1025, 2**70):
                    with pytest.raises(ValueError):
                        await direct.open_replication("vtb_slot", "vtb_pub", queue_capacity=bad_cap)
                for bool_cap in (True, False):
                    with pytest.raises(TypeError):
                        await direct.open_replication("vtb_slot", "vtb_pub", queue_capacity=bool_cap)
                for bool_lsn in (True, False):
                    with pytest.raises(TypeError):
                        await direct.open_replication("vtb_slot", "vtb_pub", start_lsn=bool_lsn)
                for bad_lsn in (-1, 2**64):
                    with pytest.raises(ValueError):
                        await direct.open_replication("vtb_slot", "vtb_pub", start_lsn=bad_lsn)
                with pytest.raises(TypeError):
                    await direct.open_replication("vtb_slot", "vtb_pub", reconnect=cast("Any", 1))
                for bad_ident in ("", "a" * 64, "bad\x00ident", "bad\nident"):
                    with pytest.raises(DataError):
                        await direct.replication_identity(bad_ident, "vtb_pub")
                    with pytest.raises(DataError):
                        await direct.open_replication("vtb_slot", bad_ident)
            finally:
                await direct.close()

        asyncio.run(_check_closed_and_args())
        assert srv.accept_count == 0


@pytest.mark.parametrize(
    ("pooler_mode", "expected_exc"),
    [
        ("transaction", NotSupportedError),
        ("statement", NotSupportedError),
        ("auto", InterfaceError),
    ],
)
def test_replication_pooler_mode_rejected_before_dial(
    pooler_mode: str,
    expected_exc: type[BaseException],
) -> None:
    """Reject Transaction/Statement with NotSupportedError and Auto with InterfaceError before opening a socket."""
    with _running_repl_server() as srv:

        async def _run() -> None:
            pool = AsyncPostgresPool(
                host="127.0.0.1",
                port=srv.port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
                pooler_mode=pooler_mode,
                min_size=1,
                max_size=1,
            )
            client = await pool.acquire()
            try:
                assert srv.accept_count == 1
                with pytest.raises(expected_exc):
                    await client.replication_identity("vtb_slot", "vtb_pub")
                with pytest.raises(expected_exc):
                    await client.open_replication("vtb_slot", "vtb_pub")
                assert srv.accept_count == 1
            finally:
                await client.close()
                await pool.close()

        asyncio.run(_run())
        assert srv.wait_for_live_connections(0, timeout=2.0)


def test_replication_identity_and_unawaited_open_drop() -> None:
    """Verify replication_identity returns verified PostgresReplicationIdentity and unawaited open cancels cleanly."""
    gate = threading.Event()

    def _factory(idx: int, params: dict[str, str]) -> _ReplicationPeerSpec:
        if "replication" in params and idx >= 3:
            return _ReplicationPeerSpec(hang_before_identify_reply=gate)
        return _ReplicationPeerSpec()

    with _running_repl_server(_factory) as srv:

        async def _run() -> None:
            client = AsyncPostgresClient(
                host="127.0.0.1",
                port=srv.port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            try:
                ident = await client.replication_identity("vtb_slot", "vtb_pub")
                assert isinstance(ident, PostgresReplicationIdentity)
                assert ident.system_identifier == "7399000000000001"
                assert ident.database == "appdb"
                assert ident.slot == "vtb_slot"
                assert len(ident.publication_fingerprint) == 64

                pending = client.open_replication("vtb_slot", "vtb_pub")
                del pending
                gc.collect()
                gate.set()
                await asyncio.sleep(0)
                dropped_session = srv.session_or_none(2)
                if dropped_session is not None:
                    assert await dropped_session.wait_closed_async(timeout=2.0)
            finally:
                await client.close()

        asyncio.run(_run())
        assert srv.wait_for_live_connections(0, timeout=2.0)


def test_replication_stream_records_toast_bytes_async_iter_and_acknowledge() -> None:
    """Verify lossless streaming of all record kinds, PG_UNCHANGED_TOAST, binary bytes, async with, and fenced acks."""
    rel_bytes = _pgoutput_relation(
        16384,
        "public",
        "items",
        b"f",
        [(True, "id", 23, -1), (False, "blob", 17, -1), (False, "note", 25, -1)],
    )
    wal_chunks = [
        _pg_xlog_data(0x1_0000_0210, rel_bytes),
        _pg_xlog_data(0x1_0000_0220, _pgoutput_begin(0x1_0000_0300, 123_456, 51)),
        _pg_xlog_data(
            0x1_0000_0230,
            _pgoutput_insert(
                16384,
                [("t", b"1"), ("b", b"\x00\xffraw"), ("t", b"hello")],
            ),
        ),
        _pg_xlog_data(
            0x1_0000_0240,
            _pgoutput_update(
                16384,
                b"K",
                [("t", b"1"), ("u", None), ("n", None)],
                [("t", b"1"), ("u", None), ("t", b"updated")],
            ),
        ),
        _pg_xlog_data(
            0x1_0000_0250,
            _pgoutput_delete(16384, b"O", [("t", b"1"), ("n", None), ("t", b"updated")]),
        ),
        _pg_xlog_data(
            0x1_0000_0260,
            _pgoutput_truncate([16384], cascade=True, restart_identity=False),
        ),
        _pg_xlog_data(
            0x1_0000_0270,
            _pgoutput_message(
                transactional=True,
                lsn=0x1_0000_0270,
                prefix="cdc.event",
                content=b"\x01\x02\xfe\xff",
            ),
        ),
        _pg_xlog_data(0x1_0000_0300, _pgoutput_commit(0, 0x1_0000_0300, 0x1_0000_0300, 123_999)),
    ]

    with _running_repl_server(lambda _i, _p: _ReplicationPeerSpec(wal_chunks=wal_chunks)) as srv:

        async def _run() -> None:
            client = AsyncPostgresClient(
                host="127.0.0.1",
                port=srv.port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            try:
                async with await client.open_replication(
                    "vtb_slot",
                    "vtb_pub",
                    start_lsn=0x1_0000_0200,
                    reconnect=False,
                ) as stream:
                    assert isinstance(stream, AsyncPostgresReplication)
                    stream_closed_before = stream.closed
                    assert stream_closed_before is False

                    with pytest.raises(TypeError):
                        stream.acknowledge(True)
                    with pytest.raises(ValueError):
                        stream.acknowledge(-1)
                    with pytest.raises(ValueError):
                        stream.acknowledge(2**64)
                    with pytest.raises(InterfaceError):
                        stream.acknowledge(0x1_0000_0200)

                    collected: list[PostgresReplicationRecord] = []
                    async for rec in stream:
                        assert isinstance(rec, PostgresReplicationRecord)
                        collected.append(rec)
                        if rec.kind == "commit":
                            assert rec.commit_end_lsn == 0x1_0000_0300
                            acked = stream.acknowledge(rec.commit_end_lsn)
                            assert acked == 0x1_0000_0300
                            break

                    assert [r.kind for r in collected] == [
                        "control",
                        "begin",
                        "insert",
                        "update",
                        "delete",
                        "truncate",
                        "message",
                        "commit",
                    ]
                    assert collected[0].payload["identity"].slot == "vtb_slot"
                    assert collected[0].generation == 1
                    assert collected[2].payload["new_tuple"]["blob"] == b"\x00\xffraw"
                    assert collected[2].payload["relation"]["columns"][0]["is_key"] is True
                    assert collected[3].payload["old_kind"] == "key"
                    assert collected[3].payload["old_tuple"]["blob"] is PG_UNCHANGED_TOAST
                    assert collected[3].payload["new_tuple"]["blob"] is PG_UNCHANGED_TOAST
                    assert collected[4].payload["old_kind"] == "full"
                    assert collected[5].payload["cascade"] is True
                    assert collected[6].payload["content"] == b"\x01\x02\xfe\xff"

                    repl_sess = srv.session(1)
                    assert await repl_sess.wait_for_ack_count_async(1, timeout=2.0)
                    assert repl_sess.standby_acks[0] == 0x1_0000_0300

                    with pytest.raises(InterfaceError):
                        stream.acknowledge(0x1_0000_0250)

                assert stream.closed is True
                await stream.aclose()
                assert await stream.next() is None
                with pytest.raises(StopAsyncIteration):
                    await stream.__anext__()
                with pytest.raises(InterfaceError):
                    stream.acknowledge(0x1_0000_0300)
            finally:
                await client.close()

        asyncio.run(_run())
        assert srv.wait_for_live_connections(0, timeout=2.0)


@pytest.mark.parametrize(
    "cancel_mode",
    ["drainer_drop_first", "task_cancel_while_paused", "resume_after_next_created"],
)
def test_replication_cancelled_next_and_overlap_fencing(cancel_mode: str) -> None:
    """Verify paused-drainer cancellation preserves ordered records and concurrent next() fails synchronously."""
    rel_bytes = _pgoutput_relation(
        16384,
        "public",
        "items",
        b"d",
        [(True, "id", 23, -1), (False, "note", 25, -1)],
    )
    tx_bytes = b"".join(
        (
            _pg_xlog_data(0x1_0000_0210, rel_bytes),
            _pg_xlog_data(0x1_0000_0220, _pgoutput_begin(0x1_0000_0260, 100, 12)),
            _pg_xlog_data(0x1_0000_0230, _pgoutput_insert(16384, [("t", b"9"), ("u", None)])),
            _pg_xlog_data(0x1_0000_0260, _pgoutput_commit(0, 0x1_0000_0260, 0x1_0000_0260, 101)),
        )
    )

    with _running_repl_server() as srv:
        loop = asyncio.new_event_loop()
        drainer_ctl = _DrainerController(loop)
        try:

            async def _run() -> None:
                client = AsyncPostgresClient(
                    host="127.0.0.1",
                    port=srv.port,
                    user="postgres",
                    database="appdb",
                    sslmode="disable",
                    channel_binding="disable",
                )
                stream = await client.open_replication("vtb_slot", "vtb_pub", reconnect=False)
                try:
                    ctrl = await stream.next()
                    assert ctrl is not None and ctrl.kind == "control"

                    pending = stream.next()
                    with pytest.raises(InterfaceError):
                        stream.next()
                    del pending
                    gc.collect()

                    repl_sess = srv.session(1)
                    drainer_ctl.pause()
                    first_started = asyncio.Event()
                    first_next = asyncio.create_task(_as_coro(stream.next(), first_started))
                    await asyncio.wait_for(first_started.wait(), timeout=2.0)

                    repl_sess.send_raw(tx_bytes)
                    assert await drainer_ctl.wait_until_signaled(timeout=2.0)

                    first_next.cancel()
                    if cancel_mode == "drainer_drop_first":
                        drainer_ctl.drain_once()
                        drainer_ctl.resume()
                        with pytest.raises(asyncio.CancelledError):
                            await first_next
                        r_begin = await stream.next()
                    elif cancel_mode == "task_cancel_while_paused":
                        with pytest.raises(asyncio.CancelledError):
                            await first_next
                        drainer_ctl.resume()
                        await asyncio.sleep(0)
                        r_begin = await stream.next()
                    else:
                        with pytest.raises(asyncio.CancelledError):
                            await first_next
                        second_started = asyncio.Event()
                        second_next = asyncio.create_task(_as_coro(stream.next(), second_started))
                        await asyncio.wait_for(second_started.wait(), timeout=2.0)
                        drainer_ctl.resume()
                        r_begin = await second_next

                    r_insert = await stream.next()
                    r_commit = await stream.next()
                    assert r_begin is not None and r_begin.kind == "begin"
                    assert r_insert is not None and r_insert.kind == "insert"
                    assert r_insert.payload["new_tuple"]["note"] is PG_UNCHANGED_TOAST
                    assert r_commit is not None and r_commit.kind == "commit"
                finally:
                    drainer_ctl.resume()
                    await stream.aclose()
                    await client.close()

            loop.run_until_complete(_run())
        finally:
            loop.close()

        assert srv.wait_for_live_connections(0, timeout=2.0)


def test_replication_reconnect_fences_stale_generation_ack() -> None:
    """Verify reconnect transitions surface generation-2 control records and reject un-advanced generation-1 acks."""

    def _factory(idx: int, _params: dict[str, str]) -> _ReplicationPeerSpec:
        if idx <= 2:
            commit_bytes = b"".join(
                (
                    _pg_xlog_data(0x1_0000_0210, _pgoutput_begin(0x1_0000_0240, 200, 77)),
                    _pg_xlog_data(
                        0x1_0000_0240,
                        _pgoutput_commit(0, 0x1_0000_0240, 0x1_0000_0240, 201),
                    ),
                )
            )
            return _ReplicationPeerSpec(wal_chunks=[commit_bytes])
        commit2_bytes = b"".join(
            (
                _pg_xlog_data(0x1_0000_0250, _pgoutput_begin(0x1_0000_0280, 300, 78)),
                _pg_xlog_data(
                    0x1_0000_0280,
                    _pgoutput_commit(0, 0x1_0000_0280, 0x1_0000_0280, 301),
                ),
            )
        )
        return _ReplicationPeerSpec(confirmed_flush_lsn="1/200", wal_chunks=[commit2_bytes])

    with _running_repl_server(_factory) as srv:

        async def _run() -> None:
            client = AsyncPostgresClient(
                host="127.0.0.1",
                port=srv.port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            try:
                stream = await client.open_replication("vtb_slot", "vtb_pub", reconnect=True)
                try:
                    c1 = await stream.next()
                    b1 = await stream.next()
                    cm1 = await stream.next()
                    assert c1 is not None and c1.generation == 1
                    assert b1 is not None and b1.kind == "begin"
                    assert cm1 is not None and cm1.commit_end_lsn == 0x1_0000_0240

                    srv.session(1).close_from_peer()
                    assert await srv.wait_for_accept_count_async(4, timeout=3.0)

                    with pytest.raises(InterfaceError):
                        stream.acknowledge(0x1_0000_0240)

                    c2 = await stream.next()
                    b2 = await stream.next()
                    cm2 = await stream.next()
                    assert c2 is not None and c2.kind == "control" and c2.generation == 2
                    assert b2 is not None and b2.kind == "begin" and b2.generation == 2
                    assert cm2 is not None and cm2.commit_end_lsn == 0x1_0000_0280
                    assert stream.acknowledge(0x1_0000_0280) == 0x1_0000_0280
                finally:
                    await stream.aclose()
            finally:
                await client.close()

        asyncio.run(_run())
        assert srv.wait_for_live_connections(0, timeout=2.0)


def test_replication_error_propagates_as_operational_error() -> None:
    """Verify server START_REPLICATION ErrorResponse propagates cleanly and closes the stream."""

    def _factory(_idx: int, _params: dict[str, str]) -> _ReplicationPeerSpec:
        return _ReplicationPeerSpec(start_error=("57P01", "terminating replication due to administrator command"))

    with _running_repl_server(_factory) as srv:

        async def _run() -> None:
            client = AsyncPostgresClient(
                host="127.0.0.1",
                port=srv.port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            try:
                with pytest.raises(OperationalError) as exc_info:
                    await client.open_replication("vtb_slot", "vtb_pub", reconnect=False)
                assert exc_info.value.sqlstate == "57P01"
            finally:
                await client.close()

        asyncio.run(_run())
        assert srv.wait_for_live_connections(0, timeout=2.0)


@pytest.mark.parametrize("bad_ident", ["", "a" * 64, "bad\x00ident", "bad\nident"])
def test_replication_ddl_rejects_invalid_identifiers_before_dial(bad_ident: str) -> None:
    """Reject invalid slot, plugin, publication, and qualified table identifiers before opening any TCP socket."""
    with _running_repl_server() as srv:

        async def _run() -> None:
            client = AsyncPostgresClient(
                host="127.0.0.1",
                port=srv.port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            try:
                with pytest.raises(DataError):
                    await AsyncPostgresReplication.create_replication_slot(client, bad_ident)
                with pytest.raises(DataError):
                    await AsyncPostgresReplication.create_replication_slot(client, "vtb_slot", plugin=bad_ident)
                with pytest.raises(DataError):
                    await AsyncPostgresReplication.drop_replication_slot(client, bad_ident)
                with pytest.raises(DataError):
                    await AsyncPostgresReplication.create_publication(client, bad_ident, all_tables=True)
                with pytest.raises(DataError):
                    await AsyncPostgresReplication.drop_publication(client, bad_ident)
            finally:
                await client.close()

        asyncio.run(_run())
        assert srv.accept_count == 0


@pytest.mark.parametrize(
    "bad_table",
    [
        "",
        ".items",
        "public.",
        ".",
        "a.b.c",
        "pub\x00.items",
        "public.it\nems",
        "a" * 64,
        f"{'a' * 64}.items",
        f"public.{'a' * 64}",
    ],
)
def test_create_publication_rejects_invalid_qualified_tables_before_dial(bad_table: str) -> None:
    """Reject empty, NUL, control, over-63-byte, and multi-dot qualified table names before dialing."""
    with _running_repl_server() as srv:

        async def _run() -> None:
            cfg = {
                "host": "127.0.0.1",
                "port": srv.port,
                "user": "postgres",
                "database": "appdb",
                "sslmode": "disable",
                "channel_binding": "disable",
            }
            with pytest.raises(DataError):
                await AsyncPostgresReplication.create_publication(cfg, "vtb_pub", tables=[bad_table])

        asyncio.run(_run())
        assert srv.accept_count == 0


def test_replication_ddl_pre_dial_option_and_pooler_validations() -> None:
    """Reject closed clients, non-session poolers, bad config objects, and invalid publication options before I/O."""
    with _running_repl_server() as srv:
        no_loop_client = AsyncPostgresClient(
            host="127.0.0.1",
            port=srv.port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
        )
        with pytest.raises(RuntimeError):
            AsyncPostgresReplication.create_replication_slot(no_loop_client, "vtb_slot")
        with pytest.raises(RuntimeError):
            AsyncPostgresReplication.drop_replication_slot(no_loop_client, "vtb_slot")
        with pytest.raises(RuntimeError):
            AsyncPostgresReplication.create_publication(no_loop_client, "vtb_pub", all_tables=True)
        with pytest.raises(RuntimeError):
            AsyncPostgresReplication.drop_publication(no_loop_client, "vtb_pub")
        assert srv.accept_count == 0

        async def _run() -> None:
            closed_client = AsyncPostgresClient(
                host="127.0.0.1",
                port=srv.port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            await closed_client.close()
            with pytest.raises(InterfaceError):
                await AsyncPostgresReplication.create_replication_slot(closed_client, "vtb_slot")
            with pytest.raises(InterfaceError):
                await AsyncPostgresReplication.drop_replication_slot(closed_client, "vtb_slot")
            with pytest.raises(InterfaceError):
                await AsyncPostgresReplication.create_publication(closed_client, "vtb_pub", all_tables=True)
            with pytest.raises(InterfaceError):
                await AsyncPostgresReplication.drop_publication(closed_client, "vtb_pub")

            with pytest.raises(TypeError):
                await AsyncPostgresReplication.create_replication_slot(cast("Any", 123), "vtb_slot")
            with pytest.raises(ValueError):
                await AsyncPostgresReplication.create_replication_slot(
                    {
                        "host": "127.0.0.1",
                        "port": srv.port,
                        "user": "postgres",
                        "database": "appdb",
                        "unknown_opt": True,
                    },
                    "vtb_slot",
                )

            base_cfg = {
                "host": "127.0.0.1",
                "port": srv.port,
                "user": "postgres",
                "database": "appdb",
                "sslmode": "disable",
                "channel_binding": "disable",
            }
            with pytest.raises(InterfaceError, match="temporary"):
                await AsyncPostgresReplication.create_replication_slot(base_cfg, "vtb_slot", temporary=True)
            with pytest.raises(ValueError):
                await AsyncPostgresReplication.create_publication(
                    base_cfg, "vtb_pub", tables=["public.items"], all_tables=True
                )
            with pytest.raises(ValueError):
                await AsyncPostgresReplication.create_publication(base_cfg, "vtb_pub", tables=None, all_tables=False)
            with pytest.raises(ValueError):
                await AsyncPostgresReplication.create_publication(base_cfg, "vtb_pub", tables=[], all_tables=False)
            with pytest.raises(TypeError):
                await AsyncPostgresReplication.create_publication(
                    base_cfg, "vtb_pub", tables=cast("Any", "public.items")
                )

            for mode, exc_cls in (
                ("transaction", NotSupportedError),
                ("statement", NotSupportedError),
                ("auto", InterfaceError),
            ):
                bad_cfg = {**base_cfg, "pooler_mode": mode}
                with pytest.raises(exc_cls):
                    await AsyncPostgresReplication.create_replication_slot(bad_cfg, "vtb_slot")
                with pytest.raises(exc_cls):
                    await AsyncPostgresReplication.drop_replication_slot(bad_cfg, "vtb_slot")
                with pytest.raises(exc_cls):
                    await AsyncPostgresReplication.create_publication(bad_cfg, "vtb_pub", all_tables=True)
                with pytest.raises(exc_cls):
                    await AsyncPostgresReplication.drop_publication(bad_cfg, "vtb_pub")

        asyncio.run(_run())
        assert srv.accept_count == 0


@pytest.mark.parametrize(
    ("temporary", "if_not_exists", "slot_exists", "plugin", "slot_plugin", "expect_create", "expect_exc"),
    [
        (False, False, False, "pgoutput", "pgoutput", True, None),
        (True, False, False, "test_decoding", "test_decoding", True, None),
        (False, True, False, "pgoutput", "pgoutput", True, None),
        (True, True, True, "pgoutput", "pgoutput", False, None),
        (False, True, True, "pgoutput", "test_decoding", False, OperationalError),
    ],
)
def test_create_replication_slot_wire_lifecycle(
    temporary: bool,
    if_not_exists: bool,
    slot_exists: bool,
    plugin: str,
    slot_plugin: str,
    expect_create: bool,
    expect_exc: type[BaseException] | None,
) -> None:
    """Verify create_replication_slot sends pg_create_logical_replication_slot($1, $2, $3) and honors if_not_exists."""

    def _factory(_idx: int, _params: dict[str, str]) -> _ReplicationPeerSpec:
        return _ReplicationPeerSpec(slot_exists=slot_exists, slot_plugin=slot_plugin)

    with _running_repl_server(_factory) as srv:

        async def _run() -> None:
            client = AsyncPostgresClient(
                host="127.0.0.1",
                port=srv.port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            try:
                if temporary:
                    await client.connect()
                if expect_exc is not None:
                    with pytest.raises(expect_exc):
                        await AsyncPostgresReplication.create_replication_slot(
                            client,
                            "vtb_slot",
                            plugin=plugin,
                            temporary=temporary,
                            if_not_exists=if_not_exists,
                        )
                else:
                    await AsyncPostgresReplication.create_replication_slot(
                        client,
                        "vtb_slot",
                        plugin=plugin,
                        temporary=temporary,
                        if_not_exists=if_not_exists,
                    )
                    expected_live_before_close = 1 if temporary else 0
                    assert await asyncio.to_thread(
                        srv.wait_for_live_connections,
                        expected_live_before_close,
                        timeout=2.0,
                    )
            finally:
                await client.close()

        asyncio.run(_run())
        assert srv.accept_count == 1
        sess = srv.session(0)
        create_calls = [
            (sql, params) for sql, params in sess.extended_queries if "pg_create_logical_replication_slot" in sql
        ]
        if expect_create:
            assert len(create_calls) == 1
            assert create_calls[0][1] == ["vtb_slot", plugin, temporary]
        else:
            assert create_calls == []
        assert srv.wait_for_live_connections(0, timeout=2.0)


@pytest.mark.parametrize(
    ("if_exists", "wait", "slot_exists", "active_seq", "expect_drop", "expect_exc"),
    [
        (False, False, True, ["f"], True, None),
        (True, False, False, [], False, None),
        (True, False, True, ["f"], True, None),
        (True, False, True, ["t"], False, OperationalError),
        (True, True, True, ["t", "t", "f"], True, None),
    ],
)
def test_drop_replication_slot_wire_lifecycle(
    if_exists: bool,
    wait: bool,
    slot_exists: bool,
    active_seq: list[str],
    expect_drop: bool,
    expect_exc: type[BaseException] | None,
) -> None:
    """Verify drop_replication_slot honors if_exists, active-slot failure, and wait polling."""

    def _factory(_idx: int, _params: dict[str, str]) -> _ReplicationPeerSpec:
        return _ReplicationPeerSpec(
            slot_exists=slot_exists,
            slot_active_sequence=list(active_seq),
        )

    with _running_repl_server(_factory) as srv:

        async def _run() -> None:
            cfg = {
                "host": "127.0.0.1",
                "port": srv.port,
                "user": "postgres",
                "database": "appdb",
                "sslmode": "disable",
                "channel_binding": "disable",
            }
            if expect_exc is not None:
                with pytest.raises(expect_exc):
                    await AsyncPostgresReplication.drop_replication_slot(
                        cfg, "vtb_slot", if_exists=if_exists, wait=wait
                    )
            else:
                await AsyncPostgresReplication.drop_replication_slot(cfg, "vtb_slot", if_exists=if_exists, wait=wait)

        asyncio.run(_run())
        assert srv.accept_count == 1
        sess = srv.session(0)
        drop_calls = [(sql, params) for sql, params in sess.extended_queries if "pg_drop_replication_slot" in sql]
        if expect_drop:
            assert len(drop_calls) == 1
            assert drop_calls[0][1] == ["vtb_slot"]
        else:
            assert drop_calls == []
        assert srv.wait_for_live_connections(0, timeout=2.0)


@pytest.mark.parametrize(
    ("tables", "all_tables", "if_not_exists", "pub_exists", "expected_sql"),
    [
        (
            ["public.items", "events"],
            False,
            False,
            False,
            'CREATE PUBLICATION "vtb_pub" FOR TABLE "public"."items", "events"',
        ),
        (
            None,
            True,
            False,
            False,
            'CREATE PUBLICATION "vtb_pub" FOR ALL TABLES',
        ),
        (
            ["public.items"],
            False,
            True,
            False,
            'CREATE PUBLICATION "vtb_pub" FOR TABLE "public"."items"',
        ),
        (
            ["public.items"],
            False,
            True,
            True,
            None,
        ),
    ],
)
def test_create_publication_wire_lifecycle(
    tables: list[str] | None,
    all_tables: bool,
    if_not_exists: bool,
    pub_exists: bool,
    expected_sql: str | None,
) -> None:
    """Verify create_publication emits quoted DDL and skips creation when if_not_exists finds pg_publication."""

    def _factory(_idx: int, _params: dict[str, str]) -> _ReplicationPeerSpec:
        return _ReplicationPeerSpec(pub_exists=pub_exists)

    with _running_repl_server(_factory) as srv:

        async def _run() -> None:
            client = AsyncPostgresClient(
                host="127.0.0.1",
                port=srv.port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            try:
                await AsyncPostgresReplication.create_publication(
                    client,
                    "vtb_pub",
                    tables=tables,
                    all_tables=all_tables,
                    if_not_exists=if_not_exists,
                )
            finally:
                await client.close()

        asyncio.run(_run())
        assert srv.accept_count == 1
        sess = srv.session(0)
        if expected_sql is None:
            assert sess.simple_queries == []
            assert any("pg_publication" in sql for sql, _ in sess.extended_queries)
        else:
            assert sess.simple_queries == [expected_sql]
        assert srv.wait_for_live_connections(0, timeout=2.0)


@pytest.mark.parametrize(
    ("if_exists", "cascade", "expected_sql"),
    [
        (False, False, 'DROP PUBLICATION "vtb_pub"'),
        (True, False, 'DROP PUBLICATION IF EXISTS "vtb_pub"'),
        (False, True, 'DROP PUBLICATION "vtb_pub" CASCADE'),
        (True, True, 'DROP PUBLICATION IF EXISTS "vtb_pub" CASCADE'),
    ],
)
def test_drop_publication_wire_lifecycle(
    if_exists: bool,
    cascade: bool,
    expected_sql: str,
) -> None:
    """Verify drop_publication emits DROP PUBLICATION [IF EXISTS] <quoted> [CASCADE] and propagates server errors."""
    with _running_repl_server() as srv:

        async def _run() -> None:
            cfg = {
                "host": "127.0.0.1",
                "port": srv.port,
                "user": "postgres",
                "database": "appdb",
                "sslmode": "disable",
                "channel_binding": "disable",
            }
            await AsyncPostgresReplication.drop_publication(
                cfg,
                "vtb_pub",
                if_exists=if_exists,
                cascade=cascade,
            )

        asyncio.run(_run())
        assert srv.accept_count == 1
        assert srv.session(0).simple_queries == [expected_sql]
        assert srv.wait_for_live_connections(0, timeout=2.0)

    def _err_factory(_idx: int, _params: dict[str, str]) -> _ReplicationPeerSpec:
        return _ReplicationPeerSpec(ddl_error=("42704", 'publication "vtb_pub" does not exist'))

    with _running_repl_server(_err_factory) as err_srv:

        async def _run_err() -> None:
            client = AsyncPostgresClient(
                host="127.0.0.1",
                port=err_srv.port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            try:
                with pytest.raises(ProgrammingError) as exc_info:
                    await AsyncPostgresReplication.drop_publication(client, "vtb_pub")
                assert exc_info.value.sqlstate == "42704"
            finally:
                await client.close()

        asyncio.run(_run_err())
        assert err_srv.wait_for_live_connections(0, timeout=2.0)


@pytest.mark.parametrize(
    ("proto_version", "streaming", "expected_exc"),
    [
        (True, False, TypeError),
        (0, False, ValueError),
        (3, False, ValueError),
        (1, True, InterfaceError),
    ],
)
def test_open_replication_rejects_invalid_v2_options_before_dial(
    proto_version: Any,
    streaming: bool,
    expected_exc: type[BaseException],
) -> None:
    """Reject invalid proto_version and streaming=True with proto_version=1 before opening a socket."""
    with _running_repl_server() as srv:

        async def _run() -> None:
            client = AsyncPostgresClient(
                host="127.0.0.1",
                port=srv.port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            try:
                with pytest.raises(expected_exc):
                    await client.open_replication(
                        "vtb_slot",
                        "vtb_pub",
                        proto_version=proto_version,
                        streaming=streaming,
                    )
            finally:
                await client.close()

        asyncio.run(_run())
        assert srv.accept_count == 0


def test_open_replication_and_change_stream_v2_streaming_wire_lifecycle() -> None:
    """Verify START_REPLICATION proto_version '2' streaming 'on' negotiation, stream_abort, and stream_commit ack."""
    rel_bytes = _pgoutput_relation(
        16384,
        "public",
        "items",
        b"d",
        [(True, "id", 23, -1)],
    )
    stream_rel = b"R" + struct.pack("!I", 77) + rel_bytes[1:]
    stream_ins = (
        b"I" + struct.pack("!II", 77, 16384) + b"N" + struct.pack("!H", 1) + b"t" + struct.pack("!i", 2) + b"19"
    )
    wal_chunks = [
        _pg_xlog_data(0x1_0000_0210, b"S" + struct.pack("!IB", 77, 1)),
        _pg_xlog_data(0x1_0000_0220, stream_rel),
        _pg_xlog_data(0x1_0000_0230, stream_ins),
        _pg_xlog_data(0x1_0000_0240, b"E"),
        _pg_xlog_data(0x1_0000_0244, b"S" + struct.pack("!IB", 78, 1)),
        _pg_xlog_data(0x1_0000_0248, b"E"),
        _pg_xlog_data(0x1_0000_0250, b"A" + struct.pack("!II", 78, 78)),
        _pg_xlog_data(
            0x1_0000_0280,
            b"c" + struct.pack("!IBQQq", 77, 0, 0x1_0000_0270, 0x1_0000_0280, 123_456),
        ),
    ]

    with _running_repl_server(lambda _i, _p: _ReplicationPeerSpec(wal_chunks=wal_chunks)) as srv:

        async def _run() -> None:
            driver = AsyncPostgreSQLDriver(
                PostgreSQLConfig(
                    dsn=f"postgresql://postgres@127.0.0.1:{srv.port}/appdb?sslmode=disable&channel_binding=disable"
                )
            )
            store = MemoryPostgresCheckpointStore()
            source = AsyncPostgresChangeStreamSource(
                driver,
                PostgresChangeConfig(
                    slot="vtb_slot",
                    publication="vtb_pub",
                    reconnect=False,
                    proto_version=2,
                    streaming=True,
                ),
                store,
            )
            try:
                events = [await source.__anext__() for _ in range(8)]
                assert [ev.operation for ev in events] == [
                    "control",
                    "stream_start",
                    "insert",
                    "stream_stop",
                    "stream_start",
                    "stream_stop",
                    "stream_abort",
                    "stream_commit",
                ]
                assert events[2].payload["new_tuple"]["id"] == 19
                assert events[2].payload["dedup"]["stream_xid"] == 77
                assert events[6].payload["xid"] == 78
                assert events[7].payload["commit_end_lsn"] == 0x1_0000_0280
                assert events[7].payload["dedup"]["stream_xid"] == 77
                assert events[7].payload["dedup"]["begin_final_lsn"] == 0x1_0000_0270

                await source.acknowledge(0x1_0000_0280)
                repl_sess = next(
                    srv.session(idx)
                    for idx in range(srv.accept_count)
                    if any(sql.startswith("START_REPLICATION") for sql in srv.session(idx).simple_queries)
                )
                assert any("proto_version '2'" in sql and "streaming 'on'" in sql for sql in repl_sess.simple_queries)
                assert await repl_sess.wait_for_ack_count_async(1, timeout=2.0)
                assert repl_sess.standby_acks[0] == 0x1_0000_0280
            finally:
                await source.aclose()
                await driver.close()

        asyncio.run(_run())
        assert srv.wait_for_live_connections(0, timeout=2.0)
