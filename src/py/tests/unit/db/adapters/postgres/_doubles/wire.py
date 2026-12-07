"""Shared loopback PostgreSQL wire framing and client helpers for adapter unit tests."""

from __future__ import annotations

import socket
import struct
import threading
from collections.abc import Callable
from typing import Any, Literal

from vertebra._postgres import AsyncPostgresClient, SyncPostgresClient


def _frame(tag: bytes, body: bytes) -> bytes:
    """Encode a 5-byte PostgreSQL wire frame."""
    return tag + struct.pack("!i", len(body) + 4) + body


def _auth_ok_and_ready() -> bytes:
    """Return AuthenticationOk + ParameterStatus + BackendKeyData + ReadyForQuery('I')."""
    return b"".join(
        (
            _frame(b"R", struct.pack("!i", 0)),
            _frame(b"S", b"client_encoding\x00UTF8\x00"),
            _frame(b"S", b"DateStyle\x00ISO, MDY\x00"),
            _frame(b"S", b"TimeZone\x00UTC\x00"),
            _frame(b"K", struct.pack("!ii", 101, 202)),
            _frame(b"Z", b"I"),
        )
    )


def _row_desc(cols: tuple[tuple[str, int, int], ...]) -> bytes:
    """Build a RowDescription ('T') frame."""
    parts = [struct.pack("!h", len(cols))]
    parts.extend(
        name.encode("utf-8") + b"\x00" + struct.pack("!ihihih", 0, 0, oid, 4, -1, fmt) for name, oid, fmt in cols
    )
    return _frame(b"T", b"".join(parts))


def _data_row_text(cells: tuple[bytes | None, ...]) -> bytes:
    """Build a DataRow ('D') frame."""
    parts = [struct.pack("!h", len(cells))]
    parts.extend(struct.pack("!i", -1) if c is None else struct.pack("!i", len(c)) + c for c in cells)
    return _frame(b"D", b"".join(parts))


def _read_exact(conn: socket.socket, n: int) -> bytes:
    """Read exactly n bytes from a socket."""
    buf = bytearray()
    while len(buf) < n:
        chunk = conn.recv(n - len(buf))
        if not chunk:
            raise EOFError("unexpected EOF")
        buf.extend(chunk)
    return bytes(buf)


def _read_startup(conn: socket.socket) -> None:
    """Drain startup frame."""
    raw_len = _read_exact(conn, 4)
    (length,) = struct.unpack("!i", raw_len)
    _read_exact(conn, length - 4)


def _read_until_sync_or_query(conn: socket.socket) -> list[tuple[bytes, bytes]]:
    """Read frontend frames until Sync ('S') or Query ('Q') or Terminate ('X')."""
    frames: list[tuple[bytes, bytes]] = []
    while True:
        hdr = _read_exact(conn, 5)
        tag = hdr[:1]
        (length,) = struct.unpack("!i", hdr[1:5])
        body = _read_exact(conn, length - 4)
        frames.append((tag, body))
        if tag in (b"S", b"Q", b"X"):
            return frames


def _error_response(sqlstate: str, message: str) -> bytes:
    """Build a PostgreSQL ErrorResponse ('E') frame."""
    body = b"SERROR\x00C" + sqlstate.encode("ascii") + b"\x00M" + message.encode("utf-8") + b"\x00\x00"
    return _frame(b"E", body)


def _extract_sql_from_frames(
    frames: list[tuple[bytes, bytes]],
    prepared: dict[bytes, str] | None = None,
) -> str:
    """Extract the SQL text from a Query ('Q'), Parse ('P'), or cached Bind ('B') frame."""
    for tag, body in frames:
        if tag == b"Q":
            return body.rstrip(b"\x00").decode("utf-8")
        if tag == b"P":
            parts = body.split(b"\x00", 2)
            stmt_name = parts[0]
            sql = parts[1].decode("utf-8")
            if prepared is not None:
                prepared[stmt_name] = sql
            return sql
    if prepared is not None:
        for tag, body in frames:
            if tag == b"B":
                parts = body.split(b"\x00", 2)
                return prepared.get(parts[1], "")
    return ""


def _run_loopback_pg(
    handler: Callable[[socket.socket], None],
    *,
    backlog: int = 2,
) -> tuple[int, threading.Thread, list[BaseException], socket.socket]:
    """Start a loopback TCP server running handler(conn) for each accepted client."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(backlog)
    port = srv.getsockname()[1]
    errors: list[BaseException] = []

    def _runner() -> None:
        try:
            conn, _ = srv.accept()
            with conn:
                handler(conn)
        except BaseException as exc:
            errors.append(exc)
        finally:
            srv.close()

    thread = threading.Thread(target=_runner, daemon=True)
    thread.start()
    return port, thread, errors, srv


def _make_sync_client(port: int) -> SyncPostgresClient:
    """Create a loopback SyncPostgresClient for tests."""
    return SyncPostgresClient(
        user="postgres",
        database="app",
        host="127.0.0.1",
        port=port,
        sslmode="disable",
    )


def _make_async_client(port: int) -> AsyncPostgresClient:
    """Create a loopback AsyncPostgresClient for tests."""
    return AsyncPostgresClient(
        user="postgres",
        database="app",
        host="127.0.0.1",
        port=port,
        sslmode="disable",
    )


_CLIENT_FACTORIES: dict[Literal["sync", "async"], Callable[[int], Any]] = {
    "sync": _make_sync_client,
    "async": _make_async_client,
}


def _pg_frame(tag: bytes, payload: bytes) -> bytes:
    """Build a length-prefixed PostgreSQL wire frame."""
    return tag + struct.pack(">i", len(payload) + 4) + payload


def _pg_trust_greeting_frames(server_version: str = "17.2") -> bytes:
    """Build AuthenticationOk + ParameterStatus + BackendKeyData + ReadyForQuery(Idle) frames."""
    auth_ok = _pg_frame(b"R", struct.pack(">i", 0))
    ps_enc = _pg_frame(b"S", b"client_encoding\x00UTF8\x00")
    ps_ver = _pg_frame(b"S", b"server_version\x00" + server_version.encode("utf-8") + b"\x00")
    key_data = _pg_frame(b"K", struct.pack(">ii", 4242, 987654))
    ready = _pg_frame(b"Z", b"I")
    return auth_ok + ps_enc + ps_ver + key_data + ready


def _pg_error_frame(sqlstate: str, message: str) -> bytes:
    """Build a PostgreSQL ErrorResponse wire frame."""
    body = b"SERROR\x00VERROR\x00C" + sqlstate.encode("ascii") + b"\x00M" + message.encode("utf-8") + b"\x00\x00"
    return _pg_frame(b"E", body)


def _recv_exact(conn: socket.socket, count: int) -> bytes:
    """Read an exact byte count from a blocking socket."""
    chunks = bytearray()
    while len(chunks) < count:
        part = conn.recv(count - len(chunks))
        if not part:
            msg = "unexpected EOF while reading startup packet"
            raise EOFError(msg)
        chunks.extend(part)
    return bytes(chunks)


def _read_startup_map(conn: socket.socket) -> dict[str, str]:
    """Read a PostgreSQL Protocol 3.0 StartupMessage and return its key-value map."""
    total_len = struct.unpack(">i", _recv_exact(conn, 4))[0]
    body = _recv_exact(conn, total_len - 4)
    proto = struct.unpack(">i", body[:4])[0]
    assert proto == 196608
    raw_items = body[4:].rstrip(b"\x00").split(b"\x00")
    keys = [raw_items[idx].decode("utf-8") for idx in range(0, len(raw_items), 2)]
    vals = [raw_items[idx + 1].decode("utf-8") for idx in range(0, len(raw_items), 2)]
    return dict(zip(keys, vals, strict=True))


__all__ = (
    "_CLIENT_FACTORIES",
    "_auth_ok_and_ready",
    "_data_row_text",
    "_error_response",
    "_extract_sql_from_frames",
    "_frame",
    "_make_async_client",
    "_make_sync_client",
    "_pg_error_frame",
    "_pg_frame",
    "_pg_trust_greeting_frames",
    "_read_exact",
    "_read_startup",
    "_read_startup_map",
    "_read_until_sync_or_query",
    "_recv_exact",
    "_row_desc",
    "_run_loopback_pg",
)
