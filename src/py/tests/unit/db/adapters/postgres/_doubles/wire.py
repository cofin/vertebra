"""Shared loopback PostgreSQL wire framing and client helpers for adapter unit tests."""

import logging
import socket
import struct
import threading
from typing import TYPE_CHECKING, Any, Literal

from vertebra.db.adapters.postgres._native import AsyncPostgresClient, SyncPostgresClient

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = (
    "CLIENT_FACTORIES",
    "auth_ok_and_ready",
    "data_row_text",
    "error_response",
    "extract_sql_from_frames",
    "frame",
    "make_async_client",
    "make_sync_client",
    "read_exact",
    "read_startup",
    "read_startup_map",
    "read_until_sync_or_query",
    "row_desc",
    "run_loopback_pg",
)

_logger = logging.getLogger(__name__)


def frame(tag: bytes, body: bytes) -> bytes:
    """Encode a 5-byte PostgreSQL Protocol 3.0 wire frame."""
    return tag + struct.pack("!i", len(body) + 4) + body


def auth_ok_and_ready(
    server_version: str | None = None,
    *,
    application_name: str | None = None,
    backend_key: tuple[int, int] = (101, 202),
) -> bytes:
    """Build AuthenticationOk + ParameterStatus + BackendKeyData + ReadyForQuery('I') frames."""
    parts = [frame(b"R", struct.pack("!i", 0))]
    if application_name is not None:
        parts.append(frame(b"S", b"application_name\x00" + application_name.encode("utf-8") + b"\x00"))
    parts.append(frame(b"S", b"client_encoding\x00UTF8\x00"))
    if server_version is not None:
        parts.append(frame(b"S", b"server_version\x00" + server_version.encode("utf-8") + b"\x00"))
    parts.append(frame(b"S", b"DateStyle\x00ISO, MDY\x00"))
    parts.append(frame(b"S", b"TimeZone\x00UTC\x00"))
    pid, secret = backend_key
    parts.append(frame(b"K", struct.pack("!ii", pid, secret)))
    parts.append(frame(b"Z", b"I"))
    return b"".join(parts)


def row_desc(cols: tuple[tuple[str, int, int], ...]) -> bytes:
    """Build a RowDescription ('T') frame."""
    parts = [struct.pack("!h", len(cols))]
    parts.extend(
        name.encode("utf-8") + b"\x00" + struct.pack("!ihihih", 0, 0, oid, 4, -1, fmt) for name, oid, fmt in cols
    )
    return frame(b"T", b"".join(parts))


def data_row_text(cells: tuple[bytes | None, ...]) -> bytes:
    """Build a DataRow ('D') frame."""
    parts = [struct.pack("!h", len(cells))]
    parts.extend(struct.pack("!i", -1) if c is None else struct.pack("!i", len(c)) + c for c in cells)
    return frame(b"D", b"".join(parts))


def read_exact(conn: socket.socket, count: int) -> bytes:
    """Read exactly ``count`` bytes from a blocking socket."""
    buf = bytearray()
    while len(buf) < count:
        chunk = conn.recv(count - len(buf))
        if not chunk:
            raise EOFError("unexpected EOF")
        buf.extend(chunk)
    return bytes(buf)


def read_startup(conn: socket.socket) -> None:
    """Drain a PostgreSQL startup frame."""
    raw_len = read_exact(conn, 4)
    (length,) = struct.unpack("!i", raw_len)
    read_exact(conn, length - 4)


def read_startup_map(conn: socket.socket) -> dict[str, str]:
    """Read a PostgreSQL Protocol 3.0 StartupMessage and return its key-value map."""
    total_len = struct.unpack("!i", read_exact(conn, 4))[0]
    body = read_exact(conn, total_len - 4)
    proto = struct.unpack("!i", body[:4])[0]
    assert proto == 196608
    raw_items = body[4:].rstrip(b"\x00").split(b"\x00")
    keys = [raw_items[idx].decode("utf-8") for idx in range(0, len(raw_items), 2)]
    vals = [raw_items[idx + 1].decode("utf-8") for idx in range(0, len(raw_items), 2)]
    return dict(zip(keys, vals, strict=True))


def read_until_sync_or_query(conn: socket.socket) -> list[tuple[bytes, bytes]]:
    """Read frontend frames until Sync ('S'), Query ('Q'), or Terminate ('X')."""
    frames: list[tuple[bytes, bytes]] = []
    while True:
        hdr = read_exact(conn, 5)
        tag = hdr[:1]
        (length,) = struct.unpack("!i", hdr[1:5])
        body = read_exact(conn, length - 4)
        frames.append((tag, body))
        if tag in (b"S", b"Q", b"X"):
            return frames


def error_response(sqlstate: str, message: str) -> bytes:
    """Build a PostgreSQL ErrorResponse ('E') frame."""
    body = b"SERROR\x00VERROR\x00C" + sqlstate.encode("ascii") + b"\x00M" + message.encode("utf-8") + b"\x00\x00"
    return frame(b"E", body)


def extract_sql_from_frames(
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


def run_loopback_pg(
    handler: "Callable[[socket.socket], None]",
    *,
    backlog: int = 2,
) -> tuple[int, threading.Thread, list[BaseException], socket.socket]:
    """Start a loopback TCP server running handler(conn) for one accepted client."""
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
            _logger.debug("Loopback PostgreSQL server handler raised exception", exc_info=True)
            errors.append(exc)
        finally:
            srv.close()

    thread = threading.Thread(target=_runner, daemon=True)
    thread.start()
    return port, thread, errors, srv


def make_sync_client(port: int, *, connect_timeout: float = 5.0) -> SyncPostgresClient:
    """Create a loopback SyncPostgresClient for tests."""
    return SyncPostgresClient(
        user="postgres",
        database="app",
        host="127.0.0.1",
        port=port,
        sslmode="disable",
        connect_timeout=connect_timeout,
    )


def make_async_client(port: int, *, connect_timeout: float = 5.0) -> AsyncPostgresClient:
    """Create a loopback AsyncPostgresClient for tests."""
    return AsyncPostgresClient(
        user="postgres",
        database="app",
        host="127.0.0.1",
        port=port,
        sslmode="disable",
        connect_timeout=connect_timeout,
    )


CLIENT_FACTORIES: 'dict[Literal["sync", "async"], Callable[..., Any]]' = {
    "sync": make_sync_client,
    "async": make_async_client,
}
