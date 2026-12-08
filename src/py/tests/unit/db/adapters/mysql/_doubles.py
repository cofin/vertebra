"""Shared loopback MySQL wire helpers and TLS fake server for MySQL adapter unit tests."""

from __future__ import annotations

import hashlib
import socket
import ssl
import struct
import subprocess
import tempfile
import threading
from pathlib import Path

__all__ = (
    "_MYSQL_CLIENT_SSL_CAPABILITY",
    "_MySQLTlsLoopbackServer",
    "_extract_handshake_auth_data",
    "_generate_mysql_tls_credentials",
    "_mysql_err_packet",
    "_mysql_handshake_v10",
    "_mysql_native_scramble",
    "_mysql_ok_packet",
    "_mysql_packet",
    "_read_mysql_packet",
)

_MYSQL_CLIENT_SSL_CAPABILITY = 0x0000_0800


def _mysql_packet(seq: int, payload: bytes) -> bytes:
    """Frame ``payload`` with a 4-byte MySQL wire packet header."""
    length = len(payload)
    header = bytes((length & 0xFF, (length >> 8) & 0xFF, (length >> 16) & 0xFF, seq & 0xFF))
    return header + payload


def _read_mysql_packet(conn: socket.socket) -> tuple[int, bytes]:
    """Read one framed MySQL wire packet and return ``(sequence_id, payload)``."""
    header = b""
    while len(header) < 4:
        chunk = conn.recv(4 - len(header))
        if not chunk:
            raise EOFError("unexpected EOF reading MySQL header")
        header += chunk
    length = header[0] | (header[1] << 8) | (header[2] << 16)
    seq = header[3]
    payload = b""
    while len(payload) < length:
        chunk = conn.recv(length - len(payload))
        if not chunk:
            raise EOFError("unexpected EOF reading MySQL payload")
        payload += chunk
    return seq, payload


def _mysql_native_scramble(password: str, nonce: bytes) -> bytes:
    """Compute the ``mysql_native_password`` SHA-1 authentication scramble."""
    if not password:
        return b""
    stage1 = hashlib.sha1(password.encode("utf-8")).digest()
    stage2 = hashlib.sha1(stage1).digest()
    challenge = hashlib.sha1(nonce + stage2).digest()
    return bytes(a ^ b for a, b in zip(stage1, challenge, strict=True))


def _extract_handshake_auth_data(payload: bytes) -> bytes:
    """Extract the client authentication payload from a MySQL HandshakeResponse41 packet."""
    caps = struct.unpack_from("<I", payload, 0)[0]
    pos = 32
    nul = payload.find(b"\x00", pos)
    pos = nul + 1
    if caps & 0x0020_0000:
        first = payload[pos]
        pos += 1
        auth_len = first if first < 251 else struct.unpack_from("<H", payload, pos)[0]
        if first >= 251:
            pos += 2
    else:
        auth_len = payload[pos]
        pos += 1
    return payload[pos : pos + auth_len]


def _mysql_handshake_v10(conn_id: int, nonce: bytes, extra_caps: int = 0) -> bytes:
    """Build a MySQL protocol v10 Initial Handshake packet."""
    caps = (
        extra_caps
        | 0x0000_0001
        | 0x0000_0002
        | 0x0000_0004
        | 0x0000_0008
        | 0x0000_0200
        | 0x0000_2000
        | 0x0000_8000
        | 0x0008_0000
        | 0x0020_0000
    )
    return (
        b"\x0a"
        + b"8.4.0-Vertebra\x00"
        + struct.pack("<I", conn_id)
        + nonce[:8]
        + b"\x00"
        + struct.pack("<H", caps & 0xFFFF)
        + b"\x2d"
        + struct.pack("<H", 0x0002)
        + struct.pack("<H", (caps >> 16) & 0xFFFF)
        + b"\x15"
        + (b"\x00" * 10)
        + nonce[8:20]
        + b"\x00"
        + b"mysql_native_password\x00"
    )


def _mysql_ok_packet() -> bytes:
    """Build a minimal MySQL OK packet."""
    return b"\x00\x00\x00\x02\x00\x00\x00"


def _mysql_err_packet(errno: int, sqlstate: str, message: str) -> bytes:
    """Build a MySQL ERR packet carrying ``errno``, ``sqlstate``, and ``message``."""
    return b"\xff" + struct.pack("<H", errno) + b"#" + sqlstate.encode("ascii") + message.encode("utf-8")


def _generate_mysql_tls_credentials(subject_alt_name: str) -> tuple[str, str]:
    """Generate a self-signed leaf certificate and private key carrying one SubjectAltName entry."""
    with tempfile.TemporaryDirectory(prefix="vtb-mysql-tls-") as tmpdir:
        key_path = Path(tmpdir) / "key.pem"
        cert_path = Path(tmpdir) / "cert.pem"
        cmd = [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(key_path),
            "-out",
            str(cert_path),
            "-days",
            "1",
            "-subj",
            "/CN=vtb-mysql-loopback",
            "-addext",
            f"subjectAltName={subject_alt_name}",
            "-addext",
            "basicConstraints=critical,CA:FALSE",
        ]
        subprocess.run(cmd, check=True, capture_output=True, timeout=30)
        return cert_path.read_text(encoding="utf-8"), key_path.read_text(encoding="utf-8")


class _MySQLTlsLoopbackServer:
    """Loopback MySQL wire fake that upgrades to TLS after SSLRequest and rejects the login with error 1045.

    The fake records `ssl_request`, `tls_established`, `tls_rejected`, and `login:<user>` events so tests can
    tell a completed TLS handshake (the client reached authentication) from a certificate rejection.
    """

    def __init__(self, cert_pem: str, key_pem: str) -> None:
        self.events: list[str] = []
        self._ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        with tempfile.TemporaryDirectory(prefix="vtb-mysql-srv-") as tmpdir:
            cert_path = Path(tmpdir) / "cert.pem"
            key_path = Path(tmpdir) / "key.pem"
            cert_path.write_text(cert_pem, encoding="utf-8")
            key_path.write_text(key_pem, encoding="utf-8")
            self._ctx.load_cert_chain(str(cert_path), str(key_path))
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen(8)
        self._listener.settimeout(0.2)
        self.port: int = self._listener.getsockname()[1]
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._serve, name="vtb-mysql-tls-fake", daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        conn_id = 0
        while not self._stop.is_set():
            try:
                conn, _ = self._listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            conn_id += 1
            with conn:
                conn.settimeout(5.0)
                try:
                    self._handle(conn, conn_id)
                except (OSError, EOFError):
                    self.events.append("io_closed")

    def _handle(self, conn: socket.socket, conn_id: int) -> None:
        nonce = hashlib.sha1(f"vtb-tls-{conn_id}".encode()).digest()
        conn.sendall(_mysql_packet(0, _mysql_handshake_v10(conn_id, nonce, _MYSQL_CLIENT_SSL_CAPABILITY)))
        _, ssl_request = _read_mysql_packet(conn)
        client_caps = struct.unpack_from("<I", ssl_request, 0)[0]
        if len(ssl_request) != 32 or not client_caps & _MYSQL_CLIENT_SSL_CAPABILITY:
            self.events.append("plaintext_login")
            return
        self.events.append("ssl_request")
        try:
            tls_conn = self._ctx.wrap_socket(conn, server_side=True)
        except ssl.SSLError:
            self.events.append("tls_rejected")
            return
        with tls_conn:
            self.events.append("tls_established")
            try:
                seq, login = _read_mysql_packet(tls_conn)
            except (ssl.SSLError, EOFError):
                self.events.append("tls_rejected")
                return
            user = login[32 : login.index(b"\x00", 32)].decode("utf-8")
            self.events.append(f"login:{user}")
            tls_conn.sendall(_mysql_packet(seq + 1, _mysql_err_packet(1045, "28000", "Access denied for user")))

    def close(self) -> None:
        """Stop the accept loop, close the listening socket, and join the server thread."""
        self._stop.set()
        self._listener.close()
        self._thread.join(timeout=5.0)
