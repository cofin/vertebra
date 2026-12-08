"""Capture golden Sybase ASE TDS 5.0 wire fixtures via a host TCP recording proxy."""

from __future__ import annotations

import argparse
import dataclasses
import importlib
import shlex
import socket
import struct
import sys
import threading
from contextlib import suppress
from pathlib import Path
from typing import Any

from pytest_databases._service import ContainerService
from pytest_databases.docker.sybase import (
    DEFAULT_SYBASE_IMAGE,
    ISQL_CANDIDATES,
    SYBASE_DATABASE,
    SYBASE_PASSWORD,
    SYBASE_USER,
    provide_sybase_service,
)
from pytest_databases.helpers import exec_output_to_bytes

TDS_HEADER_LEN = 8
TDS_STATUS_EOM = 0x01
TDS_PKT_LOGIN = 0x02
TDS_PKT_REPLY = 0x04
TDS_TOKEN_ROWFMT2 = 0x61
TDS_TOKEN_MSG = 0x65
TDS_TOKEN_LOGINACK = 0xAD
TDS_TOKEN_ROWFMT = 0xEE
TDS_TOKEN_DONE = 0xFD
SYBASE_ENV_SCRIPT = "/opt/sybase/SYBASE.sh"
DEFAULT_STARTUP_TIMEOUT = 300

GOLDEN_SELECT_SQL = (
    "SELECT CAST(7 AS INT) AS i, CAST(-12.34 AS NUMERIC(10,2)) AS n, "
    "CONVERT(MONEY, -1.0) AS m, CAST('h\u00e9' AS UNIVARCHAR(8)) AS u, "
    "CAST('x' AS UNITEXT) AS ut, "
    "CAST('2026-12-05 12:34:56.789012' AS BIGDATETIME) AS bdt, "
    "CAST('12:34:56.123456' AS BIGTIME) AS bt, "
    "CAST(NULL AS VARCHAR(8)) AS v, CAST(1 AS BIT) AS b"
)


@dataclasses.dataclass
class RecordedConnection:
    """Raw directional wire recordings captured for one proxied TCP connection."""

    client_chunks: list[bytes] = dataclasses.field(default_factory=list)
    server_chunks: list[bytes] = dataclasses.field(default_factory=list)

    def client_bytes(self) -> bytes:
        """Return concatenated client-to-server bytes."""
        return b"".join(self.client_chunks)

    def server_bytes(self) -> bytes:
        """Return concatenated server-to-client bytes."""
        return b"".join(self.server_chunks)


class TdsRecordingProxy:
    """Plain TCP forwarding proxy that records raw client and server bytes per connection."""

    def __init__(self, target_host: str, target_port: int, bind_host: str = "0.0.0.0") -> None:
        """Initialize the TCP proxy targeting a running Sybase ASE port."""
        self._target_host = target_host
        self._target_port = target_port
        self._bind_host = bind_host
        self._server_sock: socket.socket | None = None
        self._stop_event = threading.Event()
        self._accept_thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self._connections: list[RecordedConnection] = []
        self._worker_threads: list[threading.Thread] = []

    @property
    def port(self) -> int:
        """Return the bound local TCP port of the proxy listener."""
        if self._server_sock is None:
            msg = "Proxy socket has not been started."
            raise RuntimeError(msg)
        return int(self._server_sock.getsockname()[1])

    @property
    def connections(self) -> list[RecordedConnection]:
        """Return a snapshot of recorded TCP connections in accept order."""
        with self._lock:
            return list(self._connections)

    def start(self) -> None:
        """Bind and start accepting proxied connections on a background thread."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self._bind_host, 0))
        sock.listen(16)
        sock.settimeout(0.25)
        self._server_sock = sock
        self._stop_event.clear()
        self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._accept_thread.start()

    def stop(self) -> None:
        """Stop accepting new connections and wait for active relays to complete."""
        self._stop_event.set()
        if self._server_sock is not None:
            with suppress(OSError):
                self._server_sock.close()
            self._server_sock = None
        if self._accept_thread is not None:
            self._accept_thread.join(timeout=5.0)
        for worker in self._worker_threads:
            worker.join(timeout=5.0)

    def _accept_loop(self) -> None:
        """Accept incoming client sockets and spawn bidirectional relay threads."""
        while not self._stop_event.is_set():
            sock = self._server_sock
            if sock is None:
                return
            try:
                client_sock, _ = sock.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            recorded = RecordedConnection()
            with self._lock:
                self._connections.append(recorded)
            worker = threading.Thread(target=self._relay_connection, args=(client_sock, recorded), daemon=True)
            self._worker_threads.append(worker)
            worker.start()

    def _relay_connection(self, client_sock: socket.socket, recorded: RecordedConnection) -> None:
        """Forward bytes bidirectionally between client_sock and the Sybase server."""
        upstream = socket.create_connection((self._target_host, self._target_port), timeout=30.0)
        upstream.settimeout(None)
        client_sock.settimeout(None)

        def _pump(src: socket.socket, dst: socket.socket, sink: list[bytes]) -> None:
            try:
                while True:
                    chunk = src.recv(65536)
                    if not chunk:
                        break
                    sink.append(chunk)
                    dst.sendall(chunk)
            except OSError:
                pass
            finally:
                with suppress(OSError):
                    dst.shutdown(socket.SHUT_WR)

        c2s = threading.Thread(target=_pump, args=(client_sock, upstream, recorded.client_chunks), daemon=True)
        s2c = threading.Thread(target=_pump, args=(upstream, client_sock, recorded.server_chunks), daemon=True)
        c2s.start()
        s2c.start()
        c2s.join()
        s2c.join()
        client_sock.close()
        upstream.close()


def split_tds_messages(raw: bytes) -> list[bytes]:
    """Split a raw TDS 5.0 byte stream into complete messages terminated by STATUS_EOM.

    Args:
        raw: Concatenated TDS 5.0 packet bytes from one stream direction.

    Returns:
        List of raw message byte slices ending with STATUS_EOM.

    Raises:
        ValueError: If packet framing is truncated or invalid.
    """
    messages: list[bytes] = []
    offset = 0
    msg_start = 0
    total = len(raw)
    while offset < total:
        if offset + TDS_HEADER_LEN > total:
            msg = f"Truncated TDS header at byte offset {offset} of {total}."
            raise ValueError(msg)
        _pkt_type, status, pkt_len = struct.unpack_from(">BBH", raw, offset)
        if pkt_len < TDS_HEADER_LEN or offset + pkt_len > total:
            msg = f"Invalid TDS packet length {pkt_len} at byte offset {offset} of {total}."
            raise ValueError(msg)
        offset += pkt_len
        if status & TDS_STATUS_EOM:
            messages.append(raw[msg_start:offset])
            msg_start = offset
    if msg_start < total:
        messages.append(raw[msg_start:total])
    return messages


def strip_tds_headers(message: bytes) -> bytes:
    """Concatenate the payload bytes of all TDS packets inside one TDS message."""
    payloads: list[bytes] = []
    offset = 0
    total = len(message)
    while offset < total:
        _pkt_type, _status, pkt_len = struct.unpack_from(">BBH", message, offset)
        payloads.append(message[offset + TDS_HEADER_LEN : offset + pkt_len])
        offset += pkt_len
    return b"".join(payloads)


def detect_container_gateway(container: Any) -> str:
    """Resolve the host IP reachable from inside a running container.

    Args:
        container: Running Docker container instance.

    Returns:
        IPv4 address string pointing to the container's default gateway on the host.

    Raises:
        RuntimeError: If no routable gateway address can be determined.
    """
    container.reload()
    network_settings = container.attrs.get("NetworkSettings", {})
    gateway = network_settings.get("Gateway")
    if isinstance(gateway, str) and gateway:
        return gateway
    networks = network_settings.get("Networks", {})
    if isinstance(networks, dict):
        for net_info in networks.values():
            if isinstance(net_info, dict):
                net_gw = net_info.get("Gateway")
                if isinstance(net_gw, str) and net_gw:
                    return net_gw
    res = container.exec_run(["sh", "-c", "awk '$2 == \"00000000\" { print $3; exit }' /proc/net/route"])
    hex_gw = exec_output_to_bytes(res.output).decode("ascii", errors="replace").strip()
    if len(hex_gw) == 8:
        raw_ip = bytes.fromhex(hex_gw)
        return ".".join(str(octet) for octet in reversed(raw_ip))
    msg = "Unable to resolve default container gateway IP for host recording proxy."
    raise RuntimeError(msg)


def verify_proxy_reachable(container: Any, gateway_ip: str, proxy_port: int) -> None:
    """Verify the container can establish a TCP connection to the host recording proxy."""
    probe = (
        f"if command -v nc >/dev/null 2>&1; then nc -z -w 3 {shlex.quote(gateway_ip)} {proxy_port}; "
        f"elif command -v python3 >/dev/null 2>&1; then "
        f"python3 -c \"import socket; s=socket.create_connection(({gateway_ip!r}, {proxy_port}), 3); s.close()\"; "
        f"else exec 3<>/dev/tcp/{gateway_ip}/{proxy_port} && exec 3<&-; fi"
    )
    res = container.exec_run(["bash", "-c", probe])
    if res.exit_code != 0:
        detail = exec_output_to_bytes(res.output).decode("utf-8", errors="replace").strip()
        msg = (
            f"Host recording proxy at {gateway_ip}:{proxy_port} is unreachable from inside the Sybase "
            f"container (exit {res.exit_code}): {detail}"
        )
        raise RuntimeError(msg)


def run_isql_via_proxy(
    container: Any,
    gateway_ip: str,
    proxy_port: int,
    sql: str,
    *,
    user: str,
    password: str,
    database: str,
    encrypt_password: bool = False,
) -> tuple[int, str]:
    """Run SAP isql inside the container against a temporary interfaces entry targeting the host proxy."""
    batch = f"{sql.strip()}\ngo\n"
    alias = "CAPTURE_PROXY"
    interfaces_content = (
        f"{alias}\n"
        f"\tmaster tcp ether {gateway_ip} {proxy_port}\n"
        f"\tquery tcp ether {gateway_ip} {proxy_port}\n"
    )
    encrypt_flag = " -X" if encrypt_password else ""
    isql_args = (
        f"-I /tmp/vtb_capture_interfaces -S {alias} -U {shlex.quote(user)} -P {shlex.quote(password)} "
        f"-D {shlex.quote(database)} -J utf8 -w 2048 --retserverror -b{encrypt_flag}"
    )
    script = (
        f"if [ -f {SYBASE_ENV_SCRIPT} ]; then . {SYBASE_ENV_SCRIPT} >/dev/null 2>&1; fi; "
        f"printf %s {shlex.quote(interfaces_content)} > /tmp/vtb_capture_interfaces; "
        f"for bin in {' '.join(ISQL_CANDIDATES)}; do "
        f"if command -v $bin >/dev/null 2>&1; then "
        f"printf %s {shlex.quote(batch)} | $bin {isql_args}; "
        f"rc=$?; rm -f /tmp/vtb_capture_interfaces; exit $rc; "
        f"fi; "
        f"done; "
        f"rm -f /tmp/vtb_capture_interfaces; exit 127"
    )
    res = container.exec_run(["sh", "-c", script])
    output = exec_output_to_bytes(res.output).decode("utf-8", errors="replace")
    return (res.exit_code if res.exit_code is not None else -1), output


def get_isql_version(container: Any) -> str:
    """Query the in-container isql client version banner."""
    script = (
        f"if [ -f {SYBASE_ENV_SCRIPT} ]; then . {SYBASE_ENV_SCRIPT} >/dev/null 2>&1; fi; "
        f"for bin in {' '.join(ISQL_CANDIDATES)}; do "
        f"if command -v $bin >/dev/null 2>&1; then $bin -v; exit 0; fi; "
        f"done; exit 127"
    )
    res = container.exec_run(["sh", "-c", script])
    return exec_output_to_bytes(res.output).decode("utf-8", errors="replace").strip()


def find_login_end_index(server_messages: list[bytes]) -> int:
    """Find the index of the final server message belonging to the login exchange.

    Args:
        server_messages: TDS messages received from the server in order.

    Returns:
        Zero-based index of the message carrying final TDS_LOGINACK status 5 (TDS_LOG_SUCCEED).

    Raises:
        RuntimeError: If no login completion message carrying TDS_LOGINACK succeed is found.
    """
    for idx, message in enumerate(server_messages):
        payload = strip_tds_headers(message)
        pos = payload.find(bytes([TDS_TOKEN_LOGINACK]))
        while pos != -1 and pos + 4 <= len(payload):
            if payload[pos + 3] == 5:
                return idx
            pos = payload.find(bytes([TDS_TOKEN_LOGINACK]), pos + 1)
    msg = "Could not locate TDS_LOGINACK (status=5) completion message in captured server stream."
    raise RuntimeError(msg)


def find_query_message_index(client_messages: list[bytes], start_index: int) -> int:
    """Find the index of the client message carrying the golden SELECT query."""
    for idx in range(start_index, len(client_messages)):
        payload = strip_tds_headers(client_messages[idx])
        if b"CAST(7 AS INT)" in payload:
            return idx
    msg = "Could not locate golden SELECT query in captured client stream."
    raise RuntimeError(msg)


def ensure_sybase_image(image: str) -> None:
    """Pull the amd64 Sybase ASE Docker image if not already present locally."""
    docker_mod = importlib.import_module("docker")
    docker_errors = importlib.import_module("docker.errors")
    image_not_found: type[Exception] = docker_errors.ImageNotFound
    client = docker_mod.from_env()
    try:
        client.images.get(image)
    except image_not_found:
        repo, _, tag = image.partition(":")
        client.images.pull(repo, tag=tag or "latest", platform="linux/amd64")


def capture_fixtures(out_dir: Path, image: str, timeout: int) -> dict[str, int | str]:
    """Run the Sybase container, capture plain and encrypted wire fixtures, and write them to out_dir.

    Args:
        out_dir: Directory where the six ``.bin`` fixture files are written.
        image: Docker image reference (defaults to ``datagrip/sybase:16.0``).
        timeout: Container startup timeout in seconds.

    Returns:
        Summary metadata dictionary describing captured fixture sizes and protocol tokens.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    ensure_sybase_image(image)
    with (
        ContainerService.standalone() as container_service,
        provide_sybase_service(
            container_service=container_service,
            sybase_image=image,
            sybase_user=SYBASE_USER,
            sybase_password=SYBASE_PASSWORD,
            sybase_database=SYBASE_DATABASE,
            sybase_startup_timeout=timeout,
            xdist_sybase_isolation_level="database",
        ) as service,
    ):
        gateway_ip = detect_container_gateway(service.container)
        isql_version = get_isql_version(service.container)
        proxy = TdsRecordingProxy(service.host, service.port)
        proxy.start()
        try:
            verify_proxy_reachable(service.container, gateway_ip, proxy.port)

            plain_start = len(proxy.connections)
            rc_plain, out_plain = run_isql_via_proxy(
                service.container,
                gateway_ip,
                proxy.port,
                GOLDEN_SELECT_SQL,
                user=service.user,
                password=service.password,
                database=service.database,
                encrypt_password=False,
            )
            if rc_plain != 0:
                msg = f"Plain isql capture failed (exit {rc_plain}): {out_plain}"
                raise RuntimeError(msg)
            plain_conn = proxy.connections[plain_start]

            enc_start = len(proxy.connections)
            rc_enc, out_enc = run_isql_via_proxy(
                service.container,
                gateway_ip,
                proxy.port,
                "SELECT 1",
                user=service.user,
                password=service.password,
                database=service.database,
                encrypt_password=True,
            )
            if rc_enc != 0:
                msg = f"Encrypted isql -X capture failed (exit {rc_enc}): {out_enc}"
                raise RuntimeError(msg)
            enc_conn = proxy.connections[enc_start]
        finally:
            proxy.stop()

    plain_client_msgs = split_tds_messages(plain_conn.client_bytes())
    plain_server_msgs = split_tds_messages(plain_conn.server_bytes())
    plain_login_server_end = find_login_end_index(plain_server_msgs)
    query_idx = find_query_message_index(plain_client_msgs, 1)

    login_plain_client = plain_client_msgs[0]
    login_plain_server = b"".join(plain_server_msgs[: plain_login_server_end + 1])
    select_types_client = plain_client_msgs[query_idx]
    select_types_server = plain_server_msgs[query_idx]

    enc_client_msgs = split_tds_messages(enc_conn.client_bytes())
    enc_server_msgs = split_tds_messages(enc_conn.server_bytes())
    enc_login_end = find_login_end_index(enc_server_msgs)
    login_encrypt_client = b"".join(enc_client_msgs[: enc_login_end + 1])
    login_encrypt_server = b"".join(enc_server_msgs[: enc_login_end + 1])

    payloads = {
        "login_plain_client.bin": login_plain_client,
        "login_plain_server.bin": login_plain_server,
        "select_types_client.bin": select_types_client,
        "select_types_server.bin": select_types_server,
        "login_encrypt_client.bin": login_encrypt_client,
        "login_encrypt_server.bin": login_encrypt_server,
    }
    for filename, data in payloads.items():
        (out_dir / filename).write_bytes(data)

    select_payload = strip_tds_headers(select_types_server)
    if select_payload[:1] == bytes([TDS_TOKEN_ROWFMT2]):
        rowfmt_token = "TDS_ROWFMT2 (0x61)"
    elif select_payload[:1] == bytes([TDS_TOKEN_ROWFMT]):
        rowfmt_token = "TDS_ROWFMT (0xEE)"
    else:
        rowfmt_token = f"0x{select_payload[0]:02x}"
    login_record_len = len(strip_tds_headers(login_plain_client))
    return {
        "isql_version": isql_version,
        "login_record_len": login_record_len,
        "rowfmt_token": rowfmt_token,
        "plain_client_msgs": len(plain_client_msgs),
        "plain_server_msgs": len(plain_server_msgs),
        "enc_login_rounds": enc_login_end + 1,
    }


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for capturing golden Sybase ASE TDS 5.0 wire fixtures."""
    parser = argparse.ArgumentParser(description="Capture golden Sybase ASE TDS 5.0 wire fixtures.")
    parser.add_argument(
        "--out",
        type=Path,
        default=Path("src/rs/vertebra-sybase/tests/fixtures"),
        help="Destination directory for captured .bin fixture files.",
    )
    parser.add_argument(
        "--image",
        default=DEFAULT_SYBASE_IMAGE,
        help="Sybase ASE container image reference.",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=DEFAULT_STARTUP_TIMEOUT,
        help="Container startup timeout in seconds.",
    )
    args = parser.parse_args(argv)
    try:
        summary = capture_fixtures(args.out, args.image, args.timeout)
    except (OSError, RuntimeError, ValueError) as exc:
        sys.stderr.write(f"capture_sybase_fixtures failed: {exc}\n")
        return 1
    for key, value in summary.items():
        sys.stdout.write(f"{key}: {value}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
