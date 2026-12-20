"""Unit tests for Cloud SQL and AlloyDB zero-sidecar mTLS dialers."""

import asyncio
import contextlib
import inspect
import socket
import ssl
import struct
import subprocess
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, cast

import pytest

from tests._support.sql import FakeReader, FakeWriter
from vertebra.db import (
    AlloyDBClusterURI,
    AsyncAlloyDBDialer,
    AsyncCloudSQLDialer,
    CloudSQLInstanceURI,
)
from vertebra.db.cloud.gcp import (
    AlloyDBAuthType,
    AlloyDBConfig,
    CloudSQLConfig,
    EphemeralCertBundle,
    SyncAlloyDBDialer,
    SyncCloudSQLDialer,
)
from vertebra.storage import GcpTokenSnapshot
from vertebra.utils.concurrency import TaskGroup, checkpoint
from vertebra.utils.serializers import decode_json, encode_json_bytes


def _await_tls_peer_close(tls_conn: ssl.SSLSocket) -> None:
    """Read until the client closes its side of a TLS connection.

    Closing the server socket while the client is still sending its `close_notify` makes macOS
    answer with a TCP reset, which surfaces as `ConnectionResetError` from the client's
    `StreamWriter.wait_closed()`. Draining to EOF keeps the shutdown orderly on every platform.

    Args:
        tls_conn: Server-side TLS socket that has finished writing its response.
    """
    tls_conn.settimeout(2.0)
    with contextlib.suppress(OSError):
        while tls_conn.recv(1024):
            pass


def _generate_test_tls_credentials() -> tuple[str, str]:
    """Generate self-signed test X.509 certificate and private key using OpenSSL."""
    with tempfile.TemporaryDirectory(prefix="vtb-test-tls-") as tmpdir:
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
            "/CN=my-proj:my-pg",
        ]
        subprocess.run(cmd, check=True, capture_output=True, timeout=30)
        return cert_path.read_text(encoding="utf-8"), key_path.read_text(encoding="utf-8")


def test_cloudsql_config_and_uri_parsing() -> None:
    """Verify Cloud SQL instance connection name parsing, URI properties, and lead window."""
    uri = CloudSQLInstanceURI.parse("my-proj:us-central1:my-pg")
    assert uri.project == "my-proj"
    assert uri.region == "us-central1"
    assert uri.instance == "my-pg"
    assert uri.expected_server_cn == "my-proj:my-pg"
    assert "generateEphemeralCert" in uri.generate_ephemeral_cert_url()

    cfg = CloudSQLConfig(
        instance_connection_name="my-proj:us-central1:my-pg",
        refresh_lead_seconds=300,
    )
    assert cfg.refresh_lead_seconds == 300

    dialer = SyncCloudSQLDialer(cfg)
    assert dialer.needs_refresh(now_ts=1000.0) is True
    dialer.cache_iam_token("mock-token", expires_in_seconds=500, now_ts=1000.0)
    assert dialer.needs_refresh(now_ts=1100.0) is False
    assert dialer.needs_refresh(now_ts=1300.0) is True


def test_cloudsql_dialer_build_tls_context_with_client_pem() -> None:
    """Verify TLS 1.3 client PEM loading and context configuration."""
    cert_pem, key_pem = _generate_test_tls_credentials()
    cfg = CloudSQLConfig(instance_connection_name="my-proj:us-central1:my-pg")
    dialer = SyncCloudSQLDialer(cfg)

    ctx = dialer.build_tls_context(
        ca_pem=cert_pem,
        client_cert_pem=cert_pem,
        client_key_pem=key_pem,
    )
    assert ctx.minimum_version == ssl.TLSVersion.TLSv1_3
    assert ctx.check_hostname is False
    assert ctx.verify_mode == ssl.CERT_REQUIRED


def test_cloudsql_refresh_ephemeral_cert() -> None:
    """Verify exchanging client public key for signed ephemeral cert bundle."""
    cfg = CloudSQLConfig(instance_connection_name="my-proj:us-central1:my-pg")
    dialer = SyncCloudSQLDialer(cfg)

    recorded_url: list[str] = []

    def mock_http(url: str, payload: bytes, headers: dict[str, str]) -> bytes:
        recorded_url.append(url)
        assert headers["Authorization"] == "Bearer mock-oauth-token"
        req_data = decode_json(payload)
        assert req_data["public_key"] == "PUBLIC_KEY_PEM"
        resp = {
            "ephemeralCert": {"cert": "EPHEMERAL_CERT_PEM"},
            "serverCaCert": {"cert": "SERVER_CA_PEM"},
            "ipAddress": "10.0.0.5",
        }
        return encode_json_bytes(resp)

    bundle = dialer.refresh_certificate(
        public_key_pem="PUBLIC_KEY_PEM",
        private_key_pem="PRIVATE_KEY_PEM",
        access_token="mock-oauth-token",
        http_transport=mock_http,
    )
    assert isinstance(bundle, EphemeralCertBundle)
    assert bundle.client_cert_pem == "EPHEMERAL_CERT_PEM"
    assert bundle.ca_cert_pem == "SERVER_CA_PEM"
    assert bundle.server_ip == "10.0.0.5"
    assert "generateEphemeralCert" in recorded_url[0]


def test_alloydb_metadata_exchange_codec() -> None:
    """Verify AlloyDB MetadataExchange request encoding and response decoding."""
    uri = AlloyDBClusterURI.parse("projects/p1/locations/us-central1/clusters/c1/instances/i1")
    assert uri.project == "p1"
    assert uri.instance == "i1"

    req_frame = SyncAlloyDBDialer.encode_metadata_exchange(
        "vertebra/0.1",
        AlloyDBAuthType.IAM,
        "mock-oauth-token",
    )
    assert len(req_frame) > 4

    ok_resp = SyncAlloyDBDialer.encode_metadata_exchange_response(code=1, error_message="")
    code, msg = SyncAlloyDBDialer.decode_metadata_exchange_response(ok_resp)
    assert code == 1
    assert msg == ""

    err_resp = SyncAlloyDBDialer.encode_metadata_exchange_response(
        code=2,
        error_message="IAM token expired",
    )
    with pytest.raises(PermissionError, match="AlloyDB MetadataExchange failed \\(code=2\\): IAM token expired"):
        SyncAlloyDBDialer.decode_metadata_exchange_response(err_resp)

    with pytest.raises(ValueError, match="Frame too short"):
        SyncAlloyDBDialer.decode_metadata_exchange_response(b"\x00\x00")


def test_alloydb_refresh_client_cert() -> None:
    """Verify AlloyDB client certificate exchange with Admin API mock transport."""
    cfg = AlloyDBConfig(instance_uri="projects/p1/locations/us-central1/clusters/c1/instances/i1")
    dialer = SyncAlloyDBDialer(cfg)

    def mock_http(url: str, payload: bytes, headers: dict[str, str]) -> bytes:
        assert "generateClientCertificate" in url
        assert headers["Authorization"] == "Bearer mock-oauth-token"
        req_data = decode_json(payload)
        assert req_data["pem_csr"] == "PUBLIC_KEY_PEM"
        resp = {
            "clientCert": "ALLOYDB_CLIENT_CERT_PEM",
            "caCert": "ALLOYDB_CA_CERT_PEM",
        }
        return encode_json_bytes(resp)

    bundle = dialer.refresh_client_cert(
        public_key_pem="PUBLIC_KEY_PEM",
        private_key_pem="PRIVATE_KEY_PEM",
        access_token="mock-oauth-token",
        http_transport=mock_http,
    )
    assert bundle.client_cert_pem == "ALLOYDB_CLIENT_CERT_PEM"
    assert bundle.ca_cert_pem == "ALLOYDB_CA_CERT_PEM"


def test_end_to_end_mtls_loopback_handshake_for_cloudsql_and_alloydb() -> None:
    """Verify loopback TLS 1.3 mTLS connection and AlloyDB MetadataExchange handshake."""
    cert_pem, key_pem = _generate_test_tls_credentials()

    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.bind(("127.0.0.1", 0))
    server_sock.listen(5)
    port = server_sock.getsockname()[1]

    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_ctx.minimum_version = ssl.TLSVersion.TLSv1_3

    with tempfile.TemporaryDirectory(prefix="vtb-srv-tls-") as tmpdir:
        cfile = Path(tmpdir) / "cert.pem"
        kfile = Path(tmpdir) / "key.pem"
        cfile.write_text(cert_pem, encoding="utf-8")
        kfile.write_text(key_pem, encoding="utf-8")
        server_ctx.load_cert_chain(str(cfile), str(kfile))

    def run_server(is_alloydb: bool = False, reject: bool = False) -> None:
        raw_conn, _ = server_sock.accept()
        tls_conn = server_ctx.wrap_socket(raw_conn, server_side=True)
        try:
            if is_alloydb:
                req_header = tls_conn.recv(4)
                req_len = int.from_bytes(req_header, "big")
                _ = tls_conn.recv(req_len)
                if reject:
                    resp_frame = SyncAlloyDBDialer.encode_metadata_exchange_response(
                        code=2,
                        error_message="unauthorized token",
                    )
                else:
                    resp_frame = SyncAlloyDBDialer.encode_metadata_exchange_response(
                        code=1,
                        error_message="",
                    )
                tls_conn.sendall(resp_frame)
            else:
                tls_conn.sendall(b"OK_CSQL")
        finally:
            tls_conn.close()

    srv_thread = threading.Thread(target=run_server, args=(False, False), daemon=True)
    srv_thread.start()

    csql_cfg = CloudSQLConfig(
        instance_connection_name="my-proj:us-central1:my-pg",
        port=port,
    )
    csql_dialer = SyncCloudSQLDialer(csql_cfg)
    client_ctx = csql_dialer.build_tls_context(
        ca_pem=cert_pem,
        client_cert_pem=cert_pem,
        client_key_pem=key_pem,
    )
    sock = csql_dialer.connect("127.0.0.1", ssl_context=client_ctx)
    data = sock.recv(7)
    assert data == b"OK_CSQL"
    sock.close()
    srv_thread.join(timeout=2.0)

    srv_thread2 = threading.Thread(target=run_server, args=(True, False), daemon=True)
    srv_thread2.start()

    alloy_cfg = AlloyDBConfig(
        instance_uri="projects/p1/locations/us-central1/clusters/c1/instances/i1",
        port=port,
    )
    alloy_dialer = SyncAlloyDBDialer(alloy_cfg)
    alloy_ctx = alloy_dialer.build_tls_context(
        ca_pem=cert_pem,
        client_cert_pem=cert_pem,
        client_key_pem=key_pem,
    )
    alloy_sock = alloy_dialer.connect(
        "127.0.0.1",
        oauth2_token="mock-oauth-token",
        ssl_context=alloy_ctx,
    )
    assert alloy_sock is not None
    alloy_sock.close()
    srv_thread2.join(timeout=2.0)

    srv_thread3 = threading.Thread(target=run_server, args=(True, True), daemon=True)
    srv_thread3.start()

    with pytest.raises(PermissionError, match="AlloyDB MetadataExchange failed \\(code=2\\): unauthorized token"):
        alloy_dialer.connect(
            "127.0.0.1",
            oauth2_token="invalid-token",
            ssl_context=alloy_ctx,
        )
    srv_thread3.join(timeout=2.0)
    server_sock.close()


def test_cloud_dialers_validate_configs() -> None:
    """Cloud SQL and AlloyDB dialers validate config inputs."""
    with pytest.raises(ValueError, match="ip_type"):
        CloudSQLConfig(instance_connection_name="p:r:i", ip_type="ANYCAST")
    with pytest.raises(ValueError, match="refresh_lead_seconds"):
        CloudSQLConfig(instance_connection_name="p:r:i", refresh_lead_seconds=-1)
    with pytest.raises(ValueError, match="ip_type"):
        AlloyDBConfig(instance_uri="projects/p/locations/r/clusters/c/instances/i", ip_type="INTERNAL")

    assert CloudSQLConfig(instance_connection_name="p:r:i", refresh_lead_seconds=0).refresh_lead_seconds == 0


@pytest.mark.parametrize("dialer_kind", ["cloudsql", "alloydb"])
def test_cloud_dialers_default_tls_cert_required_and_native_ephemeral_keypair(
    dialer_kind: str,
) -> None:
    """Default TLS contexts require certificate verification and keygen emits native ECDSA P-384 PEM pairs."""
    dialer: SyncCloudSQLDialer | SyncAlloyDBDialer = (
        SyncCloudSQLDialer(CloudSQLConfig(instance_connection_name="p:r:i"))
        if dialer_kind == "cloudsql"
        else SyncAlloyDBDialer(AlloyDBConfig(instance_uri="projects/p/locations/r/clusters/c/instances/i"))
    )
    ctx = dialer.build_tls_context(ca_pem=None)
    assert ctx.minimum_version == ssl.TLSVersion.TLSv1_3
    assert ctx.check_hostname is False
    assert ctx.verify_mode == ssl.CERT_REQUIRED

    cert_pem_1, priv_pem_1 = dialer.generate_ephemeral_keypair()
    _cert_pem_2, priv_pem_2 = dialer.generate_ephemeral_keypair()
    assert "BEGIN CERTIFICATE" in cert_pem_1
    assert "BEGIN PRIVATE KEY" in priv_pem_1
    assert priv_pem_1 != priv_pem_2


@pytest.mark.parametrize("dialer_kind", ["cloudsql", "alloydb"])
async def test_cloud_dialers_propagate_token_cache_errors_and_serialize_async_refresh(
    dialer_kind: str,
) -> None:
    """Token cache exceptions propagate and async certificate refresh serializes concurrent callers."""

    class _FailingSyncCache:
        def get_token(self) -> str:
            raise RuntimeError("adc-sync-boom")

    class _FailingAsyncCache:
        async def get_token(self) -> str:
            raise RuntimeError("adc-async-boom")

    if dialer_kind == "cloudsql":
        cfg = CloudSQLConfig(instance_connection_name="my-proj:us-central1:my-pg")
        sync_dialer = SyncCloudSQLDialer(cfg, token_cache=_FailingSyncCache())
        with pytest.raises(RuntimeError, match="adc-sync-boom"):
            sync_dialer.refresh_certificate(public_key_pem="PUB", private_key_pem="PRIV")

        async_failing = AsyncCloudSQLDialer(cfg, token_cache=_FailingAsyncCache())
        with pytest.raises(RuntimeError, match="adc-async-boom"):
            await async_failing.refresh_certificate(public_key_pem="PUB", private_key_pem="PRIV")

        async_dialer: AsyncCloudSQLDialer | AsyncAlloyDBDialer = AsyncCloudSQLDialer(cfg)
    else:
        cfg_alloy = AlloyDBConfig(instance_uri="projects/p1/locations/us-central1/clusters/c1/instances/i1")
        sync_alloy = SyncAlloyDBDialer(cfg_alloy, token_cache=_FailingSyncCache())
        with pytest.raises(RuntimeError, match="adc-sync-boom"):
            sync_alloy.refresh_client_cert(public_key_pem="PUB", private_key_pem="PRIV")

        async_alloy_fail = AsyncAlloyDBDialer(cfg_alloy, token_cache=_FailingAsyncCache())
        with pytest.raises(RuntimeError, match="adc-async-boom"):
            await async_alloy_fail.refresh_client_cert(public_key_pem="PUB", private_key_pem="PRIV")

        async_dialer = AsyncAlloyDBDialer(cfg_alloy)

    in_flight = 0
    max_in_flight = 0
    calls = 0
    first_entered = asyncio.Event()
    release_first = asyncio.Event()
    second_started = asyncio.Event()

    async def _async_http(_url: str, _payload: bytes, _headers: dict[str, str]) -> bytes:
        nonlocal in_flight, max_in_flight, calls
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        calls += 1
        call_num = calls
        if call_num == 1:
            first_entered.set()
            await release_first.wait()
        in_flight -= 1
        if dialer_kind == "cloudsql":
            return b'{"ephemeralCert":{"cert":"CERT"},"serverCaCert":{"cert":"CA"},"ipAddress":"10.0.0.1"}'
        return b'{"clientCert":"CERT","caCert":"CA"}'

    async def _invoke(*, is_second: bool = False) -> None:
        if is_second:
            second_started.set()
        if isinstance(async_dialer, AsyncCloudSQLDialer):
            await async_dialer.refresh_certificate(
                public_key_pem="PUB",
                private_key_pem="PRIV",
                access_token="tok",
                http_transport=_async_http,
            )
        else:
            await async_dialer.refresh_client_cert(
                public_key_pem="PUB",
                private_key_pem="PRIV",
                access_token="tok",
                http_transport=_async_http,
            )

    async with TaskGroup() as tg:
        tg.start_soon(lambda: _invoke(is_second=False))
        await first_entered.wait()
        tg.start_soon(lambda: _invoke(is_second=True))
        await second_started.wait()
        await checkpoint()
        assert calls == 1
        assert in_flight == 1
        release_first.set()

    assert calls == 2
    assert max_in_flight == 1


@pytest.mark.parametrize("auth_type", [AlloyDBAuthType.IAM, AlloyDBAuthType.BUILT_IN])
def test_alloydb_encode_metadata_exchange_uses_native_extension(auth_type: AlloyDBAuthType) -> None:
    """Native encode_alloydb_metadata_exchange produces frames matching pure-Python decoding."""
    frame = SyncAlloyDBDialer.encode_metadata_exchange("vertebra/0.9", auth_type, "tok-xyz")
    decoded = SyncAlloyDBDialer.decode_metadata_exchange(frame)
    assert decoded == {
        "user_agent": "vertebra/0.9",
        "auth_type": auth_type,
        "oauth2_token": "tok-xyz",
    }


def test_cloud_dialers_sync_connect_uses_cached_cert_bundle_and_callable_token_cache() -> None:
    """Sync CloudSQL/AlloyDB connect uses cached mTLS cert bundles and SyncAlloyDBDialer.__call__ resolves cached tokens."""
    cert_pem, key_pem = _generate_test_tls_credentials()
    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    server_ctx.verify_mode = ssl.CERT_REQUIRED
    server_ctx.load_verify_locations(cadata=cert_pem)

    with tempfile.TemporaryDirectory(prefix="vtb-srv-mtls-") as tmpdir:
        cfile = Path(tmpdir) / "cert.pem"
        kfile = Path(tmpdir) / "key.pem"
        cfile.write_text(cert_pem, encoding="utf-8")
        kfile.write_text(key_pem, encoding="utf-8")
        server_ctx.load_cert_chain(str(cfile), str(kfile))

    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.bind(("127.0.0.1", 0))
    server_sock.listen(4)
    port = server_sock.getsockname()[1]
    seen_tokens: list[str] = []

    def _serve_mtls(is_alloydb: bool) -> None:
        raw_conn, _ = server_sock.accept()
        tls_conn = server_ctx.wrap_socket(raw_conn, server_side=True)
        try:
            if is_alloydb:
                header = tls_conn.recv(4)
                body_len = int.from_bytes(header, "big")
                frame = header + tls_conn.recv(body_len)
                seen_tokens.append(SyncAlloyDBDialer.decode_metadata_exchange(frame)["oauth2_token"])
                tls_conn.sendall(SyncAlloyDBDialer.encode_metadata_exchange_response(1, ""))
            else:
                tls_conn.sendall(b"MTLS_OK")
        finally:
            tls_conn.close()

    try:
        csql_dialer = SyncCloudSQLDialer(CloudSQLConfig(instance_connection_name="p:r:i", port=port))
        csql_dialer.refresh_certificate(
            public_key_pem="PUB",
            private_key_pem=key_pem,
            access_token="tok",
            http_transport=lambda _u, _p, _h: encode_json_bytes(
                {"ephemeralCert": {"cert": cert_pem}, "serverCaCert": {"cert": cert_pem}, "ipAddress": "127.0.0.1"}
            ),
        )
        t1 = threading.Thread(target=_serve_mtls, args=(False,), daemon=True)
        t1.start()
        sock = csql_dialer.connect("127.0.0.1")
        assert sock.recv(7) == b"MTLS_OK"
        sock.close()
        t1.join(timeout=2.0)

        class _TokenCache:
            def get_token(self) -> str:
                return "resolved-callable-token"

        adb_dialer = SyncAlloyDBDialer(
            AlloyDBConfig(instance_uri="projects/p/locations/r/clusters/c/instances/i", port=port),
            token_cache=_TokenCache(),
        )
        adb_dialer.refresh_client_cert(
            public_key_pem="PUB",
            private_key_pem=key_pem,
            http_transport=lambda _u, _p, _h: encode_json_bytes({"clientCert": cert_pem, "caCert": cert_pem}),
        )
        t2 = threading.Thread(target=_serve_mtls, args=(True,), daemon=True)
        t2.start()
        adb_sock = adb_dialer("127.0.0.1")
        adb_sock.close()
        t2.join(timeout=2.0)
        assert seen_tokens == ["resolved-callable-token"]
    finally:
        server_sock.close()


async def test_cloud_dialers_async_connect_uses_cached_cert_bundle() -> None:
    """Async CloudSQL/AlloyDB connect uses cached mTLS cert bundles when ssl_context is omitted."""
    cert_pem, key_pem = _generate_test_tls_credentials()
    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    server_ctx.verify_mode = ssl.CERT_REQUIRED
    server_ctx.load_verify_locations(cadata=cert_pem)

    with tempfile.TemporaryDirectory(prefix="vtb-asrv-mtls-") as tmpdir:
        cfile = Path(tmpdir) / "cert.pem"
        kfile = Path(tmpdir) / "key.pem"
        cfile.write_text(cert_pem, encoding="utf-8")
        kfile.write_text(key_pem, encoding="utf-8")
        server_ctx.load_cert_chain(str(cfile), str(kfile))

    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.bind(("127.0.0.1", 0))
    server_sock.listen(4)
    port = server_sock.getsockname()[1]

    def _serve_once(is_alloydb: bool) -> None:
        raw_conn, _ = server_sock.accept()
        tls_conn = server_ctx.wrap_socket(raw_conn, server_side=True)
        try:
            if is_alloydb:
                header = tls_conn.recv(4)
                body_len = int.from_bytes(header, "big")
                _ = tls_conn.recv(body_len)
                tls_conn.sendall(SyncAlloyDBDialer.encode_metadata_exchange_response(1, ""))
            else:
                tls_conn.sendall(b"ASYNC_MTLS")
            _await_tls_peer_close(tls_conn)
        finally:
            tls_conn.close()

    try:
        csql_async = AsyncCloudSQLDialer(CloudSQLConfig(instance_connection_name="p:r:i", port=port))
        await csql_async.refresh_certificate(
            public_key_pem="PUB",
            private_key_pem=key_pem,
            access_token="tok",
            http_transport=lambda _u, _p, _h: encode_json_bytes(
                {"ephemeralCert": {"cert": cert_pem}, "serverCaCert": {"cert": cert_pem}, "ipAddress": "127.0.0.1"}
            ),
        )
        t1 = threading.Thread(target=_serve_once, args=(False,), daemon=True)
        t1.start()
        reader, writer = await csql_async.connect("127.0.0.1")
        assert await reader.readexactly(10) == b"ASYNC_MTLS"
        writer.close()
        await writer.wait_closed()
        t1.join(timeout=2.0)

        adb_async = AsyncAlloyDBDialer(
            AlloyDBConfig(instance_uri="projects/p/locations/r/clusters/c/instances/i", port=port),
        )
        await adb_async.refresh_client_cert(
            public_key_pem="PUB",
            private_key_pem=key_pem,
            access_token="tok",
            http_transport=lambda _u, _p, _h: encode_json_bytes({"clientCert": cert_pem, "caCert": cert_pem}),
        )
        t2 = threading.Thread(target=_serve_once, args=(True,), daemon=True)
        t2.start()
        adb_reader, adb_writer = await adb_async.connect("127.0.0.1", oauth2_token="tok")
        assert adb_reader is not None
        adb_writer.close()
        await adb_writer.wait_closed()
        t2.join(timeout=2.0)
    finally:
        server_sock.close()


def test_cloudsql_and_alloydb_dialers_and_ephemeral_keys() -> None:
    """Verify Cloud SQL and AlloyDB dialer URI parsing, MetadataExchange protobuf encoding, and native key generation."""
    csql_cfg = CloudSQLConfig(
        instance_connection_name="my-proj:us-central1:my-inst",
        enable_iam_auth=True,
    )
    csql_dialer = SyncCloudSQLDialer(csql_cfg)
    assert csql_dialer.uri.project == "my-proj"
    assert csql_dialer.uri.region == "us-central1"
    assert csql_dialer.uri.instance == "my-inst"
    cert_pem, priv_pem = csql_dialer.generate_ephemeral_keypair()
    assert "BEGIN CERTIFICATE" in cert_pem
    assert "PRIVATE KEY" in priv_pem

    alloy_cfg = AlloyDBConfig(
        instance_uri="projects/p1/locations/us-east1/clusters/c1/instances/i1",
        enable_iam_auth=True,
    )
    alloy_dialer = SyncAlloyDBDialer(alloy_cfg)
    wire = alloy_dialer.encode_metadata_exchange("Vertebra/1.0", AlloyDBAuthType.IAM, "tok-123")
    total_len = struct.unpack(">I", wire[:4])[0]
    assert total_len == len(wire) - 4
    decoded = alloy_dialer.decode_metadata_exchange(wire)
    assert decoded["user_agent"] == "Vertebra/1.0"
    assert decoded["auth_type"] == AlloyDBAuthType.IAM


def test_cloudsql_and_alloydb_dialers() -> None:
    """Verify Cloud SQL and AlloyDB URI parsing, Admin API endpoints, and metadata exchange framing."""
    csql_uri = CloudSQLInstanceURI.parse("my-proj:us-central1:my-pg")
    assert csql_uri.project == "my-proj"
    assert csql_uri.region == "us-central1"
    assert csql_uri.instance == "my-pg"
    assert csql_uri.expected_server_cn == "my-proj:my-pg"
    assert "generateEphemeralCert" in csql_uri.generate_ephemeral_cert_url()

    csql_dialer = SyncCloudSQLDialer(
        CloudSQLConfig(
            instance_connection_name="my-proj:us-central1:my-pg",
            enable_iam_auth=True,
            refresh_lead_seconds=240,
        )
    )
    assert csql_dialer.needs_refresh() is True
    csql_dialer.cache_iam_token("iam-token-123", expires_in_seconds=3600)
    assert csql_dialer.needs_refresh() is False
    assert csql_dialer.port == 3307
    tls_ctx = csql_dialer.build_tls_context(ca_pem=None)
    assert tls_ctx is not None

    alloy_uri = AlloyDBClusterURI.parse("projects/p1/locations/us-central1/clusters/c1/instances/i1")
    assert alloy_uri.project == "p1"
    assert alloy_uri.instance == "i1"

    frame = SyncAlloyDBDialer.encode_metadata_exchange("vertebra-db/0.1", AlloyDBAuthType.IAM, "oauth-tok")
    assert len(frame) > 4
    assert int.from_bytes(frame[:4], "big") == len(frame) - 4

    alloy_dialer = SyncAlloyDBDialer(
        AlloyDBConfig(instance_uri="projects/p1/locations/us-central1/clusters/c1/instances/i1")
    )
    assert alloy_dialer.port == 5433


async def test_cloudsql_and_alloydb_dialers_unwrap_gcp_token_snapshot(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Sync/Async CloudSQL and AlloyDB dialers unwrap GcpTokenSnapshot access_token and cache it."""
    snapshot = GcpTokenSnapshot(
        access_token="snap-oauth-token-xyz",
        expires_at_unix_ms=int((time.time() + 3600) * 1000),
        generation=1,
    )

    class _SyncFakeTokenCache:
        def get_token(self) -> GcpTokenSnapshot:
            return snapshot

    class _AsyncFakeTokenCache:
        async def get_token(self) -> GcpTokenSnapshot:
            return snapshot

    captured_auth_headers: list[str] = []

    def _fake_csql_http(_url: str, _payload: bytes, headers: dict[str, str]) -> bytes:
        captured_auth_headers.append(headers["Authorization"])
        return b'{"ephemeralCert":{"cert":"CERT"},"serverCaCert":{"cert":"CA"},"ipAddress":"10.0.0.1"}'

    def _fake_alloy_http(_url: str, _payload: bytes, headers: dict[str, str]) -> bytes:
        captured_auth_headers.append(headers["Authorization"])
        return b'{"clientCert":"CERT","caCert":"CA"}'

    csql_cfg = CloudSQLConfig(instance_connection_name="my-proj:us-central1:my-pg")
    sync_csql = SyncCloudSQLDialer(csql_cfg, token_cache=_SyncFakeTokenCache())
    bundle_sync_csql = sync_csql.refresh_certificate(
        public_key_pem="PUB",
        private_key_pem="PRIV",
        http_transport=_fake_csql_http,
    )
    assert bundle_sync_csql.server_ip == "10.0.0.1"
    assert sync_csql._cached_token == "snap-oauth-token-xyz"

    async_csql = AsyncCloudSQLDialer(csql_cfg, token_cache=_AsyncFakeTokenCache())
    bundle_async_csql = await async_csql.refresh_certificate(
        public_key_pem="PUB",
        private_key_pem="PRIV",
        http_transport=_fake_csql_http,
    )
    assert bundle_async_csql.server_ip == "10.0.0.1"
    assert async_csql._cached_token == "snap-oauth-token-xyz"

    alloy_cfg = AlloyDBConfig(instance_uri="projects/p1/locations/us-central1/clusters/c1/instances/i1")
    sync_alloy = SyncAlloyDBDialer(alloy_cfg, token_cache=_SyncFakeTokenCache())
    bundle_sync_alloy = sync_alloy.refresh_client_cert(
        public_key_pem="PUB",
        private_key_pem="PRIV",
        http_transport=_fake_alloy_http,
    )
    assert bundle_sync_alloy.client_cert_pem == "CERT"
    assert sync_alloy._cached_token == "snap-oauth-token-xyz"

    async_alloy = AsyncAlloyDBDialer(alloy_cfg, token_cache=_AsyncFakeTokenCache())
    bundle_async_alloy = await async_alloy.refresh_client_cert(
        public_key_pem="PUB",
        private_key_pem="PRIV",
        http_transport=_fake_alloy_http,
    )
    assert bundle_async_alloy.client_cert_pem == "CERT"
    assert async_alloy._cached_token == "snap-oauth-token-xyz"

    assert captured_auth_headers == [
        "Bearer snap-oauth-token-xyz",
        "Bearer snap-oauth-token-xyz",
        "Bearer snap-oauth-token-xyz",
        "Bearer snap-oauth-token-xyz",
    ]

    sent_frames: list[bytes] = []

    class _FakeTlsSock:
        def sendall(self, data: bytes) -> None:
            sent_frames.append(data)

        def recv(self, n: int) -> bytes:
            resp = SyncAlloyDBDialer.encode_metadata_exchange_response(1)
            return resp[:4] if n == 4 else resp[4:]

        def close(self) -> None:
            pass

    class _FakeSslCtx:
        def wrap_socket(self, _sock: object) -> _FakeTlsSock:
            return _FakeTlsSock()

    monkeypatch.setattr("socket.create_connection", lambda *_a, **_kw: _FakeTlsSock())
    sync_alloy_connect = SyncAlloyDBDialer(alloy_cfg, token_cache=_SyncFakeTokenCache())
    sync_alloy_connect.connect("127.0.0.1", ssl_context=cast("Any", _FakeSslCtx()))
    assert sync_alloy_connect._cached_token == "snap-oauth-token-xyz"
    assert SyncAlloyDBDialer.decode_metadata_exchange(sent_frames[-1])["oauth2_token"] == "snap-oauth-token-xyz"

    async def _fake_open_connection(*_a: object, **_kw: object) -> tuple[FakeReader, FakeWriter]:
        return FakeReader(), FakeWriter(written=sent_frames)

    monkeypatch.setattr("asyncio.open_connection", _fake_open_connection)
    async_alloy_connect = AsyncAlloyDBDialer(alloy_cfg, token_cache=_AsyncFakeTokenCache())
    await async_alloy_connect.connect("127.0.0.1", ssl_context=cast("Any", _FakeSslCtx()))
    assert async_alloy_connect._cached_token == "snap-oauth-token-xyz"
    assert AsyncAlloyDBDialer.decode_metadata_exchange(sent_frames[-1])["oauth2_token"] == "snap-oauth-token-xyz"


@pytest.mark.parametrize(
    ("sync_cls", "async_cls"),
    [
        (SyncCloudSQLDialer, AsyncCloudSQLDialer),
        (SyncAlloyDBDialer, AsyncAlloyDBDialer),
    ],
)
def test_gcp_sync_and_async_dialer_connect_signature_parity(sync_cls: type[Any], async_cls: type[Any]) -> None:
    """Verify AsyncCloudSQLDialer.connect and AsyncAlloyDBDialer.connect match sync connect parameters and defaults."""
    sync_params = inspect.signature(sync_cls.connect).parameters
    async_params = inspect.signature(async_cls.connect).parameters
    assert list(sync_params) == list(async_params)
    for name, sync_param in sync_params.items():
        async_param = async_params[name]
        assert async_param.kind == sync_param.kind
        assert async_param.default == sync_param.default
    assert async_params["timeout"].default == 10.0


@pytest.mark.parametrize(
    ("dialer_kind", "hang_phase"),
    [
        ("cloudsql", "open_connection"),
        ("alloydb", "open_connection"),
        ("alloydb", "metadata_exchange"),
    ],
)
async def test_async_gcp_dialers_enforce_connect_timeout(
    monkeypatch: pytest.MonkeyPatch,
    dialer_kind: str,
    hang_phase: str,
) -> None:
    """Verify AsyncCloudSQLDialer and AsyncAlloyDBDialer enforce `timeout` on connection and handshake I/O."""
    cert_pem, key_pem = _generate_test_tls_credentials()
    writer_ref: list[FakeWriter] = []

    class _HangingReader:
        async def readexactly(self, _n: int) -> bytes:
            await asyncio.sleep(5.0)
            return b""

    async def _hanging_open_connection(*_args: Any, **_kwargs: Any) -> tuple[Any, FakeWriter]:
        if hang_phase == "open_connection":
            await asyncio.sleep(5.0)
        writer = FakeWriter()
        writer_ref.append(writer)
        return _HangingReader(), writer

    monkeypatch.setattr("asyncio.open_connection", _hanging_open_connection)

    if dialer_kind == "cloudsql":
        dialer: AsyncCloudSQLDialer | AsyncAlloyDBDialer = AsyncCloudSQLDialer(
            CloudSQLConfig(
                instance_connection_name="my-proj:us-central1:my-pg",
                connector_retry_count=0,
            )
        )
        dialer._cached_cert_bundle = EphemeralCertBundle(
            ca_cert_pem=cert_pem,
            client_cert_pem=cert_pem,
            private_key_pem=key_pem,
        )
    else:
        dialer = AsyncAlloyDBDialer(
            AlloyDBConfig(
                instance_uri="projects/p1/locations/us-central1/clusters/c1/instances/i1",
                connector_retry_count=0,
            )
        )
        dialer._cached_cert_bundle = EphemeralCertBundle(
            ca_cert_pem=cert_pem,
            client_cert_pem=cert_pem,
            private_key_pem=key_pem,
        )

    started = time.monotonic()
    with pytest.raises(TimeoutError):
        if isinstance(dialer, AsyncCloudSQLDialer):
            await dialer.connect("127.0.0.1", timeout=0.05)
        else:
            await dialer.connect("127.0.0.1", oauth2_token="test-token-placeholder", timeout=0.05)
    elapsed = time.monotonic() - started
    assert elapsed < 1.0
    if hang_phase == "metadata_exchange":
        assert len(writer_ref) == 1
        assert writer_ref[0].close_calls == 1


def test_gcp_dialers_cache_ssl_context_until_refresh_or_close(monkeypatch: pytest.MonkeyPatch) -> None:
    """Repeated _resolve_ssl_context calls reuse cached SSLContext without extra TemporaryDirectory writes."""
    cert_pem, key_pem = _generate_test_tls_credentials()
    tempdir_calls = 0
    real_tempdir = tempfile.TemporaryDirectory

    def _counting_tempdir(*args: Any, **kwargs: Any) -> Any:
        nonlocal tempdir_calls
        tempdir_calls += 1
        return real_tempdir(*args, **kwargs)

    monkeypatch.setattr(tempfile, "TemporaryDirectory", _counting_tempdir)

    dialer = SyncCloudSQLDialer(CloudSQLConfig(instance_connection_name="my-proj:us-central1:my-pg"))
    dialer.refresh_certificate(
        public_key_pem="PUB",
        private_key_pem=key_pem,
        access_token="tok",
        http_transport=lambda _u, _p, _h: encode_json_bytes(
            {"ephemeralCert": {"cert": cert_pem}, "serverCaCert": {"cert": cert_pem}, "ipAddress": "127.0.0.1"}
        ),
    )

    ctx1 = dialer._resolve_ssl_context(None)
    ctx2 = dialer._resolve_ssl_context(None)
    assert ctx1 is ctx2
    assert tempdir_calls == 1

    dialer.refresh_certificate(
        public_key_pem="PUB",
        private_key_pem=key_pem,
        access_token="tok",
        http_transport=lambda _u, _p, _h: encode_json_bytes(
            {"ephemeralCert": {"cert": cert_pem}, "serverCaCert": {"cert": cert_pem}, "ipAddress": "127.0.0.1"}
        ),
    )
    ctx3 = dialer._resolve_ssl_context(None)
    assert ctx3 is not ctx1
    assert tempdir_calls == 2

    dialer.close()
    assert dialer._cached_ssl_context is None
    assert dialer._cached_ssl_bundle is None
    ctx4 = dialer._resolve_ssl_context(None)
    assert ctx4 is not ctx3
    assert tempdir_calls == 2


def test_sync_alloydb_connect_reassembles_fragmented_header_and_rejects_oversized_body(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SyncAlloyDBDialer reassembles 1-byte header chunks and rejects >1 MiB body_len before reading."""
    response_frame = SyncAlloyDBDialer.encode_metadata_exchange_response(1, "")
    fragmented_chunks = [bytes([b]) for b in response_frame]

    class _FakeTLSSocket:
        def __init__(self, chunks: list[bytes]) -> None:
            self._chunks = list(chunks)
            self.recv_calls = 0

        def sendall(self, _data: bytes) -> None:
            return None

        def recv(self, _n: int) -> bytes:
            self.recv_calls += 1
            if not self._chunks:
                return b""
            return self._chunks.pop(0)

    class _FakeRawSocket:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

    class _FakeSSLContext:
        def __init__(self, tls_sock: _FakeTLSSocket) -> None:
            self._tls_sock = tls_sock

        def wrap_socket(self, _raw: Any, **_kwargs: Any) -> Any:
            return self._tls_sock

    dialer = SyncAlloyDBDialer(
        AlloyDBConfig(
            instance_uri="projects/p1/locations/us-central1/clusters/c1/instances/i1",
            connector_retry_count=0,
        )
    )

    tls_ok = _FakeTLSSocket(fragmented_chunks)
    monkeypatch.setattr(socket, "create_connection", lambda *_a, **_kw: _FakeRawSocket())
    fake_ctx_ok: Any = _FakeSSLContext(tls_ok)
    connected: Any = dialer.connect("127.0.0.1", oauth2_token="tok", ssl_context=fake_ctx_ok)
    assert connected is tls_ok
    assert tls_ok.recv_calls == len(response_frame)

    oversized_header = struct.pack(">I", (1024 * 1024) + 1)
    tls_dos = _FakeTLSSocket([oversized_header, b"should-never-be-read"])
    raw_dos = _FakeRawSocket()
    monkeypatch.setattr(socket, "create_connection", lambda *_a, **_kw: raw_dos)
    fake_ctx_dos: Any = _FakeSSLContext(tls_dos)
    with pytest.raises(ValueError, match="exceeds"):
        dialer.connect("127.0.0.1", oauth2_token="tok", ssl_context=fake_ctx_dos)
    assert tls_dos.recv_calls == 1
    assert raw_dos.closed is True


async def test_async_alloydb_connect_rejects_oversized_body_len(monkeypatch: pytest.MonkeyPatch) -> None:
    """AsyncAlloyDBDialer rejects >1 MiB MetadataExchangeResponse body_len before reading body."""
    oversized_header = struct.pack(">I", (1024 * 1024) + 1)
    read_sizes: list[int] = []

    class _OversizedReader:
        async def readexactly(self, n: int) -> bytes:
            read_sizes.append(n)
            if n == 4:
                return oversized_header
            raise AssertionError("body read should not be attempted")

    writer = FakeWriter()

    async def _fake_open_connection(*_args: Any, **_kwargs: Any) -> tuple[Any, FakeWriter]:
        return _OversizedReader(), writer

    monkeypatch.setattr("asyncio.open_connection", _fake_open_connection)
    dialer = AsyncAlloyDBDialer(
        AlloyDBConfig(
            instance_uri="projects/p1/locations/us-central1/clusters/c1/instances/i1",
            connector_retry_count=0,
        )
    )
    with pytest.raises(ValueError, match="exceeds"):
        await dialer.connect("127.0.0.1", oauth2_token="tok")
    assert read_sizes == [4]
    assert writer.close_calls == 1


def test_post_urllib_rejects_redirects_and_oversized_responses() -> None:
    """_BaseGCPDialer._post_urllib refuses 302 redirects without forwarding Bearer tokens and caps response size."""
    from http.server import BaseHTTPRequestHandler, HTTPServer

    from vertebra.db.cloud._common import _BaseGCPDialer, _CredentialResponseRejectedError

    redirect_target_hits = 0

    class _Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            nonlocal redirect_target_hits
            self.rfile.read(int(self.headers.get("Content-Length", "0")))
            if self.path == "/redirect":
                self.send_response(302)
                self.send_header("Location", f"http://127.0.0.1:{port}/stolen")
                self.end_headers()
                return
            if self.path == "/stolen":
                redirect_target_hits += 1
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"leaked")
                return
            if self.path == "/oversized":
                payload = b"x" * ((1024 * 1024) + 32)
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return
            self.send_response(404)
            self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:
            return None

    server = HTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_port
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with pytest.raises(_CredentialResponseRejectedError, match="redirect"):
            _BaseGCPDialer._post_urllib(
                f"http://127.0.0.1:{port}/redirect",
                b"{}",
                {"Authorization": "Bearer secret-token"},
            )
        assert redirect_target_hits == 0

        with pytest.raises(_CredentialResponseRejectedError, match="exceeds"):
            _BaseGCPDialer._post_urllib(
                f"http://127.0.0.1:{port}/oversized",
                b"{}",
                {"Authorization": "Bearer secret-token"},
            )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)


def test_async_gcp_dialers_work_across_distinct_event_loops() -> None:
    """AsyncAlloyDBDialer and AsyncCloudSQLDialer constructed outside a loop refresh cleanly across distinct loops."""
    cert_pem, key_pem = _generate_test_tls_credentials()
    csql_dialer = AsyncCloudSQLDialer(CloudSQLConfig(instance_connection_name="my-proj:us-central1:my-pg"))
    adb_dialer = AsyncAlloyDBDialer(
        AlloyDBConfig(instance_uri="projects/p1/locations/us-central1/clusters/c1/instances/i1")
    )

    async def _run_once() -> None:
        b1 = await csql_dialer.refresh_certificate(
            public_key_pem="PUB",
            private_key_pem=key_pem,
            access_token="tok",
            http_transport=lambda _u, _p, _h: encode_json_bytes(
                {"ephemeralCert": {"cert": cert_pem}, "serverCaCert": {"cert": cert_pem}, "ipAddress": "127.0.0.1"}
            ),
        )
        assert b1.client_cert_pem == cert_pem
        b2 = await adb_dialer.refresh_client_cert(
            public_key_pem="PUB",
            private_key_pem=key_pem,
            access_token="tok",
            http_transport=lambda _u, _p, _h: encode_json_bytes({"clientCert": cert_pem, "caCert": cert_pem}),
        )
        assert b2.client_cert_pem == cert_pem

    asyncio.run(_run_once())
    asyncio.run(_run_once())
