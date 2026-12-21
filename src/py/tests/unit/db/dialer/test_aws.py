"""Unit tests for AWS RDS, Aurora DSQL, and cross-cloud TLS dialers."""

import contextlib
import inspect
import shlex
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest

import vertebra.db.cloud as dialer_pkg
import vertebra.db.cloud.aws as aws_mod
from vertebra._vertebra import (
    AWSAuroraDSQLDialer,
    AWSRDSDialer,
    AzureEntraDialer,
    aws_rds_root_ca_pem,
)
from vertebra.db.cloud import (
    AsyncAWSAuroraDSQLDialer,
    AsyncAWSRDSDialer,
    AsyncAzureEntraDialer,
    AWSAuroraDSQLIAMTokenProvider,
    AWSRDSIAMTokenProvider,
    SyncAWSAuroraDSQLDialer,
    SyncAWSRDSDialer,
    SyncAzureEntraDialer,
)
from vertebra.db.cloud.aws import _sign_sigv4_presigned_token
from vertebra.typing import ImproperConfigurationError


@pytest.mark.parametrize(
    (
        "endpoint_host",
        "port",
        "region",
        "username",
        "expected_host",
        "expected_port",
        "expected_region",
        "expected_id",
        "expected_cluster",
        "expected_proxy",
    ),
    [
        (
            "mydb.c9akciq32.us-east-1.rds.amazonaws.com",
            None,
            None,
            "iam_user",
            "mydb.c9akciq32.us-east-1.rds.amazonaws.com",
            5432,
            "us-east-1",
            "mydb",
            False,
            False,
        ),
        (
            "orders.cluster-abc123xyz.eu-west-1.rds.amazonaws.com",
            3306,
            None,
            "aurora_writer",
            "orders.cluster-abc123xyz.eu-west-1.rds.amazonaws.com",
            3306,
            "eu-west-1",
            "orders",
            True,
            False,
        ),
        (
            "orders.cluster-ro-abc123xyz.cn-north-1.rds.amazonaws.com.cn",
            None,
            None,
            "aurora_reader",
            "orders.cluster-ro-abc123xyz.cn-north-1.rds.amazonaws.com.cn",
            5432,
            "cn-north-1",
            "orders",
            True,
            False,
        ),
        (
            "app-proxy.proxy-xyz789.ap-northeast-1.rds.amazonaws.com:5432",
            None,
            None,
            "proxy_user",
            "app-proxy.proxy-xyz789.ap-northeast-1.rds.amazonaws.com",
            5432,
            "ap-northeast-1",
            "app-proxy",
            False,
            True,
        ),
        (
            "ro-ep.endpoint.proxy-xyz789.us-gov-west-1.rds.amazonaws.com",
            None,
            None,
            "gov_user",
            "ro-ep.endpoint.proxy-xyz789.us-gov-west-1.rds.amazonaws.com",
            5432,
            "us-gov-west-1",
            "ro-ep",
            False,
            True,
        ),
        (
            "db.internal.corp",
            15432,
            "us-west-2",
            "explicit_user",
            "db.internal.corp",
            15432,
            "us-west-2",
            None,
            False,
            False,
        ),
    ],
)
def test_native_aws_rds_dialer_endpoint_parsing(
    endpoint_host: str,
    port: int | None,
    region: str | None,
    username: str,
    expected_host: str,
    expected_port: int,
    expected_region: str,
    expected_id: str | None,
    expected_cluster: bool,
    expected_proxy: bool,
) -> None:
    """Verify AWSRDSDialer parses RDS, Aurora, RDS Proxy, China, GovCloud, and explicit endpoints."""
    dialer = AWSRDSDialer(endpoint_host, port=port, region=region, username=username)
    assert dialer.endpoint_host == expected_host
    assert dialer.port == expected_port
    assert dialer.server_port == expected_port
    assert dialer.region == expected_region
    assert dialer.username == username
    assert dialer.identifier == expected_id
    assert dialer.is_cluster_endpoint is expected_cluster
    assert dialer.is_proxy_endpoint is expected_proxy
    assert dialer.ca_pem == aws_rds_root_ca_pem()


@pytest.mark.parametrize(
    (
        "endpoint_host",
        "port",
        "region",
        "admin",
        "expected_host",
        "expected_port",
        "expected_region",
        "expected_cluster",
        "expected_action",
    ),
    [
        (
            "abc123def456.dsql.us-east-1.on.aws",
            None,
            None,
            False,
            "abc123def456.dsql.us-east-1.on.aws",
            5432,
            "us-east-1",
            "abc123def456",
            "DbConnect",
        ),
        (
            "abc123def456.dsql-fnh4.us-west-2.on.aws",
            None,
            None,
            True,
            "abc123def456.dsql-fnh4.us-west-2.on.aws",
            5432,
            "us-west-2",
            "abc123def456",
            "DbConnectAdmin",
        ),
        (
            "127.0.0.1",
            15432,
            "eu-central-1",
            True,
            "127.0.0.1",
            15432,
            "eu-central-1",
            None,
            "DbConnectAdmin",
        ),
    ],
)
def test_native_aws_aurora_dsql_dialer_endpoint_parsing(
    endpoint_host: str,
    port: int | None,
    region: str | None,
    admin: bool,
    expected_host: str,
    expected_port: int,
    expected_region: str,
    expected_cluster: str | None,
    expected_action: str,
) -> None:
    """Verify AWSAuroraDSQLDialer parses DSQL cluster endpoints, default port 5432, and admin actions."""
    dialer = AWSAuroraDSQLDialer(endpoint_host, port=port, region=region, admin=admin)
    assert dialer.endpoint_host == expected_host
    assert dialer.hostname == expected_host
    assert dialer.port == expected_port
    assert dialer.server_port == expected_port
    assert dialer.region == expected_region
    assert dialer.cluster_id == expected_cluster
    assert dialer.admin is admin
    assert dialer.action == expected_action


@pytest.mark.parametrize(
    ("factory", "kwargs"),
    [
        (AWSRDSDialer, {"endpoint_host": "https://mydb.c1.us-east-1.rds.amazonaws.com"}),
        (AWSRDSDialer, {"endpoint_host": "postgres://mydb.c1.us-east-1.rds.amazonaws.com"}),
        (AWSRDSDialer, {"endpoint_host": " mydb.c1.us-east-1.rds.amazonaws.com"}),
        (AWSRDSDialer, {"endpoint_host": "my db.c1.us-east-1.rds.amazonaws.com"}),
        (AWSRDSDialer, {"endpoint_host": "mydb.c1.us-east-1.rds.amazonaws.com", "port": 0}),
        (AWSRDSDialer, {"endpoint_host": "mydb.c1.us-east-1.rds.amazonaws.com", "port": -1}),
        (AWSRDSDialer, {"endpoint_host": "mydb.c1.us-east-1.rds.amazonaws.com", "port": 70000}),
        (AWSRDSDialer, {"endpoint_host": "mydb.c1.us-east-1.rds.amazonaws.com:0"}),
        (AWSRDSDialer, {"endpoint_host": "mydb.us-east-1.rds.amazonaws.com"}),
        (AWSRDSDialer, {"endpoint_host": "custom.internal.corp"}),
        (AWSRDSDialer, {"endpoint_host": "mydb.c1.us-east-1.rds.amazonaws.com", "username": "   "}),
        (AWSAuroraDSQLDialer, {"endpoint_host": "https://abc123.dsql.us-east-1.on.aws"}),
        (AWSAuroraDSQLDialer, {"endpoint_host": " abc123.dsql.us-east-1.on.aws"}),
        (AWSAuroraDSQLDialer, {"endpoint_host": "abc123.dsql.us-east-1.on.aws", "port": 0}),
        (AWSAuroraDSQLDialer, {"endpoint_host": "abc123.s3.us-east-1.on.aws"}),
        (AWSAuroraDSQLDialer, {"endpoint_host": "dsql.us-east-1.on.aws"}),
        (AWSAuroraDSQLDialer, {"endpoint_host": "custom.internal.corp"}),
        (AzureEntraDialer, {"endpoint_host": "https://pg.postgres.database.azure.com"}),
        (AzureEntraDialer, {"endpoint_host": "pg.postgres.database.azure.com "}),
        (AzureEntraDialer, {"endpoint_host": "pg.postgres.database.azure.com", "port": 0}),
        (AzureEntraDialer, {"endpoint_host": "postgres.database.azure.com"}),
        (AzureEntraDialer, {"endpoint_host": "database.windows.net"}),
        (AzureEntraDialer, {"endpoint_host": "pg.postgres.database.azure.com", "engine": "mssql"}),
        (AzureEntraDialer, {"endpoint_host": "127.0.0.1", "engine": "oracle"}),
        (AzureEntraDialer, {"endpoint_host": "custom.internal.corp"}),
    ],
)
def test_native_aws_and_azure_dialer_invalid_endpoints_raise_value_error(
    factory: Any,
    kwargs: dict[str, Any],
) -> None:
    """Verify schemes, whitespace, port 0, and malformed hostnames raise ValueError."""
    with pytest.raises(ValueError):
        factory(**kwargs)


@pytest.mark.parametrize(
    ("endpoint_host", "port", "region", "username", "session_token", "ttl_seconds", "now_ts"),
    [
        (
            "mydb.c9akciq32.us-east-1.rds.amazonaws.com",
            5432,
            None,
            "iam_app_user",
            None,
            900,
            1_700_000_000.0,
        ),
        (
            "orders.cluster-abc123.cn-north-1.rds.amazonaws.com.cn",
            3306,
            None,
            "iam.reader+role",
            "test-token-placeholder/with+special=chars==",
            600,
            1_715_123_456.0,
        ),
        (
            "127.0.0.1",
            15432,
            "us-gov-west-1",
            "gov_db_user",
            "test-token-placeholder",
            300,
            1_725_000_001.0,
        ),
    ],
)
def test_native_aws_rds_sigv4_vectors_match_python_identically(
    endpoint_host: str,
    port: int,
    region: str | None,
    username: str,
    session_token: str | None,
    ttl_seconds: int,
    now_ts: float,
) -> None:
    """Verify Rust AWSRDSDialer.sign_iam_token matches Python SigV4 vectors byte-for-byte."""
    dialer = AWSRDSDialer(endpoint_host, port=port, region=region, username=username)
    rust_token = dialer.sign_iam_token(
        access_key_id="test-access-key-placeholder",
        secret_access_key="test-secret-key-placeholder",
        session_token=session_token,
        ttl_seconds=ttl_seconds,
        now_ts=now_ts,
    )
    py_token = _sign_sigv4_presigned_token(
        host_header=f"{dialer.endpoint_host}:{dialer.port}",
        region=dialer.region,
        service="rds-db",
        action="connect",
        ttl_seconds=ttl_seconds,
        now_ts=now_ts,
        access_key_id="test-access-key-placeholder",
        secret_access_key="test-secret-key-placeholder",
        session_token=session_token,
        db_user=username,
    )
    provider = AWSRDSIAMTokenProvider(
        endpoint_host=dialer.endpoint_host,
        port=dialer.port,
        region=dialer.region,
        username=username,
        access_key_id="test-access-key-placeholder",
        secret_access_key="test-secret-key-placeholder",
        session_token=session_token,
        token_ttl_seconds=ttl_seconds,
        refresh_margin_seconds=10.0,
        clock=lambda: now_ts,
    )
    assert rust_token == py_token
    assert rust_token == provider.resolve_sync()


@pytest.mark.parametrize(
    ("endpoint_host", "admin", "session_token", "ttl_seconds", "now_ts"),
    [
        (
            "abc123def456.dsql.us-east-1.on.aws",
            False,
            None,
            900,
            1_700_000_000.0,
        ),
        (
            "abc123def456.dsql-fnh4.us-west-2.on.aws",
            True,
            "test-token-placeholder/sts+session==",
            3600,
            1_715_123_456.0,
        ),
    ],
)
def test_native_aws_aurora_dsql_sigv4_vectors_match_python_identically(
    endpoint_host: str,
    admin: bool,
    session_token: str | None,
    ttl_seconds: int,
    now_ts: float,
) -> None:
    """Verify Rust AWSAuroraDSQLDialer.sign_iam_token omits DBUser and matches Python SigV4 vectors."""
    dialer = AWSAuroraDSQLDialer(endpoint_host, admin=admin)
    rust_token = dialer.sign_iam_token(
        access_key_id="test-access-key-placeholder",
        secret_access_key="test-secret-key-placeholder",
        session_token=session_token,
        ttl_seconds=ttl_seconds,
        now_ts=now_ts,
    )
    py_token = _sign_sigv4_presigned_token(
        host_header=dialer.hostname,
        region=dialer.region,
        service="dsql",
        action="DbConnectAdmin" if admin else "DbConnect",
        ttl_seconds=ttl_seconds,
        now_ts=now_ts,
        access_key_id="test-access-key-placeholder",
        secret_access_key="test-secret-key-placeholder",
        session_token=session_token,
    )
    assert "DBUser=" not in rust_token
    assert rust_token == py_token
    if ttl_seconds <= 900:
        provider = AWSAuroraDSQLIAMTokenProvider(
            hostname=dialer.hostname,
            region=dialer.region,
            admin=admin,
            access_key_id="test-access-key-placeholder",
            secret_access_key="test-secret-key-placeholder",
            session_token=session_token,
            token_ttl_seconds=ttl_seconds,
            refresh_margin_seconds=10.0,
            clock=lambda: now_ts,
        )
        assert rust_token == provider.resolve_sync()


def _generate_san_tls_credentials(dns_name: str) -> tuple[str, str]:
    """Generate a self-signed X.509 certificate and private key with a DNS SubjectAltName."""
    with tempfile.TemporaryDirectory(prefix="vtb-san-tls-") as tmpdir:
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
            f"/CN={dns_name}",
            "-addext",
            f"subjectAltName=DNS:{dns_name}",
        ]
        subprocess.run(cmd, check=True, capture_output=True, timeout=30)
        return cert_path.read_text(encoding="utf-8"), key_path.read_text(encoding="utf-8")


def _build_tls13_server_context(cert_pem: str, key_pem: str) -> ssl.SSLContext:
    """Create a server SSLContext restricted to TLS 1.3 for loopback handshake tests."""
    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    with tempfile.TemporaryDirectory(prefix="vtb-srv-san-") as tmpdir:
        cert_file = Path(tmpdir) / "cert.pem"
        key_file = Path(tmpdir) / "key.pem"
        cert_file.write_text(cert_pem, encoding="utf-8")
        key_file.write_text(key_pem, encoding="utf-8")
        server_ctx.load_cert_chain(str(cert_file), str(key_file))
    return server_ctx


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


def _serve_single_tls_greeting(server_sock: socket.socket, server_ctx: ssl.SSLContext, greeting: bytes) -> None:
    """Accept one TCP connection, complete or absorb a TLS 1.3 handshake, and write a greeting."""
    raw_conn, _ = server_sock.accept()
    try:
        with server_ctx.wrap_socket(raw_conn, server_side=True) as tls_conn:
            tls_conn.sendall(greeting)
            _await_tls_peer_close(tls_conn)
    except OSError:
        raw_conn.close()


def _make_cloud_dialer_pair(
    kind: str,
    *,
    endpoint_host: str,
    port: int,
    ca_pem: str | None,
    clock: Any = None,
) -> tuple[Any, Any]:
    """Build matching sync and async AWS or Azure dialers for parameterized handshake and token tests."""
    now_fn = clock or (lambda: 1_794_873_600.0)
    if kind == "aws_rds":
        common_rds: dict[str, Any] = {
            "port": port,
            "username": "iam_app_user",
            "ca_pem": ca_pem,
            "access_key_id": "test-access-key-placeholder",
            "secret_access_key": "test-secret-key-placeholder",
            "session_token": "test-token-placeholder",
            "token_ttl_seconds": 900,
            "refresh_margin_seconds": 60.0,
            "clock": now_fn,
        }
        return SyncAWSRDSDialer(endpoint_host, **common_rds), AsyncAWSRDSDialer(endpoint_host, **common_rds)
    if kind == "aws_dsql":
        common_dsql: dict[str, Any] = {
            "port": port,
            "admin": True,
            "ca_pem": ca_pem,
            "access_key_id": "test-access-key-placeholder",
            "secret_access_key": "test-secret-key-placeholder",
            "session_token": "test-token-placeholder",
            "token_ttl_seconds": 900,
            "refresh_margin_seconds": 60.0,
            "clock": now_fn,
        }
        return (
            SyncAWSAuroraDSQLDialer(endpoint_host, **common_dsql),
            AsyncAWSAuroraDSQLDialer(endpoint_host, **common_dsql),
        )
    seq = [0]

    def _entra_fetcher(scope: str) -> dict[str, Any]:
        seq[0] += 1
        return {
            "access_token": f"test-token-placeholder-{seq[0]}:{scope}",
            "expires_in": 900,
        }

    common_azure: dict[str, Any] = {
        "port": port,
        "username": "entra_user",
        "ca_pem": ca_pem,
        "refresh_margin_seconds": 120.0,
        "clock": now_fn,
        "fetcher": _entra_fetcher,
    }
    return SyncAzureEntraDialer(endpoint_host, **common_azure), AsyncAzureEntraDialer(endpoint_host, **common_azure)


@pytest.mark.parametrize(
    ("dialer_kind", "endpoint_host", "mismatch_host"),
    [
        (
            "aws_rds",
            "orders.cluster-c9akciq32.us-east-1.rds.amazonaws.com",
            "other.cluster-c9akciq32.us-east-1.rds.amazonaws.com",
        ),
        (
            "aws_dsql",
            "abc123def456.dsql.us-east-1.on.aws",
            "xyz987uvw654.dsql.us-east-1.on.aws",
        ),
        (
            "azure_entra",
            "contoso-pg.postgres.database.azure.com",
            "other-pg.postgres.database.azure.com",
        ),
    ],
)
async def test_aws_and_azure_dialers_tls13_verify_full_untrusted_and_hostname_mismatch(
    dialer_kind: str,
    endpoint_host: str,
    mismatch_host: str,
) -> None:
    """Verify TLS 1.3 handshake, untrusted CA rejection, and hostname mismatch failure across all six dialers."""
    cert_pem, key_pem = _generate_san_tls_credentials(endpoint_host)
    untrusted_ca_pem, _ = _generate_san_tls_credentials("untrusted-root.internal")
    server_ctx = _build_tls13_server_context(cert_pem, key_pem)

    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.bind(("127.0.0.1", 0))
    server_sock.listen(12)
    port = server_sock.getsockname()[1]

    try:
        sync_dialer, async_dialer = _make_cloud_dialer_pair(
            dialer_kind,
            endpoint_host=endpoint_host,
            port=port,
            ca_pem=cert_pem,
        )
        assert sync_dialer.ssl_context.verify_mode == ssl.CERT_REQUIRED
        assert sync_dialer.ssl_context.check_hostname is True
        assert sync_dialer.ssl_context.minimum_version == ssl.TLSVersion.TLSv1_2
        assert "test-token-placeholder" not in repr(sync_dialer)
        assert "test-secret-key-placeholder" not in repr(sync_dialer)

        t_sync_ok = threading.Thread(
            target=_serve_single_tls_greeting,
            args=(server_sock, server_ctx, b"SYNC_TLS13_OK"),
            daemon=True,
        )
        t_sync_ok.start()
        with sync_dialer.connect("127.0.0.1") as tls_sock:
            assert tls_sock.version() == "TLSv1.3"
            assert tls_sock.recv(13) == b"SYNC_TLS13_OK"
        t_sync_ok.join(timeout=2.0)

        t_async_ok = threading.Thread(
            target=_serve_single_tls_greeting,
            args=(server_sock, server_ctx, b"ASYNC_TLS13_OK"),
            daemon=True,
        )
        t_async_ok.start()
        reader, writer = await async_dialer.connect("127.0.0.1")
        ssl_obj = writer.get_extra_info("ssl_object")
        assert ssl_obj is not None
        assert ssl_obj.version() == "TLSv1.3"
        assert await reader.readexactly(14) == b"ASYNC_TLS13_OK"
        writer.close()
        await writer.wait_closed()
        t_async_ok.join(timeout=2.0)

        default_untrusted_sync, default_untrusted_async = _make_cloud_dialer_pair(
            dialer_kind,
            endpoint_host=endpoint_host,
            port=port,
            ca_pem=None if dialer_kind == "aws_rds" else untrusted_ca_pem,
        )
        if dialer_kind == "aws_rds":
            assert default_untrusted_sync.ca_pem == aws_rds_root_ca_pem()

        t_sync_untrusted = threading.Thread(
            target=_serve_single_tls_greeting,
            args=(server_sock, server_ctx, b"NEVER"),
            daemon=True,
        )
        t_sync_untrusted.start()
        with pytest.raises(ssl.SSLCertVerificationError):
            default_untrusted_sync.connect("127.0.0.1")
        t_sync_untrusted.join(timeout=2.0)

        t_async_untrusted = threading.Thread(
            target=_serve_single_tls_greeting,
            args=(server_sock, server_ctx, b"NEVER"),
            daemon=True,
        )
        t_async_untrusted.start()
        with pytest.raises(ssl.SSLCertVerificationError):
            await default_untrusted_async.connect("127.0.0.1")
        t_async_untrusted.join(timeout=2.0)

        mismatch_sync, mismatch_async = _make_cloud_dialer_pair(
            dialer_kind,
            endpoint_host=mismatch_host,
            port=port,
            ca_pem=cert_pem,
        )

        t_sync_mismatch = threading.Thread(
            target=_serve_single_tls_greeting,
            args=(server_sock, server_ctx, b"NEVER"),
            daemon=True,
        )
        t_sync_mismatch.start()
        with pytest.raises(ssl.SSLCertVerificationError):
            mismatch_sync.connect("127.0.0.1")
        t_sync_mismatch.join(timeout=2.0)

        t_async_mismatch = threading.Thread(
            target=_serve_single_tls_greeting,
            args=(server_sock, server_ctx, b"NEVER"),
            daemon=True,
        )
        t_async_mismatch.start()
        with pytest.raises(ssl.SSLCertVerificationError):
            await mismatch_async.connect("127.0.0.1")
        t_async_mismatch.join(timeout=2.0)
    finally:
        server_sock.close()


@pytest.mark.parametrize(
    ("dialer_kind", "endpoint_host", "pre_margin_ts", "rotate_ts"),
    [
        ("aws_rds", "orders.cluster-c9akciq32.us-east-1.rds.amazonaws.com", 1_500.0, 1_845.0),
        ("aws_dsql", "abc123def456.dsql.us-east-1.on.aws", 1_500.0, 1_845.0),
        ("azure_entra", "contoso-pg.postgres.database.azure.com", 1_500.0, 1_785.0),
    ],
)
async def test_aws_and_azure_dialers_pre_expiry_token_rotation(
    dialer_kind: str,
    endpoint_host: str,
    pre_margin_ts: float,
    rotate_ts: float,
) -> None:
    """Verify sync and async resolve_token() cache valid tokens and rotate before expiry."""
    sync_now = [1_000.0]
    async_now = [1_000.0]
    sync_dialer, _ = _make_cloud_dialer_pair(
        dialer_kind,
        endpoint_host=endpoint_host,
        port=5432,
        ca_pem=None,
        clock=lambda: sync_now[0],
    )
    _, async_dialer = _make_cloud_dialer_pair(
        dialer_kind,
        endpoint_host=endpoint_host,
        port=5432,
        ca_pem=None,
        clock=lambda: async_now[0],
    )

    first_sync = sync_dialer.resolve_token()
    sync_now[0] = pre_margin_ts
    assert sync_dialer.resolve_token() == first_sync

    sync_now[0] = rotate_ts
    rotated_sync = sync_dialer.resolve_token()
    assert rotated_sync != first_sync

    sync_now[0] = rotate_ts + 5.0
    assert sync_dialer.resolve_token() == rotated_sync
    sync_dialer.close()
    sync_now[0] = rotate_ts + 10.0
    after_close_sync = sync_dialer.resolve_token()
    assert after_close_sync != rotated_sync

    first_async = await async_dialer.resolve_token()
    async_now[0] = pre_margin_ts
    assert await async_dialer.resolve_token() == first_async

    async_now[0] = rotate_ts
    rotated_async = await async_dialer.resolve_token()
    assert rotated_async != first_async

    await async_dialer.close()
    async_now[0] = rotate_ts + 10.0
    after_close_async = await async_dialer.resolve_token()
    assert after_close_async != rotated_async


def test_aws_dialers_connection_kwargs_and_lazy_package_exports() -> None:
    """Verify AWS RDS Postgres/MySQL and DSQL connection_kwargs plus vertebra.db.cloud lazy exports."""
    rds_pg = SyncAWSRDSDialer(
        "orders.c9akciq32.us-east-1.rds.amazonaws.com",
        username="iam_pg",
        database="appdb",
        access_key_id="test-access-key-placeholder",
        secret_access_key="test-secret-key-placeholder",
    )
    pg_kwargs = rds_pg.connection_kwargs()
    assert (
        pg_kwargs["dsn"]
        == "postgresql://iam_pg@orders.c9akciq32.us-east-1.rds.amazonaws.com:5432/appdb?sslmode=verify-full"
    )
    assert pg_kwargs["ca_pem"] == aws_rds_root_ca_pem()
    assert pg_kwargs["token_provider"] is rds_pg.token_provider

    rds_mysql = SyncAWSRDSDialer(
        "orders.c9akciq32.us-east-1.rds.amazonaws.com",
        engine="mysql",
        username="iam_mysql",
        database="shop",
        access_key_id="test-access-key-placeholder",
        secret_access_key="test-secret-key-placeholder",
    )
    mysql_kwargs = rds_mysql.connection_kwargs()
    assert rds_mysql.port == 3306
    assert mysql_kwargs["ssl_mode"] == "verify-full"
    assert mysql_kwargs["ssl_ca"] == aws_rds_root_ca_pem()
    assert mysql_kwargs["user"] == "iam_mysql"

    dsql = SyncAWSAuroraDSQLDialer(
        "abc123def456.dsql.us-east-1.on.aws",
        admin=False,
        access_key_id="test-access-key-placeholder",
        secret_access_key="test-secret-key-placeholder",
    )
    dsql_kwargs = dsql.connection_kwargs(database="analytics")
    assert dsql.action == "DbConnect"
    assert (
        dsql_kwargs["dsn"]
        == "postgresql://postgres@abc123def456.dsql.us-east-1.on.aws:5432/analytics?sslmode=verify-full"
    )
    assert "ca_pem" not in dsql_kwargs

    expected_exports = {
        "SyncAWSRDSDialer": SyncAWSRDSDialer,
        "AsyncAWSRDSDialer": AsyncAWSRDSDialer,
        "SyncAWSAuroraDSQLDialer": SyncAWSAuroraDSQLDialer,
        "AsyncAWSAuroraDSQLDialer": AsyncAWSAuroraDSQLDialer,
        "SyncAzureEntraDialer": SyncAzureEntraDialer,
        "AsyncAzureEntraDialer": AsyncAzureEntraDialer,
        "aws_rds_root_ca_pem": aws_rds_root_ca_pem,
    }
    for symbol_name, symbol_obj in expected_exports.items():
        assert symbol_name in dialer_pkg.__all__
        assert symbol_name in dir(dialer_pkg)
        assert getattr(dialer_pkg, symbol_name) is symbol_obj

    with pytest.raises(ImproperConfigurationError):
        SyncAWSRDSDialer("orders.c9akciq32.us-east-1.rds.amazonaws.com", ca_pem="   ")
    with pytest.raises(ImproperConfigurationError):
        SyncAzureEntraDialer("contoso-pg.postgres.database.azure.com", port=True)


_DSQL_TEST_ENDPOINT = "abc123def456.dsql.us-east-1.on.aws"


_AWS_TEST_KEYS: dict[str, Any] = {
    "access_key_id": "test-access-key-placeholder",
    "secret_access_key": "test-secret-key-placeholder",
}


@pytest.mark.parametrize("dialer_cls", [SyncAWSAuroraDSQLDialer, AsyncAWSAuroraDSQLDialer])
@pytest.mark.parametrize("native_admin", [True, False])
@pytest.mark.parametrize("rebuild_port", [None, 5433], ids=["reuse-native", "rebuild-native"])
def test_aws_aurora_dsql_dialer_wrapping_inherits_native_admin(
    dialer_cls: Any,
    native_admin: bool,
    rebuild_port: int | None,
) -> None:
    """Verify wrapping a native `AWSAuroraDSQLDialer` keeps its `admin` flag on the dialer and its token provider."""
    native = AWSAuroraDSQLDialer(_DSQL_TEST_ENDPOINT, admin=native_admin)
    dialer = dialer_cls(native, port=rebuild_port, **_AWS_TEST_KEYS)

    assert dialer.admin is native_admin
    assert dialer.token_provider.admin is native_admin
    assert dialer.action == ("DbConnectAdmin" if native_admin else "DbConnect")
    assert dialer.username == ("admin" if native_admin else "postgres")
    assert dialer_cls(native, admin=native_admin, port=rebuild_port, **_AWS_TEST_KEYS).admin is native_admin


@pytest.mark.parametrize("dialer_cls", [SyncAWSAuroraDSQLDialer, AsyncAWSAuroraDSQLDialer])
@pytest.mark.parametrize(
    ("native_admin", "provider_admin", "explicit_admin"),
    [
        (True, None, False),
        (False, None, True),
        (True, False, None),
        (None, True, False),
        (None, False, True),
    ],
)
def test_aws_aurora_dsql_dialer_rejects_conflicting_admin_sources(
    dialer_cls: Any,
    native_admin: bool | None,
    provider_admin: bool | None,
    explicit_admin: bool | None,
) -> None:
    """Verify an `admin` argument, wrapped dialer, and DSQL token provider that disagree fail instead of one winning."""
    endpoint: Any = (
        _DSQL_TEST_ENDPOINT if native_admin is None else AWSAuroraDSQLDialer(_DSQL_TEST_ENDPOINT, admin=native_admin)
    )
    kwargs: dict[str, Any] = dict(_AWS_TEST_KEYS)
    if provider_admin is not None:
        kwargs = {
            "token_provider": AWSAuroraDSQLIAMTokenProvider(
                hostname=_DSQL_TEST_ENDPOINT,
                region="us-east-1",
                admin=provider_admin,
                **_AWS_TEST_KEYS,
            )
        }
    if explicit_admin is not None:
        kwargs["admin"] = explicit_admin
    with pytest.raises(ImproperConfigurationError, match="admin"):
        dialer_cls(endpoint, **kwargs)


@pytest.mark.parametrize("dialer_cls", [SyncAWSAuroraDSQLDialer, AsyncAWSAuroraDSQLDialer])
@pytest.mark.parametrize("provider_admin", [True, False])
def test_aws_aurora_dsql_dialer_admin_defaults_to_token_provider(dialer_cls: Any, provider_admin: bool) -> None:
    """Verify an omitted `admin` argument follows a supplied `AWSAuroraDSQLIAMTokenProvider`."""
    provider = AWSAuroraDSQLIAMTokenProvider(
        hostname=_DSQL_TEST_ENDPOINT,
        region="us-east-1",
        admin=provider_admin,
        **_AWS_TEST_KEYS,
    )
    dialer = dialer_cls(_DSQL_TEST_ENDPOINT, token_provider=provider)
    assert dialer.admin is provider_admin
    assert dialer.token_provider is provider


@pytest.mark.parametrize("dialer_cls", [SyncAWSRDSDialer, AsyncAWSRDSDialer])
@pytest.mark.parametrize(
    ("endpoint_host", "port", "engine", "expected_engine", "expected_port", "expected_user", "expected_db"),
    [
        ("orders.c9akciq32.us-east-1.rds.amazonaws.com:3306", None, None, "mysql", 3306, "admin", "mysql"),
        ("orders.c9akciq32.us-east-1.rds.amazonaws.com", 3306, None, "mysql", 3306, "admin", "mysql"),
        ("orders.c9akciq32.us-east-1.rds.amazonaws.com", None, "mysql", "mysql", 3306, "admin", "mysql"),
        (
            "orders.c9akciq32.us-east-1.rds.amazonaws.com:3306",
            None,
            "postgres",
            "postgres",
            3306,
            "postgres",
            "postgres",
        ),
        ("orders.c9akciq32.us-east-1.rds.amazonaws.com:5432", None, None, "postgres", 5432, "postgres", "postgres"),
        ("orders.c9akciq32.us-east-1.rds.amazonaws.com", None, None, "postgres", 5432, "postgres", "postgres"),
        ("orders.c9akciq32.us-east-1.rds.amazonaws.com:3307", None, "mariadb", "mysql", 3307, "admin", "mysql"),
    ],
)
def test_aws_rds_dialer_resolves_engine_before_default_username(
    dialer_cls: Any,
    endpoint_host: str,
    port: int | None,
    engine: str | None,
    expected_engine: str,
    expected_port: int,
    expected_user: str,
    expected_db: str,
) -> None:
    """Verify the default IAM username follows the engine resolved from `engine`, `port`, or an embedded port."""
    dialer = dialer_cls(endpoint_host, port=port, engine=engine, clock=lambda: 1_794_873_600.0, **_AWS_TEST_KEYS)

    assert dialer.engine == expected_engine
    assert dialer.port == expected_port
    assert dialer.username == expected_user
    assert dialer.database == expected_db
    assert dialer.token_provider.username == expected_user
    signed = dialer.token_provider.resolve_sync()
    assert parse_qs(urlsplit(f"https://{signed}").query)["DBUser"] == [expected_user]


@pytest.mark.parametrize(
    ("dialer_cls", "endpoint_host", "is_async"),
    [
        (SyncAWSRDSDialer, "orders.c9akciq32.us-east-1.rds.amazonaws.com", False),
        (AsyncAWSRDSDialer, "orders.c9akciq32.us-east-1.rds.amazonaws.com", True),
        (SyncAWSAuroraDSQLDialer, "abc123def456.dsql.us-east-1.on.aws", False),
        (AsyncAWSAuroraDSQLDialer, "abc123def456.dsql.us-east-1.on.aws", True),
    ],
)
async def test_aws_dialers_credential_process_opt_in_and_sso_endpoint_forwarding(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    dialer_cls: Any,
    endpoint_host: str,
    is_async: bool,
) -> None:
    """Verify AWS RDS and Aurora DSQL dialers default `allow_credential_process=False` and forward opt-in/`sso_endpoint`."""
    for key in (
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
    ):
        monkeypatch.delenv(key, raising=False)

    script_path = tmp_path / "dialer_cred_helper.py"
    script_path.write_text(
        "import json\n"
        "print(json.dumps({\n"
        "  'Version': 1,\n"
        "  'AccessKeyId': 'ASIADIALERPROCKEY',\n"
        "  'SecretAccessKey': 'test-token-placeholder-dialer-sk',\n"
        "  'SessionToken': 'test-token-placeholder-dialer-sess',\n"
        "}))\n",
        encoding="utf-8",
    )
    cmd = f"{shlex.quote(sys.executable)} {shlex.quote(str(script_path))}"
    config_file = tmp_path / "config"
    config_file.write_text(f"[default]\nregion = us-east-1\ncredential_process = {cmd}\n", encoding="utf-8")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config_file))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-creds"))

    blocked = dialer_cls(endpoint_host, clock=lambda: 1_794_873_600.0)
    assert blocked.token_provider.allow_credential_process is False
    with pytest.raises(ImproperConfigurationError, match="allow_credential_process"):
        if is_async:
            await blocked.resolve_token()
        else:
            blocked.resolve_token()

    allowed = dialer_cls(
        endpoint_host,
        allow_credential_process=True,
        sso_endpoint="http://127.0.0.1:9090/",
        clock=lambda: 1_794_873_600.0,
    )
    assert allowed.token_provider.allow_credential_process is True
    assert allowed.token_provider.sso_endpoint == "http://127.0.0.1:9090"
    token = await allowed.resolve_token() if is_async else allowed.resolve_token()
    qs = parse_qs(urlsplit(f"https://{token}").query)
    assert qs["X-Amz-Credential"][0].startswith("ASIADIALERPROCKEY/")

    with pytest.raises(ImproperConfigurationError, match="HTTPS"):
        dialer_cls(endpoint_host, sso_endpoint="http://sso.evil.example")


def test_aws_sigv4_caches_resolved_credentials_until_expiry_or_invalidate(monkeypatch: pytest.MonkeyPatch) -> None:
    """Repeated token mints reuse cached AWS credentials until force_refresh, expiry margin, or invalidate()."""
    now = [1_000.0]
    resolve_calls = 0

    def _fake_resolve(*_args: Any, **_kwargs: Any) -> aws_mod._ResolvedAWSCredentials:
        nonlocal resolve_calls
        resolve_calls += 1
        return aws_mod._ResolvedAWSCredentials(
            access_key_id=f"ASIACACHED{resolve_calls:06d}",
            secret_access_key="test-secret-placeholder",
            session_token=f"session-{resolve_calls}",
            expires_at=now[0] + 3_600.0,
        )

    monkeypatch.setattr(aws_mod, "_resolve_aws_credentials", _fake_resolve)

    provider = AWSRDSIAMTokenProvider(
        endpoint_host="orders.c9akciq32.us-east-1.rds.amazonaws.com",
        region="us-east-1",
        username="app_user",
        token_ttl_seconds=900,
        refresh_margin_seconds=60.0,
        clock=lambda: now[0],
    )

    tok1 = provider.resolve_sync()
    assert resolve_calls == 1
    assert parse_qs(urlsplit(f"https://{tok1}").query)["X-Amz-Security-Token"] == ["session-1"]

    now[0] = 1_850.0
    tok2 = provider.resolve_sync()
    assert tok2 != tok1
    assert resolve_calls == 1
    assert parse_qs(urlsplit(f"https://{tok2}").query)["X-Amz-Security-Token"] == ["session-1"]

    tok3 = provider.resolve_sync(force_refresh=True)
    assert resolve_calls == 2
    assert parse_qs(urlsplit(f"https://{tok3}").query)["X-Amz-Security-Token"] == ["session-2"]

    provider.invalidate()
    tok4 = provider.resolve_sync()
    assert resolve_calls == 3
    assert parse_qs(urlsplit(f"https://{tok4}").query)["X-Amz-Security-Token"] == ["session-3"]

    now[0] = 5_400.0
    tok5 = provider.resolve_sync()
    assert resolve_calls == 4
    assert parse_qs(urlsplit(f"https://{tok5}").query)["X-Amz-Security-Token"] == ["session-4"]


def test_aws_sigv4_does_not_cache_credentials_without_expiry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient AWS credentials with ``expires_at=None`` are re-resolved on every new token mint."""
    now = [1_000.0]
    resolve_calls = 0

    def _fake_resolve(*_args: Any, **_kwargs: Any) -> aws_mod._ResolvedAWSCredentials:
        nonlocal resolve_calls
        resolve_calls += 1
        return aws_mod._ResolvedAWSCredentials(
            access_key_id=f"AKIAAMBIENT{resolve_calls:05d}",
            secret_access_key="test-secret-placeholder",
            session_token=f"ambient-{resolve_calls}",
            expires_at=None,
        )

    monkeypatch.setattr(aws_mod, "_resolve_aws_credentials", _fake_resolve)

    provider = AWSRDSIAMTokenProvider(
        endpoint_host="orders.c9akciq32.us-east-1.rds.amazonaws.com",
        region="us-east-1",
        username="app_user",
        token_ttl_seconds=900,
        refresh_margin_seconds=60.0,
        clock=lambda: now[0],
    )

    tok1 = provider.resolve_sync()
    assert resolve_calls == 1
    assert parse_qs(urlsplit(f"https://{tok1}").query)["X-Amz-Security-Token"] == ["ambient-1"]

    now[0] = 1_850.0
    tok2 = provider.resolve_sync()
    assert tok2 != tok1
    assert resolve_calls == 2
    assert parse_qs(urlsplit(f"https://{tok2}").query)["X-Amz-Security-Token"] == ["ambient-2"]


def test_aws_custom_signer_caches_inspect_signature_plan(monkeypatch: pytest.MonkeyPatch) -> None:
    """Custom AWS signer signature is inspected once at provider initialization, not per token mint."""
    sig_calls = 0
    real_signature = inspect.signature

    def _counting_signature(obj: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal sig_calls
        sig_calls += 1
        return real_signature(obj, *args, **kwargs)

    monkeypatch.setattr(inspect, "signature", _counting_signature)

    mint_count = 0

    def _signer(*, endpoint_host: str, port: int, now_ts: float) -> str:
        nonlocal mint_count
        mint_count += 1
        return f"{endpoint_host}:{port}/?call={mint_count}&ts={int(now_ts)}"

    now = [1_000.0]
    provider = AWSRDSIAMTokenProvider(
        endpoint_host="db.internal",
        port=5432,
        region="us-east-1",
        username="app_user",
        clock=lambda: now[0],
        signer=_signer,
    )
    assert sig_calls == 1

    provider.resolve_sync()
    provider.resolve_sync(force_refresh=True)
    now[0] = 2_000.0
    provider.resolve_sync()
    assert mint_count == 3
    assert sig_calls == 1
