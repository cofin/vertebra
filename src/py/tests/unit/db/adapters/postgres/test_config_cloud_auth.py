"""Unit tests for PostgreSQL config, cloud auth, CockroachDB, AlloyDB, and TLS profiles."""

from __future__ import annotations

import socket
import struct
import threading
from pathlib import Path
from typing import Any

import pytest

from tests.unit.db.adapters.postgres._doubles.wire import (
    _pg_error_frame,
    _pg_frame,
    _pg_trust_greeting_frames,
    _read_startup_map,
    _recv_exact,
)
from vertebra._postgres import AsyncPostgresClient, SyncPostgresClient
from vertebra.db.adapters.postgres import (
    AsyncPostgreSQLDriver,
    PostgreSQLConfig,
    SyncPostgreSQLDriver,
)
from vertebra.db.adapters.postgres.options import PostgresClientOptions, build_native_client_options
from vertebra.db.dialer import aws_rds_root_ca_pem
from vertebra.db.driver import (
    AZURE_POSTGRES_SCOPE,
    AwsAuroraDsqlIamTokenProvider,
    AwsRdsIamTokenProvider,
    AzureEntraTokenProvider,
)
from vertebra.typing import ImproperConfigurationError


def _read_pg_message(conn: socket.socket) -> tuple[bytes, bytes]:
    """Read one frontend PostgreSQL wire message `(tag, payload)`."""
    tag = _recv_exact(conn, 1)
    total_len = struct.unpack(">i", _recv_exact(conn, 4))[0]
    payload = _recv_exact(conn, total_len - 4) if total_len > 4 else b""
    return tag, payload


def test_postgres_config_token_provider_redaction_and_dsql_sslmode_rejection() -> None:
    """Verify PostgreSQLConfig redacts credentials in repr, resolves token_provider, and blocks DSQL sslmode=disable."""
    rds_provider = AwsRdsIamTokenProvider(
        endpoint_host="db.example.us-east-1.rds.amazonaws.com",
        region="us-east-1",
        username="iam_user",
        access_key_id="AKIAEXAMPLEKEY1234",
        secret_access_key="test-secret-key-placeholder",
        session_token="test-session-placeholder",
        clock=lambda: 1_794_873_600.0,
    )
    cfg = PostgreSQLConfig(
        dsn="postgresql://iam_user:inline-secret@db.example:5432/appdb",
        iam_auth_options={"service_account_key": "secret-sa-json"},
        token_provider=rds_provider,
    )
    rendered = repr(cfg)
    assert "inline-secret" not in rendered
    assert "secret-sa-json" not in rendered
    assert "AKIAEXAMPLEKEY1234" not in rendered
    assert "test-secret-key-placeholder" not in rendered
    assert "test-session-placeholder" not in rendered
    assert "AwsRdsIamTokenProvider" in rendered

    opts = build_native_client_options(cfg, env={})
    assert opts.password == "inline-secret"

    cfg_no_pw = PostgreSQLConfig(
        dsn="postgresql://iam_user@db.example:5432/appdb",
        token_provider=rds_provider,
    )
    opts_token = build_native_client_options(cfg_no_pw, env={})
    assert opts_token.password == rds_provider.resolve_sync()

    dsql_provider = AwsAuroraDsqlIamTokenProvider(
        hostname="cluster.dsql.us-east-1.on.aws",
        region="us-east-1",
        access_key_id="AKIAEXAMPLEKEY1234",
        secret_access_key="test-secret-key-placeholder",
    )
    with pytest.raises(ImproperConfigurationError, match="sslmode='disable'"):
        PostgreSQLConfig(
            dsn="postgresql://admin@cluster.dsql.us-east-1.on.aws:5432/postgres?sslmode=disable",
            token_provider=dsql_provider,
        )

    valid_dsql_cfg = PostgreSQLConfig(
        dsn="postgresql://admin@cluster.dsql.us-east-1.on.aws:5432/postgres",
        token_provider=dsql_provider,
    )
    with pytest.raises(ImproperConfigurationError, match="sslmode='disable'"):
        build_native_client_options(valid_dsql_cfg, env={"PGSSLMODE": "disable"})


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_postgres_drivers_token_provider_refresh_and_auth_retry(mode: str) -> None:
    """Verify Sync and Async PostgreSQL drivers rotate expired IAM tokens and force-refresh on 28P01."""
    now = [1000.0]
    issued: list[str] = []

    def _mint(*, now_ts: float) -> str:
        token = f"iam-token-{len(issued) + 1}-at-{int(now_ts)}"
        issued.append(token)
        return token

    provider = AwsRdsIamTokenProvider(
        endpoint_host="127.0.0.1",
        region="us-east-1",
        username="iam_user",
        refresh_margin_seconds=60.0,
        token_ttl_seconds=900,
        clock=lambda: now[0],
        signer=_mint,
    )

    seen_passwords: list[str] = []
    stop_event = threading.Event()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(8)
        srv.settimeout(0.2)
        port = srv.getsockname()[1]

        def _handle_conn(conn: socket.socket, conn_idx: int) -> None:
            with conn:
                _ = _read_startup_map(conn)
                conn.sendall(_pg_frame(b"R", struct.pack(">i", 3)))
                tag, payload = _read_pg_message(conn)
                assert tag == b"p"
                password = payload.rstrip(b"\x00").decode("utf-8")
                seen_passwords.append(password)
                if conn_idx == 2:
                    conn.sendall(_pg_error_frame("28P01", "password authentication failed"))
                    return
                conn.sendall(_pg_trust_greeting_frames("17.2"))
                parse_pending = False
                while True:
                    try:
                        msg_tag, _ = _read_pg_message(conn)
                    except EOFError:
                        break
                    if msg_tag == b"X":
                        break
                    if msg_tag == b"P":
                        parse_pending = True
                    elif msg_tag == b"Q":
                        conn.sendall(_pg_frame(b"C", b"SELECT 1\x00") + _pg_frame(b"Z", b"I"))
                    elif msg_tag == b"S":
                        parse_complete = _pg_frame(b"1", b"") if parse_pending else b""
                        parse_pending = False
                        conn.sendall(
                            parse_complete
                            + _pg_frame(b"2", b"")
                            + _pg_frame(b"C", b"SELECT 1\x00")
                            + _pg_frame(b"Z", b"I")
                        )

        def _server() -> None:
            idx = 0
            while not stop_event.is_set():
                try:
                    conn, _ = srv.accept()
                except TimeoutError:
                    continue
                except OSError:
                    break
                t = threading.Thread(target=_handle_conn, args=(conn, idx), daemon=True)
                t.start()
                idx += 1

        srv_thread = threading.Thread(target=_server, daemon=True)
        srv_thread.start()

        cfg = PostgreSQLConfig(
            dsn=f"postgresql://iam_user@127.0.0.1:{port}/appdb?sslmode=disable",
            min_size=0,
            max_size=2,
            token_provider=provider,
        )
        try:
            if mode == "sync":
                driver = SyncPostgreSQLDriver(cfg)
                try:
                    driver.connect()
                    assert driver.execute("SELECT 1") == 1
                    assert len(issued) == 1
                    assert seen_passwords[-1] == issued[0]

                    now[0] = 1850.0
                    assert driver.execute("SELECT 1") == 1
                    assert len(issued) == 2
                    assert seen_passwords[-1] == issued[1]

                    driver.close()
                    driver.connect()
                    assert driver.execute("SELECT 1") == 1
                    assert len(issued) == 3
                    assert seen_passwords[-2:] == [issued[1], issued[2]]
                finally:
                    driver.close()
            else:
                async_driver = AsyncPostgreSQLDriver(cfg)
                try:
                    await async_driver.connect()
                    assert await async_driver.execute("SELECT 1") == 1
                    assert len(issued) == 1
                    assert seen_passwords[-1] == issued[0]

                    now[0] = 1850.0
                    assert await async_driver.execute("SELECT 1") == 1
                    assert len(issued) == 2
                    assert seen_passwords[-1] == issued[1]

                    await async_driver.close()
                    await async_driver.connect()
                    assert await async_driver.execute("SELECT 1") == 1
                    assert len(issued) == 3
                    assert seen_passwords[-2:] == [issued[1], issued[2]]
                finally:
                    await async_driver.close()
        finally:
            stop_event.set()
            srv_thread.join(timeout=2.0)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("explicit_scope", "expected_scope"),
    [
        (None, AZURE_POSTGRES_SCOPE),
        ("https://custom.postgres.example/.default", "https://custom.postgres.example/.default"),
    ],
)
async def test_postgres_config_azure_entra_default_scope_and_redaction(
    explicit_scope: str | None,
    expected_scope: str,
) -> None:
    """Verify PostgreSQLConfig supplies AZURE_POSTGRES_SCOPE for AzureEntraTokenProvider and redacts secrets."""
    seen_scopes: list[str] = []

    def _fetch(scope: str) -> tuple[str, float]:
        seen_scopes.append(scope)
        return (f"test-token-placeholder-{scope}", 5000.0)

    provider = AzureEntraTokenProvider(
        tenant_id="contoso.onmicrosoft.com",
        client_id="pg-client",
        client_secret="test-token-placeholder-secret",
        scope=explicit_scope,
        fetcher=_fetch,
        clock=lambda: 1000.0,
    )
    cfg = PostgreSQLConfig(
        dsn="postgresql://entra_user@pg.postgres.database.azure.com:5432/appdb?sslmode=require",
        token_provider=provider,
    )
    assert isinstance(cfg.token_provider, AzureEntraTokenProvider)
    assert cfg.token_provider.scope == expected_scope
    rendered = repr(cfg)
    assert "AzureEntraTokenProvider" in rendered
    assert "test-token-placeholder-secret" not in rendered

    assert cfg.resolve_iam_password_sync() == f"test-token-placeholder-{expected_scope}"
    assert await cfg.resolve_iam_password_async(force_refresh=True) == f"test-token-placeholder-{expected_scope}"

    opts = build_native_client_options(cfg, env={})
    assert opts.password == f"test-token-placeholder-{expected_scope}"
    assert seen_scopes == [expected_scope, expected_scope]
    assert "test-token-placeholder-" not in repr(cfg)


@pytest.mark.parametrize(
    ("ca_source", "explicit_sslmode", "expected_sslmode"),
    [
        ("default_rds", None, "verify-full"),
        ("default_rds", "verify-ca", "verify-ca"),
        ("config_str", None, "verify-full"),
        ("override_str", "require", "require"),
        ("override_bytes", None, "verify-full"),
        ("sslrootcert", None, "verify-full"),
    ],
)
def test_postgres_cloud_auth_rds_ca_bundle_and_ca_pem_normalization(
    tmp_path: Path,
    ca_source: str,
    explicit_sslmode: str | None,
    expected_sslmode: str,
) -> None:
    """Verify remote AwsRdsIamTokenProvider attaches aws_rds_root_ca_pem and normalizes custom ca_pem/sslrootcert."""
    rds_provider = AwsRdsIamTokenProvider(
        endpoint_host="orders.c9akciq32.us-east-1.rds.amazonaws.com",
        region="us-east-1",
        username="iam_user",
        access_key_id="test-token-placeholder-akid",
        secret_access_key="test-token-placeholder-secret",
        clock=lambda: 1_794_873_600.0,
    )
    custom_pem = "-----BEGIN CERTIFICATE-----\nMIIB+TCCAWACCQD=\n-----END CERTIFICATE-----\n"
    dsn_suffix = f"?sslmode={explicit_sslmode}" if explicit_sslmode is not None else ""
    base_dsn = f"postgresql://iam_user@orders.c9akciq32.us-east-1.rds.amazonaws.com:5432/appdb{dsn_suffix}"

    overrides: dict[str, Any] = {}
    config_ca: str | None = None
    expected_ca_bytes = aws_rds_root_ca_pem().encode("utf-8")
    if ca_source == "config_str":
        config_ca = custom_pem
        expected_ca_bytes = custom_pem.encode("utf-8")
    elif ca_source == "override_str":
        overrides["ca_pem"] = custom_pem
        expected_ca_bytes = custom_pem.encode("utf-8")
    elif ca_source == "override_bytes":
        overrides["ca_pem"] = custom_pem.encode("utf-8")
        expected_ca_bytes = custom_pem.encode("utf-8")
    elif ca_source == "sslrootcert":
        ca_file = tmp_path / "custom-rds-ca.pem"
        ca_file.write_text(custom_pem, encoding="utf-8")
        overrides["sslrootcert"] = str(ca_file)
        expected_ca_bytes = custom_pem.encode("utf-8")

    cfg = PostgreSQLConfig(dsn=base_dsn, token_provider=rds_provider, ca_pem=config_ca)
    opts = build_native_client_options(cfg, env={}, **overrides)
    assert opts.sslmode == expected_sslmode
    assert opts.targets[0].sslmode == expected_sslmode
    assert opts.ca_pem == expected_ca_bytes


@pytest.mark.parametrize("bad_pem", ["", "   ", "bad\x00pem"])
def test_postgres_cloud_auth_rejects_invalid_ca_pem(bad_pem: str) -> None:
    """Reject blank or NUL-containing PostgreSQL ca_pem values in config and native option building."""
    base_dsn = "postgresql://rds_user@orders.c9akciq32.us-east-1.rds.amazonaws.com:5432/orders"
    cfg = PostgreSQLConfig(dsn=base_dsn)
    with pytest.raises(ImproperConfigurationError, match="ca_pem"):
        PostgreSQLConfig(dsn=base_dsn, ca_pem=bad_pem)
    with pytest.raises(ImproperConfigurationError, match="ca_pem"):
        build_native_client_options(cfg, env={}, ca_pem=bad_pem)


@pytest.mark.parametrize("provider_kind", ["aws_rds", "aws_dsql", "azure_entra"])
@pytest.mark.parametrize(
    ("host_literal", "is_loopback"),
    [
        ("orders.c9akciq32.us-east-1.rds.amazonaws.com", False),
        ("10.0.0.42", False),
        ("127.0.0.1", True),
        ("localhost", True),
        ("[::1]", True),
    ],
)
def test_postgres_cloud_auth_remote_tls_enforcement_and_loopback_exemption(
    provider_kind: str,
    host_literal: str,
    is_loopback: bool,
) -> None:
    """Verify AWS and Azure token providers block sslmode='disable' on remote hosts while allowing loopback stands."""
    provider: Any
    if provider_kind == "aws_rds":
        provider = AwsRdsIamTokenProvider(
            endpoint_host="orders.c9akciq32.us-east-1.rds.amazonaws.com",
            region="us-east-1",
            username="iam_user",
            access_key_id="test-token-placeholder-akid",
            secret_access_key="test-token-placeholder-secret",
            clock=lambda: 1_794_873_600.0,
        )
    elif provider_kind == "aws_dsql":
        provider = AwsAuroraDsqlIamTokenProvider(
            hostname="cluster.dsql.us-east-1.on.aws",
            region="us-east-1",
            access_key_id="test-token-placeholder-akid",
            secret_access_key="test-token-placeholder-secret",
            clock=lambda: 1_794_873_600.0,
        )
    else:
        provider = AzureEntraTokenProvider(
            fetcher=lambda scope: (f"test-token-placeholder-{scope}", 5000.0),
            clock=lambda: 1000.0,
        )

    disabled_dsn = f"postgresql://iam_user@{host_literal}:5432/appdb?sslmode=disable"
    plain_dsn = f"postgresql://iam_user@{host_literal}:5432/appdb"

    if not is_loopback:
        with pytest.raises(ImproperConfigurationError, match="sslmode='disable'"):
            PostgreSQLConfig(dsn=disabled_dsn, token_provider=provider)
        with pytest.raises(ImproperConfigurationError, match="sslmode='disable'"):
            PostgreSQLConfig(
                dsn="postgresql://iam_user@127.0.0.1:5432/appdb",
                direct_dsn=disabled_dsn,
                token_provider=provider,
            )
        remote_cfg = PostgreSQLConfig(dsn=plain_dsn, token_provider=provider)
        with pytest.raises(ImproperConfigurationError, match="sslmode='disable'"):
            build_native_client_options(remote_cfg, env={"PGSSLMODE": "disable"})
        with pytest.raises(ImproperConfigurationError, match="sslmode='disable'"):
            build_native_client_options(remote_cfg, env={}, sslmode="disable")
    else:
        local_cfg = PostgreSQLConfig(dsn=disabled_dsn, token_provider=provider)
        opts = build_native_client_options(local_cfg, env={})
        assert opts.sslmode == "disable"
        assert opts.ca_pem is None


@pytest.mark.parametrize(
    ("dsn", "cockroach_cluster", "expected_options"),
    [
        (
            "postgresql://user:test-token-placeholder@crdb.example:26257/appdb",
            "orange-finch-123",
            "--cluster=orange-finch-123",
        ),
        (
            "postgresql://user:test-token-placeholder@crdb.example:26257/appdb?options=--cluster%3Dfrom-dsn",
            None,
            "--cluster=from-dsn",
        ),
        (
            "postgresql://user:test-token-placeholder@crdb.example:26257/appdb?options=-c%20work_mem%3D4MB",
            "orange-finch-123",
            "-c work_mem=4MB --cluster=orange-finch-123",
        ),
        (
            "postgresql://user:test-token-placeholder@crdb.example:26257/appdb?options=--cluster%3Dstale%20-c%20work_mem%3D4MB",
            "orange-finch-123",
            "-c work_mem=4MB --cluster=orange-finch-123",
        ),
    ],
)
def test_postgres_cockroach_cluster_options_propagation_and_redaction(
    dsn: str,
    cockroach_cluster: str | None,
    expected_options: str,
) -> None:
    """Verify CockroachDB cluster routing and DSN options propagate cleanly and redact credentials."""
    cfg = PostgreSQLConfig(dsn=dsn, cockroach_cluster=cockroach_cluster)
    rendered = repr(cfg)
    assert "test-token-placeholder" not in rendered

    opts = build_native_client_options(cfg, env={})
    assert opts.session_gucs["options"] == expected_options
    assert opts.to_client_kwargs()["session_gucs"]["options"] == expected_options


@pytest.mark.parametrize("bad_cluster", ["", "   ", "my cluster", "bad\0cluster"])
def test_postgres_cockroach_cluster_validation_rejects_invalid_values(bad_cluster: str) -> None:
    """Verify empty, whitespace, or NUL-containing cockroach_cluster values are rejected."""
    with pytest.raises(ImproperConfigurationError, match="cockroach_cluster"):
        PostgreSQLConfig(
            dsn="postgresql://user@crdb.example:26257/appdb",
            cockroach_cluster=bad_cluster,
        )


def test_postgres_alloydb_columnar_engine_startup_gucs() -> None:
    """Verify enable_alloydb_columnar_engine populates google_columnar_engine.enabled in startup GUCs."""
    cfg = PostgreSQLConfig(
        dsn="postgresql://user@127.0.0.1:5432/appdb",
        enable_alloydb_columnar_engine=True,
    )
    gucs = cfg.build_session_gucs()
    assert gucs["google_columnar_engine.enabled"] == "on"
    assert gucs["alloydb.enable_columnar_engine"] == "on"
    opts = build_native_client_options(cfg, env={})
    assert opts.session_gucs["google_columnar_engine.enabled"] == "on"
    assert opts.session_gucs["alloydb.enable_columnar_engine"] == "on"


def test_postgres_cockroach_cluster_wire_startup_forwarding() -> None:
    """Verify PostgreSQLConfig(cockroach_cluster=...) forwards --cluster=<id> in native StartupMessage."""
    startup_seen: dict[str, str] = {}
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.bind(("127.0.0.1", 0))
        srv.listen(2)
        port = srv.getsockname()[1]

        def _server() -> None:
            nonlocal startup_seen
            conn, _ = srv.accept()
            with conn:
                startup_seen = _read_startup_map(conn)
                conn.sendall(_pg_trust_greeting_frames("16.4"))
                _ = conn.recv(16)

        worker = threading.Thread(target=_server, daemon=True)
        worker.start()

        cfg = PostgreSQLConfig(
            dsn=f"postgresql://alice:test-token-placeholder@127.0.0.1:{port}/appdb?sslmode=disable&options=-c%20work_mem%3D4MB",
            cockroach_cluster="orange-finch-123",
        )
        assert "test-token-placeholder" not in repr(cfg)
        opts = build_native_client_options(cfg, env={})
        client = SyncPostgresClient(**opts.to_client_kwargs())
        client.connect()
        assert startup_seen["options"] == "-c work_mem=4MB --cluster=orange-finch-123"
        client.close()
        worker.join(timeout=2.0)


def _make_cloud_token_provider(provider_kind: str) -> Any:
    """Build an offline AWS RDS, Aurora DSQL, or Azure Entra token provider for TLS policy tests."""
    if provider_kind == "aws_rds":
        return AwsRdsIamTokenProvider(
            endpoint_host="pg.remote.example",
            region="us-east-1",
            username="iam_user",
            access_key_id="test-token-placeholder-akid",
            secret_access_key="test-token-placeholder-secret",
            clock=lambda: 1_794_873_600.0,
        )
    if provider_kind == "aws_dsql":
        return AwsAuroraDsqlIamTokenProvider(
            hostname="pg.remote.example",
            region="us-east-1",
            access_key_id="test-token-placeholder-akid",
            secret_access_key="test-token-placeholder-secret",
            clock=lambda: 1_794_873_600.0,
        )
    return AzureEntraTokenProvider(
        fetcher=lambda scope: (f"test-token-placeholder-{scope}", 5000.0),
        clock=lambda: 1000.0,
    )


@pytest.mark.parametrize("provider_kind", ["aws_rds", "aws_dsql", "azure_entra"])
@pytest.mark.parametrize(
    ("dsn", "expected_modes"),
    [
        ("postgresql://iam_user@pg.remote.example:5432/appdb", ["verify-full"]),
        ("postgresql+vtb://iam_user@pg.remote.example:5432/appdb", ["verify-full"]),
        ("postgresql://iam_user@10.0.0.42:5432/appdb", ["verify-full"]),
        ("postgresql://iam_user@localhost%25evil.example.com:5432/appdb", ["verify-full"]),
        ("host=pg.remote.example port=5432 user=iam_user dbname=appdb", ["verify-full"]),
        (
            "postgresql://iam_user@127.0.0.1:5432,pg.remote.example:5432,replica.remote.example:5432/appdb",
            ["prefer", "verify-full", "verify-full"],
        ),
        ("postgresql://iam_user@127.0.0.1:5432/appdb", ["prefer"]),
        ("postgresql://iam_user@[::1]:5432/appdb", ["prefer"]),
        ("postgresql://iam_user@/appdb?host=/var/run/postgresql", ["disable"]),
    ],
    ids=["uri", "vtb-url", "private-ip", "zone-spoof", "conninfo", "multi-host", "loopback-v4", "loopback-v6", "unix"],
)
def test_postgres_cloud_auth_default_sslmode_is_verify_full_on_remote_targets(
    provider_kind: str,
    dsn: str,
    expected_modes: list[str],
) -> None:
    """Verify every cloud token provider defaults each remote target to verify-full and leaves local targets alone."""
    cfg = PostgreSQLConfig.from_url(dsn, token_provider=_make_cloud_token_provider(provider_kind))
    opts = build_native_client_options(cfg, env={})

    assert [target.sslmode for target in opts.targets] == expected_modes
    assert opts.sslmode == expected_modes[0]
    has_remote_target = "verify-full" in expected_modes
    if provider_kind == "aws_rds" and has_remote_target:
        assert opts.ca_pem == aws_rds_root_ca_pem().encode("utf-8")
    else:
        assert opts.ca_pem is None


@pytest.mark.parametrize("provider_kind", ["aws_dsql", "azure_entra"])
@pytest.mark.parametrize("ca_source", ["config_ca_pem", "override_ca_pem", "sslrootcert"])
def test_postgres_cloud_auth_dsql_and_azure_use_supplied_roots(
    tmp_path: Path,
    provider_kind: str,
    ca_source: str,
) -> None:
    """Verify Aurora DSQL and Azure Entra keep verify-full with a caller-supplied CA instead of the RDS bundle."""
    custom_pem = "-----BEGIN CERTIFICATE-----\nMIIB+TCCAWACCQD=\n-----END CERTIFICATE-----\n"
    overrides: dict[str, Any] = {}
    config_ca: str | None = None
    if ca_source == "config_ca_pem":
        config_ca = custom_pem
    elif ca_source == "override_ca_pem":
        overrides["ca_pem"] = custom_pem
    else:
        ca_file = tmp_path / "custom-ca.pem"
        ca_file.write_text(custom_pem, encoding="utf-8")
        overrides["sslrootcert"] = str(ca_file)

    cfg = PostgreSQLConfig(
        dsn="postgresql://iam_user@pg.remote.example:5432/appdb",
        token_provider=_make_cloud_token_provider(provider_kind),
        ca_pem=config_ca,
    )
    opts = build_native_client_options(cfg, env={}, **overrides)
    assert opts.sslmode == "verify-full"
    assert opts.ca_pem == custom_pem.encode("utf-8")


@pytest.mark.parametrize("provider_kind", ["aws_rds", "aws_dsql", "azure_entra"])
@pytest.mark.parametrize(
    ("explicit_mode", "allowed"),
    [
        ("disable", False),
        ("allow", False),
        ("prefer", False),
        ("require", True),
        ("verify-ca", True),
        ("verify-full", True),
    ],
)
@pytest.mark.parametrize("mode_source", ["dsn", "vtb_url", "conninfo", "multi_host", "direct_dsn", "env", "override"])
def test_postgres_cloud_auth_explicit_sslmode_policy_on_remote_targets(
    provider_kind: str,
    explicit_mode: str,
    allowed: bool,
    mode_source: str,
) -> None:
    """Verify plaintext-capable explicit sslmodes fail on remote targets while require and verify-ca stay allowed."""
    provider = _make_cloud_token_provider(provider_kind)
    remote_dsn = "postgresql://iam_user@pg.remote.example:5432/appdb"
    env: dict[str, str] = {}
    overrides: dict[str, Any] = {}

    def _build() -> PostgresClientOptions:
        if mode_source == "dsn":
            cfg = PostgreSQLConfig(dsn=f"{remote_dsn}?sslmode={explicit_mode}", token_provider=provider)
        elif mode_source == "vtb_url":
            cfg = PostgreSQLConfig.from_url(
                f"postgresql+vtb://iam_user@pg.remote.example:5432/appdb?sslmode={explicit_mode}",
                token_provider=provider,
            )
        elif mode_source == "conninfo":
            cfg = PostgreSQLConfig(
                dsn=f"host=pg.remote.example user=iam_user dbname=appdb sslmode={explicit_mode}",
                token_provider=provider,
            )
        elif mode_source == "multi_host":
            cfg = PostgreSQLConfig(
                dsn=f"postgresql://iam_user@127.0.0.1:5432,pg.remote.example:5432/appdb?sslmode={explicit_mode}",
                token_provider=provider,
            )
        elif mode_source == "direct_dsn":
            cfg = PostgreSQLConfig(
                dsn="postgresql://iam_user@127.0.0.1:5432/appdb",
                direct_dsn=f"{remote_dsn}?sslmode={explicit_mode}",
                token_provider=provider,
            ).derive_direct_config()
        else:
            cfg = PostgreSQLConfig(dsn=remote_dsn, token_provider=provider)
            if mode_source == "env":
                env["PGSSLMODE"] = explicit_mode
            else:
                overrides["sslmode"] = explicit_mode
        return build_native_client_options(cfg, env=env, **overrides)

    if not allowed:
        with pytest.raises(ImproperConfigurationError, match=f"sslmode='{explicit_mode}'"):
            _build()
        return
    opts = _build()
    assert {target.sslmode for target in opts.targets} == {explicit_mode}


@pytest.mark.parametrize("provider_kind", ["aws_rds", "aws_dsql", "azure_entra"])
@pytest.mark.parametrize("explicit_mode", ["disable", "allow", "prefer", "require"])
@pytest.mark.parametrize("host_literal", ["127.0.0.1", "localhost", "[::1]"])
def test_postgres_cloud_auth_loopback_targets_keep_explicit_sslmode(
    provider_kind: str,
    explicit_mode: str,
    host_literal: str,
) -> None:
    """Verify loopback targets keep accepting every explicit sslmode with a cloud token provider."""
    cfg = PostgreSQLConfig(
        dsn=f"postgresql://iam_user@{host_literal}:5432/appdb?sslmode={explicit_mode}",
        token_provider=_make_cloud_token_provider(provider_kind),
    )
    opts = build_native_client_options(cfg, env={})
    assert opts.sslmode == explicit_mode
    assert opts.ca_pem is None


@pytest.mark.parametrize("client_cls", [SyncPostgresClient, AsyncPostgresClient])
@pytest.mark.parametrize(
    ("kwargs", "match_pattern"),
    [
        ({"sslmode": "verify-full", "tls_profile": "modern"}, "expected `compatible` or `strict`"),
        ({"sslmode": "disable", "tls_profile": "strict"}, "sslmode='disable'"),
        ({"sslmode": "prefer", "tls_profile": "strict"}, "sslmode='prefer'"),
    ],
)
def test_native_postgres_client_rejects_invalid_tls_profile(
    client_cls: type[Any],
    kwargs: dict[str, Any],
    match_pattern: str,
) -> None:
    """Native PostgreSQL clients reject an unknown `tls_profile` and `strict` with a plaintext-capable `sslmode`."""
    with pytest.raises(Exception, match=match_pattern) as exc_info:
        client_cls(user="alice", database="app", host="db.internal", **kwargs)
    assert not isinstance(exc_info.value, TypeError)


@pytest.mark.parametrize("client_cls", [SyncPostgresClient, AsyncPostgresClient])
@pytest.mark.parametrize(
    "kwargs",
    [
        {"sslmode": "prefer"},
        {"sslmode": "disable", "tls_profile": "compatible"},
        {"sslmode": "require", "tls_profile": "strict"},
        {"sslmode": "verify-ca", "tls_profile": "strict"},
        {"sslmode": "verify-full", "tls_profile": "strict"},
        {"sslmode": "prefer", "tls_profile": "strict", "cloud_sql_instance": "proj-a:us-central1:inst-1"},
    ],
)
def test_native_postgres_client_accepts_valid_tls_profile(client_cls: type[Any], kwargs: dict[str, Any]) -> None:
    """Native PostgreSQL clients accept `compatible` everywhere and `strict` with a TLS-only `sslmode` or connector."""
    client = client_cls(user="alice", database="app", host="db.internal", **kwargs)
    assert client is not None
