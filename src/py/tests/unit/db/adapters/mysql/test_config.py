"""Unit tests for MySQL configuration, URLs, TLS profiles, and cloud IAM authentication."""

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import msgspec
import pytest

from tests.unit.db.adapters.mysql._doubles import _MySQLTlsLoopbackServer
from vertebra.db import (
    DatabaseError,
)
from vertebra.db.adapters.mysql import (
    AsyncMySQLDriver,
    MySQLConfig,
    MySQLCore,
    SyncMySQLDriver,
    build_mysql_connect_kwargs,
)
from vertebra.db.adapters.mysql._native import (
    SyncMySQLClient,
)
from vertebra.db.adapters.mysql.config import build_mysql_client_kwargs
from vertebra.db.cloud import AZURE_MYSQL_SCOPE, AWSRDSIAMTokenProvider, AzureEntraTokenProvider, aws_rds_root_ca_pem
from vertebra.db.cloud.gcp import AsyncCloudSQLDialer, CloudSQLConfig, SyncCloudSQLDialer
from vertebra.typing import ImproperConfigurationError


def test_mysql_config_dsn_parsing_and_redaction() -> None:
    """Verify MySQLConfig parses URL parameters, validates inputs, and redacts secrets in repr."""
    cfg = MySQLConfig.from_url(
        "mysql+vtb://usr:super-secret@db.internal:3307/appdb?charset=utf8mb4&autocommit=true&ssl_mode=verify-ca&statement_cache_capacity=64",
        min_size=2,
        max_size=5,
        iam_auth_options={"access_token": "oauth-secret-token"},
    )
    params = cfg.parse_dsn_params_sync()
    assert params["host"] == "db.internal"
    assert params["port"] == 3307
    assert params["user"] == "usr"
    assert params["password"] == "super-secret"
    assert params["database"] == "appdb"
    assert params["charset"] == "utf8mb4"
    assert params["autocommit"] is True
    assert params["ssl_mode"] == "verify-ca"
    assert params["statement_cache_size"] == 64

    rendered = repr(cfg)
    assert "super-secret" not in rendered
    assert "oauth-secret-token" not in rendered
    assert "***" in rendered

    plain_cfg = MySQLConfig(dsn="mysql://localhost/testdb")
    plain_params = plain_cfg.parse_dsn_params_sync()
    assert plain_params["host"] == "localhost"
    assert plain_params["port"] == 3306
    assert plain_params["user"] == "root"
    assert plain_params["password"] == ""
    assert plain_params["database"] == "testdb"
    assert plain_params["autocommit"] is True


@pytest.mark.parametrize(
    ("kwargs", "match_pattern"),
    [
        ({"port": 0}, "port"),
        ({"port": 70000}, "port"),
        ({"host": "bad\x00host"}, "NUL"),
        ({"user": "bad\x00user"}, "NUL"),
        ({"database": "bad\x00db"}, "NUL"),
        ({"ssl_mode": "invalid-mode"}, "ssl_mode"),
        ({"min_size": 0}, "min_size"),
        ({"min_size": 5, "max_size": 2}, "max_size"),
        ({"statement_cache_size": -1}, "statement_cache_size"),
    ],
)
def test_mysql_config_validation_rejects_invalid_inputs(
    kwargs: dict[str, Any],
    match_pattern: str,
) -> None:
    """Verify MySQLConfig and SyncMySQLClient validate port bounds, NUL bytes, SSL mode, and pool bounds."""
    with pytest.raises(ValueError, match=match_pattern):
        MySQLConfig(**kwargs)


def test_mysql_cloudsql_and_iam_connect_kwargs_wiring() -> None:
    """Verify MySQLConfig wires Cloud SQL (:3307 mTLS) and IAM auth (:3306 token) into native connect kwargs."""
    cfg = MySQLConfig(
        dsn="mysql://iam-user@10.0.0.8:3307/prod_db",
        cloud_sql_instance="myproj:us-central1:myinst",
        enable_iam_auth=True,
        iam_auth_options={"access_token": "ephemeral-iam-token"},
        min_size=2,
        max_size=6,
    )
    kwargs = build_mysql_connect_kwargs(cfg)
    assert kwargs["host"] == "10.0.0.8"
    assert kwargs["port"] == 3307
    assert kwargs["user"] == "iam-user"
    assert kwargs["database"] == "prod_db"
    assert kwargs["cloud_sql_instance"] == "myproj:us-central1:myinst"
    assert kwargs["enable_iam_auth"] is True
    assert kwargs["pool_min_size"] == 2
    assert kwargs["pool_max_size"] == 6

    sync_dialer = SyncCloudSQLDialer(CloudSQLConfig(instance_connection_name="myproj:us-central1:myinst"))
    async_dialer = AsyncCloudSQLDialer(CloudSQLConfig(instance_connection_name="myproj:us-central1:myinst"))
    sync_drv = SyncMySQLDriver(cfg, dialer=sync_dialer)
    async_drv = AsyncMySQLDriver(cfg, dialer=async_dialer)
    assert sync_drv.dialer is sync_dialer
    assert async_drv.dialer is async_dialer


async def test_mysql_parse_dsn_params_async_avoids_sync_iam_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify parse_dsn_params_async awaits resolve_iam_password_async without blocking on sync resolution."""
    cfg = MySQLConfig(dsn="mysql://localhost:3306/app", enable_iam_auth=True)

    def _fail_sync(_self: MySQLConfig, *, force_refresh: bool = False) -> str | None:
        msg = f"sync IAM resolution called during async parse_dsn_params_async ({force_refresh})"
        raise AssertionError(msg)

    monkeypatch.setattr(MySQLConfig, "resolve_iam_password_sync", _fail_sync)
    monkeypatch.setattr(MySQLConfig, "resolve_iam_password_async", AsyncMock(return_value="async-iam-token"))
    params = await cfg.parse_dsn_params_async()
    assert params["password"] == "async-iam-token"


@pytest.mark.parametrize(
    ("ssl_mode", "ca_form", "server_identity", "trusted_identity", "handshake_completes"),
    [
        ("verify-full", "inline", "loopback", "loopback", True),
        ("verify-full", "inline_padded", "loopback", "loopback", True),
        ("verify-full", "path", "loopback", "loopback", True),
        ("verify-ca", "inline", "loopback", "loopback", True),
        ("require", "inline", "loopback", "loopback", True),
        ("require", "inline", "loopback", "rds_bundle", True),
        ("verify-full", "inline", "loopback", "foreign", False),
        ("verify-full", "path", "loopback", "foreign", False),
        ("verify-ca", "inline", "loopback", "foreign", False),
        ("verify-full", "inline", "wrong_name", "wrong_name", False),
        ("verify-full", "inline", "loopback", "rds_bundle", False),
    ],
)
def test_mysql_tls_handshake_with_inline_and_path_ssl_ca(
    mysql_tls_credentials: dict[str, tuple[str, str]],
    tmp_path: Path,
    ssl_mode: str,
    ca_form: str,
    server_identity: str,
    trusted_identity: str,
    handshake_completes: bool,
) -> None:
    """Verify inline PEM and file-path `ssl_ca` values complete or reject a real loopback TLS handshake."""
    server_cert, server_key = mysql_tls_credentials[server_identity]
    trusted_cert = (
        aws_rds_root_ca_pem() if trusted_identity == "rds_bundle" else mysql_tls_credentials[trusted_identity][0]
    )
    if ca_form == "path":
        ca_file = tmp_path / "ca.pem"
        ca_file.write_text(trusted_cert, encoding="utf-8")
        ssl_ca = str(ca_file)
    elif ca_form == "inline_padded":
        ssl_ca = f"\n  {trusted_cert}"
    else:
        ssl_ca = trusted_cert

    srv = _MySQLTlsLoopbackServer(server_cert, server_key)
    try:
        cfg = MySQLConfig(
            host="127.0.0.1",
            port=srv.port,
            user="tls_user",
            password="test-token-placeholder",
            database="vtb",
            ssl_mode=ssl_mode,
            ssl_ca=ssl_ca,
            connect_timeout=5.0,
        )
        kwargs = build_mysql_client_kwargs(cfg)
        assert kwargs["ssl_mode"] == ssl_mode
        assert kwargs["ssl_ca"] == ssl_ca
        driver = SyncMySQLDriver(cfg)
        try:
            with pytest.raises(DatabaseError) as exc_info:
                driver.connect()
                driver.ping()
        finally:
            driver.close()
    finally:
        srv.close()

    detail = str(exc_info.value)
    assert "File name too long" not in detail
    assert "ssl_request" in srv.events
    if handshake_completes:
        assert "tls_established" in srv.events
        assert "login:tls_user" in srv.events
        assert "Access denied" in detail
    else:
        assert not any(event.startswith("login:") for event in srv.events)
        assert "Access denied" not in detail


def test_mysql_config_token_provider_redaction_and_ssl_defaults() -> None:
    """Verify MySQLConfig redacts RDS credentials, defaults TLS to verify-full, and preserves explicit ssl_mode."""
    provider = AWSRDSIAMTokenProvider(
        endpoint_host="db.example.us-east-1.rds.amazonaws.com",
        port=3306,
        region="us-east-1",
        username="iam_user",
        access_key_id="AKIAEXAMPLEKEY1234",
        secret_access_key="test-secret-key-placeholder",
        session_token="test-session-placeholder",
        clock=lambda: 1_794_873_600.0,
    )
    cfg = MySQLConfig(
        dsn="mysql://iam_user:inline-secret@db.example.us-east-1.rds.amazonaws.com:3306/appdb",
        token_provider=provider,
    )
    assert cfg.ssl_mode is None
    assert cfg.canonical_ssl_mode == "verify-full"
    params = cfg.parse_dsn_params_sync()
    assert params["ssl_mode"] == "verify-full"
    expected_token = provider.resolve_sync()
    assert params["password"] == expected_token
    assert "X-Amz-Signature=" in expected_token

    for rendered in (repr(cfg), repr(SyncMySQLDriver(cfg)), repr(AsyncMySQLDriver(cfg))):
        assert "inline-secret" not in rendered
        assert "AKIAEXAMPLEKEY1234" not in rendered
        assert "test-secret-key-placeholder" not in rendered
        assert "test-session-placeholder" not in rendered
        assert "X-Amz-Signature" not in rendered
        assert "AWSRDSIAMTokenProvider" in rendered

    explicit_verify = MySQLConfig.from_url(
        "mysql://iam_user@db.example.us-east-1.rds.amazonaws.com:3306/appdb?ssl_mode=verify-ca",
        token_provider=provider,
    )
    assert explicit_verify.canonical_ssl_mode == "verify-ca"
    assert explicit_verify.parse_dsn_params_sync()["ssl_mode"] == "verify-ca"

    explicit_disable = MySQLConfig(
        dsn="mysql://iam_user@127.0.0.1:3306/appdb?ssl_mode=disable",
        token_provider=provider,
    )
    assert explicit_disable.parse_dsn_params_sync()["ssl_mode"] == "disable"

    other_provider = AWSRDSIAMTokenProvider(
        endpoint_host="db2.example.us-east-1.rds.amazonaws.com",
        port=3306,
        region="us-east-1",
        username="iam_user",
        access_key_id="AKIAEXAMPLEKEY1234",
        secret_access_key="test-secret-key-placeholder",
        clock=lambda: 1_794_873_600.0,
    )
    assert cfg.ssl_ca is None
    assert cfg.effective_ssl_ca == aws_rds_root_ca_pem()
    assert build_mysql_client_kwargs(cfg)["ssl_ca"] == aws_rds_root_ca_pem()
    assert explicit_disable.ssl_ca is None
    assert explicit_disable.effective_ssl_ca is None
    assert cfg.pool_key() != MySQLConfig(dsn=cfg.dsn, token_provider=other_provider).pool_key()


@pytest.mark.parametrize(
    ("explicit_scope", "expected_scope"),
    [
        (None, AZURE_MYSQL_SCOPE),
        ("https://custom.mysql.example/.default", "https://custom.mysql.example/.default"),
    ],
)
async def test_mysql_config_azure_entra_default_scope_injection(
    explicit_scope: str | None,
    expected_scope: str,
) -> None:
    """Verify MySQLConfig auto-injects AZURE_MYSQL_SCOPE directly on unscoped AzureEntraTokenProvider."""
    seen_scopes: list[str] = []

    def _fetch(scope: str) -> dict[str, Any]:
        seen_scopes.append(scope)
        return {"access_token": f"test-token-placeholder-{scope}", "expires_in": 600}

    provider = AzureEntraTokenProvider(
        tenant_id="contoso.onmicrosoft.com",
        client_id="mysql-client",
        client_secret="test-token-placeholder-secret",
        scope=explicit_scope,
        fetcher=_fetch,
        clock=lambda: 1000.0,
    )
    cfg = MySQLConfig(
        dsn="mysql://entra_user@contoso.mysql.database.azure.com:3306/appdb",
        token_provider=provider,
    )
    assert isinstance(cfg.token_provider, AzureEntraTokenProvider)
    assert cfg.token_provider.scope == expected_scope
    assert cfg.canonical_ssl_mode == "verify-full"
    assert cfg.ssl_ca is None
    assert cfg.resolve_iam_password_sync() == f"test-token-placeholder-{expected_scope}"
    assert await cfg.resolve_iam_password_async(force_refresh=True) == f"test-token-placeholder-{expected_scope}"
    assert cfg.parse_dsn_params_sync()["password"] == f"test-token-placeholder-{expected_scope}"
    assert seen_scopes == [expected_scope, expected_scope]


@pytest.mark.parametrize("provider_kind", ["aws_rds", "azure_entra"])
@pytest.mark.parametrize(
    ("host_literal", "is_loopback"),
    [
        ("db.example.us-east-1.rds.amazonaws.com", False),
        ("10.0.0.15", False),
        ("127.0.0.1", True),
        ("localhost", True),
        ("[::1]", True),
    ],
)
def test_mysql_cloud_auth_rds_ca_attachment_and_remote_tls_enforcement(
    provider_kind: str,
    host_literal: str,
    is_loopback: bool,
) -> None:
    """Verify MySQLConfig blocks remote ssl_mode='disable', attaches RDS Root CAs, and allows loopback plaintext."""
    provider: Any
    if provider_kind == "aws_rds":
        provider = AWSRDSIAMTokenProvider(
            endpoint_host="db.example.us-east-1.rds.amazonaws.com",
            port=3306,
            region="us-east-1",
            username="iam_user",
            access_key_id="test-token-placeholder-akid",
            secret_access_key="test-token-placeholder-secret",
            clock=lambda: 1_794_873_600.0,
        )
    else:
        provider = AzureEntraTokenProvider(
            fetcher=lambda scope: {"access_token": f"test-token-placeholder-{scope}", "expires_in": 600},
            clock=lambda: 1000.0,
        )

    disabled_dsn = f"mysql://iam_user@{host_literal}:3306/appdb?ssl_mode=disable"
    default_dsn = f"mysql://iam_user@{host_literal}:3306/appdb"

    if not is_loopback:
        with pytest.raises(ImproperConfigurationError, match="ssl_mode='disable'"):
            MySQLConfig(dsn=disabled_dsn, token_provider=provider)
        with pytest.raises(ImproperConfigurationError, match="ssl_mode='disable'"):
            MySQLConfig(host=host_literal, ssl_mode="disable", token_provider=provider)
        with pytest.raises(ImproperConfigurationError, match="ssl_mode='disable'"):
            MySQLConfig.from_url(disabled_dsn, token_provider=provider)

        remote_cfg = MySQLConfig(dsn=default_dsn, token_provider=provider)
        assert remote_cfg.canonical_ssl_mode == "verify-full"
        assert build_mysql_connect_kwargs(remote_cfg)["ssl_mode"] == "verify-full"
        if provider_kind == "aws_rds":
            assert remote_cfg.ssl_ca is None
            assert remote_cfg.effective_ssl_ca == aws_rds_root_ca_pem()
            assert build_mysql_connect_kwargs(remote_cfg)["ssl_ca"] == aws_rds_root_ca_pem()
            custom_ca = "-----BEGIN CERTIFICATE-----\nMIIB+TCCAWACCQD=\n-----END CERTIFICATE-----\n"
            custom_cfg = MySQLConfig(dsn=default_dsn, ssl_ca=custom_ca, token_provider=provider)
            assert custom_cfg.ssl_ca == custom_ca
            assert custom_cfg.effective_ssl_ca == custom_ca
        else:
            assert remote_cfg.ssl_ca is None
            assert remote_cfg.effective_ssl_ca is None
    else:
        local_cfg = MySQLConfig(dsn=disabled_dsn, token_provider=provider)
        assert local_cfg.parse_dsn_params_sync()["ssl_mode"] == "disable"
        assert local_cfg.ssl_ca is None


class _StaticMySQLTokenProvider:
    """Non-cloud `DatabaseTokenProvider` fixture returning a static placeholder token."""

    def resolve_sync(self, *, force_refresh: bool = False) -> str:
        _ = force_refresh
        return "test-token-placeholder"

    async def resolve_async(self, *, force_refresh: bool = False) -> str:
        _ = force_refresh
        return "test-token-placeholder"

    def invalidate(self) -> None:
        return None


def _mysql_token_provider(provider_kind: str) -> Any:
    """Build a deterministic AWS RDS, Azure Entra, or static token provider for SSL-mode tests."""
    if provider_kind == "aws_rds":
        return AWSRDSIAMTokenProvider(
            endpoint_host="db.example.us-east-1.rds.amazonaws.com",
            port=3306,
            region="us-east-1",
            username="iam_user",
            access_key_id="test-token-placeholder-akid",
            secret_access_key="test-token-placeholder-secret",
            clock=lambda: 1_794_873_600.0,
        )
    if provider_kind == "azure_entra":
        return AzureEntraTokenProvider(
            fetcher=lambda scope: {"access_token": f"test-token-placeholder-{scope}", "expires_in": 600},
            clock=lambda: 1000.0,
        )
    if provider_kind == "static":
        return _StaticMySQLTokenProvider()
    return None


@pytest.mark.parametrize("provider_kind", ["aws_rds", "azure_entra", "static", "none"])
@pytest.mark.parametrize(
    ("config_kwargs", "target_kind"),
    [
        ({"dsn": "mysql://iam_user@db.example.us-east-1.rds.amazonaws.com:3306/appdb"}, "remote"),
        ({"dsn": "mysql://iam_user@10.0.0.15:3306/appdb"}, "remote"),
        ({"host": "db.example.us-east-1.rds.amazonaws.com", "user": "iam_user"}, "remote"),
        ({"dsn": "mysql://iam_user@127.0.0.1:3306/appdb"}, "local"),
        ({"dsn": "mysql://iam_user@localhost:3306/appdb"}, "local"),
        ({"dsn": "mysql://iam_user@[::1]:3306/appdb"}, "local"),
        ({"host": "127.0.0.1", "user": "iam_user"}, "local"),
        ({"host": "db.example.internal", "unix_socket": "/var/run/mysqld/mysqld.sock"}, "local"),
        ({"dsn": "mysql://iam_user@db.example.internal/appdb?unix_socket=/var/run/mysqld/mysqld.sock"}, "local"),
        ({"host": "db.example.internal", "cloud_sql_instance": "proj:us-central1:inst"}, "local"),
    ],
)
def test_mysql_default_ssl_mode_by_provider_and_target(
    provider_kind: str,
    config_kwargs: dict[str, Any],
    target_kind: str,
) -> None:
    """Verify the unset `ssl_mode` resolves to verify-full only for cloud IAM providers on remote targets."""
    provider = _mysql_token_provider(provider_kind)
    is_cloud = provider_kind in {"aws_rds", "azure_entra"}
    if provider is None:
        expected_mode = "prefer"
    elif is_cloud and target_kind == "remote":
        expected_mode = "verify-full"
    else:
        expected_mode = "require"

    cfg = MySQLConfig(token_provider=provider, **config_kwargs)

    assert cfg.ssl_mode is None
    assert cfg.explicit_ssl_mode is None
    assert cfg.canonical_ssl_mode == expected_mode
    assert cfg.parse_dsn_params_sync()["ssl_mode"] == expected_mode
    assert build_mysql_connect_kwargs(cfg)["ssl_mode"] == expected_mode
    assert build_mysql_client_kwargs(cfg)["ssl_mode"] == expected_mode
    assert build_mysql_client_kwargs(cfg, "test-token-placeholder")["ssl_mode"] == expected_mode
    assert f"ssl_mode={expected_mode!r}" in repr(cfg)
    assert expected_mode in cfg.pool_key()
    expected_ca = aws_rds_root_ca_pem() if provider_kind == "aws_rds" and target_kind == "remote" else None
    assert cfg.ssl_ca is None
    assert cfg.effective_ssl_ca == expected_ca
    assert build_mysql_connect_kwargs(cfg)["ssl_ca"] == expected_ca
    assert build_mysql_client_kwargs(cfg)["ssl_ca"] == expected_ca
    assert build_mysql_client_kwargs(cfg, "test-token-placeholder")["ssl_ca"] == expected_ca


@pytest.mark.parametrize("provider_kind", ["aws_rds", "azure_entra"])
@pytest.mark.parametrize(
    ("dsn", "expected_mode"),
    [
        ("cloudsql://proj:us-central1:inst/appdb", "require"),
        ("cloudsql://proj:us-central1:inst/appdb?ssl_mode=disable", "disable"),
    ],
)
def test_mysql_cloud_iam_cloudsql_dsn_keeps_local_ssl_mode_rules(
    provider_kind: str,
    dsn: str,
    expected_mode: str,
) -> None:
    """Verify `cloudsql://` DSNs are never treated as remote cloud IAM targets."""
    cfg = MySQLConfig(dsn=dsn, token_provider=_mysql_token_provider(provider_kind))
    assert cfg.canonical_ssl_mode == expected_mode
    assert cfg.ssl_ca is None
    assert cfg.cloud_sql_instance == "proj:us-central1:inst"
    assert expected_mode in cfg.pool_key()
    assert "proj:us-central1:inst" in cfg.pool_key()
    params = cfg.parse_dsn_params_sync()
    assert params["ssl_mode"] == expected_mode
    assert params["cloud_sql_instance"] == "proj:us-central1:inst"
    core_kwargs = MySQLCore.build_connect_kwargs(cfg)
    assert core_kwargs["ssl_mode"] == expected_mode
    assert core_kwargs["ssl_ca"] is None
    assert core_kwargs["cloud_sql_instance"] == "proj:us-central1:inst"
    client_kwargs = build_mysql_client_kwargs(cfg)
    assert client_kwargs["ssl_mode"] == expected_mode
    assert client_kwargs["ssl_ca"] is None
    assert client_kwargs["cloud_sql_instance"] == "proj:us-central1:inst"


@pytest.mark.parametrize("use_from_url", [False, True])
@pytest.mark.parametrize(
    (
        "dsn",
        "extra_kwargs",
        "expected_instance",
        "expected_user",
        "expected_password",
        "expected_database",
        "expected_ssl_mode",
        "expected_from_url_iam",
    ),
    [
        (
            "cloudsql://proj:us-central1:inst/appdb",
            {},
            "proj:us-central1:inst",
            "root",
            "",
            "appdb",
            "prefer",
            False,
        ),
        (
            "cloudsql://example.com:proj:us-central1:inst/appdb",
            {},
            "example.com:proj:us-central1:inst",
            "root",
            "",
            "appdb",
            "prefer",
            False,
        ),
        (
            "CLOUDSQL://proj:us-central1:inst/appdb",
            {},
            "proj:us-central1:inst",
            "root",
            "",
            "appdb",
            "prefer",
            False,
        ),
        (
            "cloudsql://proj:us-central1:inst?enable_iam_auth=true&ssl_mode=verify-ca",
            {"iam_auth_options": {"access_token": "test-token-placeholder"}},
            "proj:us-central1:inst",
            "root",
            "",
            "vertebra",
            "verify-ca",
            True,
        ),
        (
            "cloudsql://proj:us-central1:inst/",
            {},
            "proj:us-central1:inst",
            "root",
            "",
            "vertebra",
            "prefer",
            False,
        ),
        (
            "cloudsql://alice%40corp.test:p%3As%40w%2Bd%2F1@proj:us-central1:inst/my%20db#frag",
            {},
            "proj:us-central1:inst",
            "alice@corp.test",
            "p:s@w+d/1",
            "my db",
            "prefer",
            False,
        ),
        (
            "cloudsql://alice:@proj:us-central1:inst/appdb",
            {"password": "fallback"},
            "proj:us-central1:inst",
            "alice",
            "",
            "appdb",
            "prefer",
            False,
        ),
        (
            "cloudsql://alice@proj:us-central1:inst/appdb",
            {"password": "fallback"},
            "proj:us-central1:inst",
            "alice",
            "fallback",
            "appdb",
            "prefer",
            False,
        ),
    ],
)
def test_mysql_cloudsql_dsn_valid_matrix(
    use_from_url: bool,
    dsn: str,
    extra_kwargs: dict[str, Any],
    expected_instance: str,
    expected_user: str,
    expected_password: str,
    expected_database: str,
    expected_ssl_mode: str,
    expected_from_url_iam: bool,
) -> None:
    """Verify valid `cloudsql://` DSNs work across construction, pool keys, dialer config, and connect kwargs."""
    cfg = MySQLConfig.from_url(dsn, **extra_kwargs) if use_from_url else MySQLConfig(dsn=dsn, **extra_kwargs)
    expected_iam = expected_from_url_iam if use_from_url else False

    assert cfg.cloud_sql_instance == expected_instance
    assert cfg.enable_iam_auth is expected_iam
    assert cfg.canonical_ssl_mode == expected_ssl_mode
    assert cfg.pool_key() == (
        "mysql",
        "localhost",
        3306,
        expected_database,
        expected_user,
        expected_ssl_mode,
        expected_instance,
    )
    assert cfg.to_cloud_dialer_config() == CloudSQLConfig(
        instance_connection_name=expected_instance,
        enable_iam_auth=expected_iam,
    )

    params = cfg.parse_dsn_params_sync()
    assert params["host"] == "localhost"
    assert params["port"] == 3306
    assert params["user"] == expected_user
    assert params["password"] == ("test-token-placeholder" if expected_iam else expected_password)
    assert params["database"] == expected_database
    assert params["ssl_mode"] == expected_ssl_mode
    assert params["cloud_sql_instance"] == expected_instance

    core_kwargs = MySQLCore.build_connect_kwargs(cfg)
    assert core_kwargs["host"] == "localhost"
    assert core_kwargs["port"] == 3306
    assert core_kwargs["user"] == expected_user
    assert core_kwargs["database"] == expected_database
    assert core_kwargs["ssl_mode"] == expected_ssl_mode
    assert core_kwargs["cloud_sql_instance"] == expected_instance
    assert core_kwargs["enable_iam_auth"] is expected_iam

    client_kwargs = build_mysql_client_kwargs(cfg)
    assert client_kwargs["host"] == "localhost"
    assert client_kwargs["port"] == 3306
    assert client_kwargs["user"] == expected_user
    assert client_kwargs["database"] == expected_database
    assert client_kwargs["ssl_mode"] == expected_ssl_mode
    assert client_kwargs["cloud_sql_instance"] == expected_instance
    assert client_kwargs["enable_iam_auth"] is expected_iam


def test_mysql_cloudsql_explicit_4part_and_matching_instance() -> None:
    """Verify explicit 4-part `cloud_sql_instance` and matching explicit/DSN instances succeed with stable pool keys."""
    tcp_cfg = MySQLConfig(
        dsn="mysql://root@localhost:3306/appdb",
        cloud_sql_instance="example.com:proj:us-central1:inst",
    )
    assert tcp_cfg.cloud_sql_instance == "example.com:proj:us-central1:inst"
    dialer_cfg = tcp_cfg.to_cloud_dialer_config()
    assert dialer_cfg is not None
    assert dialer_cfg.instance_connection_name == "example.com:proj:us-central1:inst"

    matching_cfg = MySQLConfig(
        dsn="cloudsql://proj:us-central1:inst/appdb",
        cloud_sql_instance="proj:us-central1:inst",
    )
    upper_cfg = MySQLConfig(dsn="CLOUDSQL://proj:us-central1:inst/appdb")
    query_match_cfg = MySQLConfig.from_url(
        "cloudsql://proj:us-central1:inst/appdb?cloud_sql_instance=proj:us-central1:inst"
    )
    assert matching_cfg.pool_key() == upper_cfg.pool_key() == query_match_cfg.pool_key()


@pytest.mark.parametrize(
    ("use_from_url", "dsn", "extra_kwargs", "match_pattern"),
    [
        (
            False,
            "cloudsql://proj:us-central1:inst/appdb",
            {"cloud_sql_instance": "other:us-central1:inst"},
            "Conflicting Cloud SQL instance",
        ),
        (
            False,
            "cloudsql://proj:us-central1:inst/appdb?cloud_sql_instance=other:us-central1:inst",
            {},
            "Conflicting Cloud SQL instance",
        ),
        (
            True,
            "cloudsql://proj:us-central1:inst/appdb?cloud_sql_instance=other:us-central1:inst",
            {},
            "Conflicting Cloud SQL instance",
        ),
        (
            False,
            "cloudsql://proj:us-central1:inst/appdb?cloudsql_instance=other:us-central1:inst",
            {},
            "Conflicting Cloud SQL instance",
        ),
        (
            False,
            "cloudsql://proj:us-central1:inst/appdb?cloud_sql_instance=proj:us-central1:inst&cloud_sql_instance=other:us-central1:inst",
            {},
            "Conflicting Cloud SQL instance",
        ),
        (
            False,
            "cloudsql://proj:us-central1:inst/appdb?ssl_mode=bogus",
            {},
            "Unsupported MySQL ssl_mode",
        ),
        (
            False,
            "cloudsql://proj:us-central1:inst/appdb?ssl_mode=require&ssl_mode=bogus",
            {},
            "Unsupported MySQL ssl_mode",
        ),
        (False, "cloudsql://", {}, "Invalid Cloud SQL instance"),
        (False, "cloudsql:///appdb", {}, "Invalid Cloud SQL instance"),
        (False, "cloudsql://alice@", {}, "Invalid Cloud SQL instance"),
        (False, "cloudsql://a:b/db", {}, "Invalid Cloud SQL instance"),
        (False, "cloudsql://a:b:c:d:e/db", {}, "Invalid Cloud SQL instance"),
        (False, "cloudsql://a::c/db", {}, "Invalid Cloud SQL instance"),
        (False, "cloudsql://proj:us-central1:inst/memory", {}, "in-memory"),
        (False, "cloudsql://proj:us-central1:inst/%3Amemory%3A", {}, "in-memory"),
        (False, "cloudsql://user%00bad@proj:us-central1:inst/appdb", {}, "NUL"),
        (False, "cloudsql://user:pass%00bad@proj:us-central1:inst/appdb", {}, "NUL"),
        (False, "cloudsql://proj:us-central1:inst/db%00bad", {}, "NUL"),
    ],
)
def test_mysql_cloudsql_dsn_rejects_invalid_and_conflicting_inputs(
    use_from_url: bool,
    dsn: str,
    extra_kwargs: dict[str, Any],
    match_pattern: str,
) -> None:
    """Verify invalid or conflicting `cloudsql://` DSNs raise `ImproperConfigurationError`."""
    with pytest.raises(ImproperConfigurationError, match=match_pattern):
        if use_from_url:
            MySQLConfig.from_url(dsn, **extra_kwargs)
        else:
            MySQLConfig(dsn=dsn, **extra_kwargs)


@pytest.mark.parametrize("provider_kind", ["aws_rds", "azure_entra"])
@pytest.mark.parametrize("source", ["field", "dsn", "from_url", "field_and_dsn"])
@pytest.mark.parametrize(
    ("mode_literal", "expected_mode"),
    [
        ("disable", None),
        ("disabled", None),
        ("off", None),
        ("prefer", None),
        ("preferred", None),
        ("PREFERRED", None),
        ("require", "require"),
        ("required", "require"),
        ("verify-ca", "verify-ca"),
        ("verify_ca", "verify-ca"),
        ("verify-full", "verify-full"),
        ("verify_identity", "verify-full"),
    ],
)
def test_mysql_cloud_iam_explicit_ssl_mode_on_remote_target(
    provider_kind: str,
    source: str,
    mode_literal: str,
    expected_mode: str | None,
) -> None:
    """Verify remote cloud IAM configs reject plaintext-capable explicit modes and keep deliberate TLS modes."""
    provider = _mysql_token_provider(provider_kind)
    base_dsn = "mysql://iam_user@db.example.us-east-1.rds.amazonaws.com:3306/appdb"
    query_dsn = f"{base_dsn}?ssl_mode={mode_literal}"

    def _build() -> MySQLConfig:
        if source == "field":
            return MySQLConfig(dsn=base_dsn, ssl_mode=mode_literal, token_provider=provider)
        if source == "dsn":
            return MySQLConfig(dsn=query_dsn, token_provider=provider)
        if source == "from_url":
            return MySQLConfig.from_url(query_dsn, token_provider=provider)
        return MySQLConfig(dsn=query_dsn, ssl_mode="verify-full", token_provider=provider)

    if expected_mode is None:
        with pytest.raises(ImproperConfigurationError, match="requires TLS on remote hosts"):
            _build()
        return

    cfg = _build()
    assert cfg.explicit_ssl_mode == expected_mode
    assert cfg.canonical_ssl_mode == expected_mode
    assert cfg.parse_dsn_params_sync()["ssl_mode"] == expected_mode
    assert build_mysql_connect_kwargs(cfg)["ssl_mode"] == expected_mode
    assert build_mysql_client_kwargs(cfg)["ssl_mode"] == expected_mode


@pytest.mark.parametrize("provider_kind", ["aws_rds", "azure_entra"])
@pytest.mark.parametrize(
    ("config_kwargs", "expected_mode"),
    [
        ({"dsn": "mysql://iam_user@127.0.0.1:3306/appdb?ssl_mode=disable"}, "disable"),
        ({"dsn": "mysql://iam_user@127.0.0.1:3306/appdb?ssl_mode=preferred"}, "prefer"),
        ({"host": "localhost", "ssl_mode": "disable"}, "disable"),
        ({"host": "localhost", "ssl_mode": "prefer"}, "prefer"),
        ({"host": "db.example.internal", "unix_socket": "/tmp/mysql.sock", "ssl_mode": "disable"}, "disable"),
        (
            {"host": "db.example.internal", "cloud_sql_instance": "proj:us-central1:inst", "ssl_mode": "prefer"},
            "prefer",
        ),
    ],
)
def test_mysql_cloud_iam_explicit_ssl_mode_on_local_target(
    provider_kind: str,
    config_kwargs: dict[str, Any],
    expected_mode: str,
) -> None:
    """Verify loopback, unix-socket, and Cloud SQL targets keep explicit plaintext-capable modes."""
    cfg = MySQLConfig(token_provider=_mysql_token_provider(provider_kind), **config_kwargs)
    assert cfg.canonical_ssl_mode == expected_mode
    assert build_mysql_client_kwargs(cfg)["ssl_mode"] == expected_mode
    assert cfg.ssl_ca is None


@pytest.mark.parametrize("provider_kind", ["aws_rds", "azure_entra"])
def test_mysql_cloud_iam_default_ssl_mode_is_recomputed_for_new_target(provider_kind: str) -> None:
    """Verify a loopback default never follows a config rebuilt for a remote host, and the reverse."""
    provider = _mysql_token_provider(provider_kind)
    local_cfg = MySQLConfig(dsn="mysql://iam_user@127.0.0.1:3306/appdb", token_provider=provider)
    assert local_cfg.canonical_ssl_mode == "require"

    remote_cfg = msgspec.structs.replace(local_cfg, dsn="mysql://iam_user@db.example.internal:3306/appdb")
    assert remote_cfg.canonical_ssl_mode == "verify-full"
    assert build_mysql_client_kwargs(remote_cfg)["ssl_mode"] == "verify-full"

    sync_driver = SyncMySQLDriver(local_cfg, dsn="mysql://iam_user@db.example.internal:3306/appdb")
    async_driver = AsyncMySQLDriver(local_cfg, dsn="mysql://iam_user@db.example.internal:3306/appdb")
    assert sync_driver.config.canonical_ssl_mode == "verify-full"
    assert async_driver.config.canonical_ssl_mode == "verify-full"

    back_local = msgspec.structs.replace(remote_cfg, dsn="mysql://iam_user@localhost:3306/appdb")
    assert back_local.canonical_ssl_mode == "require"

    with pytest.raises(ImproperConfigurationError, match="requires TLS on remote hosts"):
        msgspec.structs.replace(
            MySQLConfig(host="127.0.0.1", ssl_mode="prefer", token_provider=provider),
            host="db.example.internal",
        )


@pytest.mark.parametrize("value", ["compatible", " Compatible "])
def test_mysql_config_accepts_compatible_tls_profile(value: str) -> None:
    """`MySQLConfig` accepts the compatible TLS profile and forwards it to the native client kwargs."""
    cfg = MySQLConfig(dsn="mysql://app@db.internal:3306/app", ssl_mode="require", tls_profile=value)
    assert cfg.tls_profile == "compatible"
    assert MySQLCore.build_connect_kwargs(cfg)["tls_profile"] == "compatible"
    assert MySQLConfig.from_url("mysql://app@db.internal:3306/app?tls_profile=compatible").tls_profile == "compatible"


@pytest.mark.parametrize(
    ("kwargs", "match_pattern"),
    [
        ({"tls_profile": "modern"}, "expected `compatible` or `strict`"),
        ({"tls_profile": "strict"}, "not available for the MySQL and MariaDB driver"),
        ({"tls_profile": "strict", "ssl_mode": "disable"}, "not available for the MySQL and MariaDB driver"),
        ({"tls_profile": "strict", "ssl_mode": "require"}, "not available for the MySQL and MariaDB driver"),
        ({"tls_profile": "strict", "ssl_mode": "verify-full"}, "not available for the MySQL and MariaDB driver"),
    ],
)
def test_mysql_tls_profile_rejects_unknown_and_strict(kwargs: dict[str, Any], match_pattern: str) -> None:
    """`MySQLConfig` and the native client reject an unknown TLS profile and the strict profile."""
    with pytest.raises(ImproperConfigurationError, match=match_pattern):
        MySQLConfig(dsn="mysql://app@db.internal:3306/app", **kwargs)
    with pytest.raises(ValueError, match=match_pattern):
        SyncMySQLClient(dsn="mysql://app@db.internal:3306/app", **kwargs)


def test_mysql_tls_profile_strict_rejected_from_url() -> None:
    """A `tls_profile=strict` URL parameter is rejected by `MySQLConfig.from_url` and by the native client."""
    url = "mysql://app@db.internal:3306/app?ssl_mode=require&tls_profile=strict"
    with pytest.raises(ImproperConfigurationError, match="not available for the MySQL and MariaDB driver"):
        MySQLConfig.from_url(url)
    with pytest.raises(ValueError, match="not available for the MySQL and MariaDB driver"):
        SyncMySQLClient(dsn=url)


def test_mysql_effective_ssl_ca_recomputes_across_target_replacements_and_preserves_precedence() -> None:
    """Replacing remote targets with loopback, sockets, or Cloud SQL drops/restores derived CA while keeping explicit/DSN CA."""
    aws_provider = _mysql_token_provider("aws_rds")
    azure_provider = _mysql_token_provider("azure_entra")
    bundle = aws_rds_root_ca_pem()

    remote_cfg = MySQLConfig(
        dsn="mysql://iam_user@db.example.us-east-1.rds.amazonaws.com:3306/appdb",
        token_provider=aws_provider,
    )
    assert remote_cfg.ssl_ca is None
    assert remote_cfg.effective_ssl_ca == bundle
    assert build_mysql_connect_kwargs(remote_cfg)["ssl_ca"] == bundle
    assert build_mysql_client_kwargs(remote_cfg)["ssl_ca"] == bundle
    assert build_mysql_client_kwargs(remote_cfg, "pre-resolved-token")["ssl_ca"] == bundle

    readonly_attr = "effective_ssl_ca"
    with pytest.raises(AttributeError):
        setattr(remote_cfg, readonly_attr, "/tmp/other.pem")

    loopback_cfg = msgspec.structs.replace(remote_cfg, dsn="mysql://iam_user@127.0.0.1:3306/appdb")
    assert loopback_cfg.ssl_ca is None
    assert loopback_cfg.effective_ssl_ca is None
    assert build_mysql_connect_kwargs(loopback_cfg)["ssl_ca"] is None
    assert build_mysql_client_kwargs(loopback_cfg)["ssl_ca"] is None
    assert build_mysql_client_kwargs(loopback_cfg, "pre-resolved-token")["ssl_ca"] is None

    restored_remote = msgspec.structs.replace(
        loopback_cfg,
        dsn="mysql://iam_user@db.example.us-east-1.rds.amazonaws.com:3306/appdb",
    )
    assert restored_remote.ssl_ca is None
    assert restored_remote.effective_ssl_ca == bundle
    assert build_mysql_connect_kwargs(restored_remote)["ssl_ca"] == bundle
    assert build_mysql_client_kwargs(restored_remote)["ssl_ca"] == bundle
    assert build_mysql_client_kwargs(restored_remote, "pre-resolved-token")["ssl_ca"] == bundle

    host_remote = MySQLConfig(
        host="db.example.us-east-1.rds.amazonaws.com", user="iam_user", token_provider=aws_provider
    )
    assert host_remote.ssl_ca is None
    assert host_remote.effective_ssl_ca == bundle
    host_local = msgspec.structs.replace(host_remote, host="127.0.0.1")
    assert host_local.effective_ssl_ca is None
    assert build_mysql_client_kwargs(host_local)["ssl_ca"] is None
    assert msgspec.structs.replace(host_local, host="db.example.us-east-1.rds.amazonaws.com").effective_ssl_ca == bundle

    socket_cfg = msgspec.structs.replace(remote_cfg, unix_socket="/var/run/mysqld/mysqld.sock")
    assert socket_cfg.ssl_ca is None
    assert socket_cfg.effective_ssl_ca is None
    assert build_mysql_client_kwargs(socket_cfg)["ssl_ca"] is None

    cloud_sql_cfg = msgspec.structs.replace(remote_cfg, cloud_sql_instance="proj:us-central1:inst")
    assert cloud_sql_cfg.ssl_ca is None
    assert cloud_sql_cfg.effective_ssl_ca is None
    assert build_mysql_client_kwargs(cloud_sql_cfg)["ssl_ca"] is None

    explicit_bundle_cfg = MySQLConfig(
        dsn="mysql://iam_user@db.example.us-east-1.rds.amazonaws.com:3306/appdb",
        ssl_ca=bundle,
        token_provider=aws_provider,
    )
    explicit_bundle_local = msgspec.structs.replace(
        explicit_bundle_cfg,
        dsn="mysql://iam_user@127.0.0.1:3306/appdb",
    )
    assert explicit_bundle_local.ssl_ca == bundle
    assert explicit_bundle_local.effective_ssl_ca == bundle
    assert build_mysql_connect_kwargs(explicit_bundle_local)["ssl_ca"] == bundle
    assert build_mysql_client_kwargs(explicit_bundle_local, "pre-resolved-token")["ssl_ca"] == bundle

    for param_name in ("ssl_ca", "ssl-ca", "sslca"):
        dsn_ca_cfg = MySQLConfig(
            dsn=f"mysql://iam_user@db.example.us-east-1.rds.amazonaws.com:3306/appdb?{param_name}=/etc/custom-ca.pem",
            token_provider=aws_provider,
        )
        assert dsn_ca_cfg.ssl_ca is None
        assert dsn_ca_cfg.effective_ssl_ca == "/etc/custom-ca.pem"
        assert build_mysql_connect_kwargs(dsn_ca_cfg)["ssl_ca"] == "/etc/custom-ca.pem"
        assert build_mysql_client_kwargs(dsn_ca_cfg, "pre-resolved-token")["ssl_ca"] == "/etc/custom-ca.pem"

        override_cfg = msgspec.structs.replace(dsn_ca_cfg, ssl_ca="/etc/explicit-ca.pem")
        assert override_cfg.effective_ssl_ca == "/etc/explicit-ca.pem"
        assert build_mysql_client_kwargs(override_cfg)["ssl_ca"] == "/etc/explicit-ca.pem"

    azure_remote = MySQLConfig(
        dsn="mysql://entra_user@contoso.mysql.database.azure.com:3306/appdb",
        token_provider=azure_provider,
    )
    assert azure_remote.ssl_ca is None
    assert azure_remote.effective_ssl_ca is None
    assert build_mysql_connect_kwargs(azure_remote)["ssl_ca"] is None
    assert build_mysql_client_kwargs(azure_remote, "pre-resolved-token")["ssl_ca"] is None
