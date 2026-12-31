"""Unit tests for MSSQL configuration, URLs, TLS profiles, and Azure Entra authentication."""

from typing import Any, Literal
from urllib.parse import quote

import msgspec
import pytest

import vertebra.db.adapters.mssql._native as mssql_native
from tests._support import settle
from tests._support.sql_adapters.mssql import LoopbackTdsServer
from vertebra._vertebra import (
    InterfaceError,
    OperationalError,
)
from vertebra.db import (
    AsyncCloudSQLDialer,
    CloudSQLConfig,
    DatabaseRegistry,
    SyncCloudSQLDialer,
)
from vertebra.db import dbapi as vertebra_dbapi
from vertebra.db.adapters.mssql import (
    AsyncMSSQLDriver,
    MSSQLConfig,
    MSSQLCore,
    SyncMSSQLDriver,
)
from vertebra.db.adapters.mssql import (
    AzureEntraTokenProvider as MSSQLAzureEntraTokenProvider,
)
from vertebra.db.cloud import AZURE_MSSQL_SCOPE, AzureEntraTokenProvider
from vertebra.typing import ImproperConfigurationError


def test_mssql_config_url_parsing_and_dialer_forwarding() -> None:
    """Verify `MSSQLConfig.from_url` parses query flags and forwards sync and async Cloud SQL dialers."""
    cfg = MSSQLConfig.from_url(
        "sqlserver://app_user:s3cret@sql.internal:1434/analytics"
        "?encrypt=strict&trust_server_certificate=true&application_intent=ReadOnly"
        "&connect_timeout_ms=5000&query_timeout_ms=15000"
        "&cloud_sql_instance=proj:us-central1:mssql-prod&cloudsql_ip_type=PRIVATE&cloudsql_auth_type=IAM"
    )
    assert cfg.host == "sql.internal"
    assert cfg.port == 1434
    assert cfg.database == "analytics"
    assert cfg.user == "app_user"
    assert cfg.password == "s3cret"
    assert cfg.encryption == "strict"
    assert cfg.trust_server_certificate is True
    assert cfg.read_only_intent is True
    assert cfg.connect_timeout_ms == 5000
    assert cfg.query_timeout_ms == 15000
    assert cfg.cloud_sql_instance == "proj:us-central1:mssql-prod"
    assert cfg.cloudsql_ip_type == "PRIVATE"
    assert cfg.cloudsql_auth_type == "IAM"

    reg = DatabaseRegistry()
    sync_drv = cfg.build_sync_driver(reg)
    async_drv = cfg.build_async_driver(reg)
    try:
        assert isinstance(sync_drv, SyncMSSQLDriver)
        assert isinstance(async_drv, AsyncMSSQLDriver)
        assert isinstance(sync_drv.dialer, SyncCloudSQLDialer)
        assert isinstance(async_drv.dialer, AsyncCloudSQLDialer)
    finally:
        sync_drv.close()


@pytest.mark.parametrize(
    ("kwargs", "match_pattern"),
    [
        ({"port": 0}, "port"),
        ({"port": 70000}, "port"),
        ({"host": ""}, "host"),
        ({"host": "bad\x00host"}, "NUL"),
        ({"user": "bad\x00user"}, "NUL"),
        ({"database": "bad\x00db"}, "NUL"),
        ({"encryption": "bogus-mode"}, "encryption"),
        ({"ca_pem": b"not-a-valid-pem"}, "PEM"),
        ({"client_cert_pem": b"not-a-valid-pem"}, "PEM"),
        ({"client_key_pem": b"not-a-valid-pem"}, "PEM"),
    ],
)
def test_mssql_config_in_memory_validation(
    kwargs: dict[str, Any],
    match_pattern: str,
) -> None:
    """Verify `MSSQLConfig` and native `SyncMSSQLClient` reject invalid port, NUL, encryption, and PEM inputs."""
    with pytest.raises(ImproperConfigurationError, match=match_pattern):
        MSSQLConfig(**kwargs)
    with pytest.raises(InterfaceError, match=match_pattern):
        mssql_native.SyncMSSQLClient("mssql://127.0.0.1:1433/master", **kwargs)


def test_mssql_secret_redaction_in_repr() -> None:
    """Verify `MSSQLConfig`, `SyncMSSQLClient`, and `AsyncMSSQLClient` redact passwords in `repr()`."""
    secret = "SuperSecretTdsPassword99"
    cfg = MSSQLConfig.from_url(f"mssql://sa:{secret}@127.0.0.1:1433/appdb?encrypt=optional")
    assert secret not in repr(cfg)
    assert "[REDACTED]" in repr(cfg)

    sync_client = MSSQLCore.create_sync_rust_client(cfg)
    async_client = MSSQLCore.create_async_rust_client(cfg)
    assert secret not in repr(sync_client)
    assert "[REDACTED]" in repr(sync_client)
    assert secret not in repr(async_client)
    assert "[REDACTED]" in repr(async_client)


async def test_mssql_cloudsql_dialer_wiring_to_driver_and_client() -> None:
    """Verify `SyncCloudSQLDialer` and `AsyncCloudSQLDialer` wire instance metadata through to the native client."""
    dialer_cfg = CloudSQLConfig(
        instance_connection_name="proj:us-central1:sqlserver-prod",
        enable_iam_auth=True,
        ip_type="PRIVATE",
    )
    sync_dialer = SyncCloudSQLDialer(dialer_cfg)
    sync_driver = SyncMSSQLDriver("mssql://127.0.0.1:1433/master?encrypt=not_supported", dialer=sync_dialer)
    try:
        assert sync_driver.dialer is sync_dialer
        assert sync_driver.config.cloud_sql_instance == "proj:us-central1:sqlserver-prod"
        assert sync_driver.config.cloudsql_ip_type == "PRIVATE"
        assert sync_driver.config.cloudsql_auth_type == "IAM"
        assert "proj:us-central1:sqlserver-prod" in repr(sync_driver._client)
    finally:
        sync_driver.close()

    async_dialer = AsyncCloudSQLDialer(dialer_cfg)
    async_driver = AsyncMSSQLDriver("mssql://127.0.0.1:1433/master?encrypt=not_supported", dialer=async_dialer)
    try:
        assert async_driver.dialer is async_dialer
        assert async_driver.config.cloud_sql_instance == "proj:us-central1:sqlserver-prod"
        assert async_driver.config.cloudsql_ip_type == "PRIVATE"
        assert async_driver.config.cloudsql_auth_type == "IAM"
        assert "proj:us-central1:sqlserver-prod" in repr(async_driver._client)
    finally:
        await async_driver.close()


@pytest.mark.parametrize(
    ("explicit_scope", "expected_scope"),
    [
        (None, AZURE_MSSQL_SCOPE),
        ("https://custom.database.windows.net/.default", "https://custom.database.windows.net/.default"),
    ],
)
def test_mssql_config_azure_entra_scope_and_redaction(
    explicit_scope: str | None,
    expected_scope: str,
) -> None:
    """Verify `MSSQLConfig` injects `AZURE_MSSQL_SCOPE`, redacts Entra tokens, and rejects blank tokens."""
    seen_scopes: list[str] = []

    def _fetch(scope: str) -> tuple[str, float]:
        seen_scopes.append(scope)
        return (f"test-token-placeholder-{scope}", 5000.0)

    provider = AzureEntraTokenProvider(
        tenant_id="contoso.onmicrosoft.com",
        client_id="mssql-client",
        client_secret="test-client-secret-placeholder",
        scope=explicit_scope,
        fetcher=_fetch,
        clock=lambda: 1000.0,
    )
    cfg = MSSQLConfig(
        dsn="mssql://entra_user@127.0.0.1:1433/appdb?encrypt=not_supported",
        token_provider=provider,
    )
    assert cfg.token_provider.scope == expected_scope

    rendered = repr(cfg)
    assert "AzureEntraTokenProvider" in rendered
    assert "test-client-secret-placeholder" not in rendered

    sync_client = MSSQLCore.create_sync_rust_client(cfg)
    async_client = MSSQLCore.create_async_rust_client(cfg)
    assert seen_scopes == [expected_scope]
    for client_repr in (repr(sync_client), repr(async_client)):
        assert "test-token-placeholder-" not in client_repr
        assert "[REDACTED]" in client_repr

    with pytest.raises(InterfaceError, match="aad_token"):
        mssql_native.SyncMSSQLClient("mssql://127.0.0.1:1433/master", aad_token="   ")
    with pytest.raises(InterfaceError, match="aad_token"):
        mssql_native.AsyncMSSQLClient("mssql://127.0.0.1:1433/master", aad_token="")
    with pytest.raises(InterfaceError, match="aad_token"):
        sync_client.set_aad_token("   ")
    with pytest.raises(InterfaceError, match="aad_token"):
        async_client.set_aad_token(" \t\n ")

    blank_provider = AzureEntraTokenProvider(
        scope=AZURE_MSSQL_SCOPE,
        fetcher=lambda _scope: "   ",
        clock=lambda: 1000.0,
    )
    blank_cfg = MSSQLConfig(
        dsn="mssql://entra_user@127.0.0.1:1433/appdb?encrypt=not_supported",
        token_provider=blank_provider,
    )
    with pytest.raises(ImproperConfigurationError, match="empty"):
        blank_cfg.resolve_aad_token_sync()


def _make_mssql_entra_provider() -> AzureEntraTokenProvider:
    """Build an offline Azure Entra token provider for SQL Server transport-security policy tests."""
    return AzureEntraTokenProvider(
        fetcher=lambda scope: (f"test-token-placeholder-{scope}", 5000.0),
        clock=lambda: 1000.0,
    )


_MSSQL_PLAINTEXT_LOGIN_MODES = [
    "not_supported",
    "disabled",
    "disable",
    "false",
    "off",
    "no",
    "NOT_SUPPORTED",
    "login_only",
    "login-only",
    "prefer",
    "optional",
]


_MSSQL_TLS_LOGIN_MODES = [
    "required",
    "require",
    "true",
    "on",
    "yes",
    "mandatory",
    "strict",
    "verify-full",
    "verify_full",
    "verify-ca",
    "verify_ca",
]


@pytest.mark.parametrize("encryption", _MSSQL_PLAINTEXT_LOGIN_MODES)
@pytest.mark.parametrize(
    "source", ["field", "url_encryption", "url_encrypt", "sqlserver_url", "replace", "dbapi_vtb_url"]
)
def test_mssql_entra_remote_host_rejects_unencrypted_login_modes(encryption: str, source: str) -> None:
    """Verify an Entra token provider on a remote host rejects encryption modes that allow a plaintext login."""
    provider = _make_mssql_entra_provider()
    remote = "entra_user@sql.remote.example:1433/appdb"
    if source == "dbapi_vtb_url":
        with pytest.raises(vertebra_dbapi.InterfaceError, match="encryption") as dbapi_exc:
            vertebra_dbapi.connect(f"mssql+vertebra://{remote}?encryption={encryption}", token_provider=provider)
        assert isinstance(dbapi_exc.value.__cause__, ImproperConfigurationError)
        return
    with pytest.raises(ImproperConfigurationError, match="encryption") as exc_info:
        if source == "field":
            MSSQLConfig(host="sql.remote.example", encryption=encryption, token_provider=provider)
        elif source == "url_encryption":
            MSSQLConfig.from_url(f"mssql://{remote}?encryption={encryption}", token_provider=provider)
        elif source == "url_encrypt":
            MSSQLConfig.from_url(f"mssql://{remote}?encrypt={encryption}", token_provider=provider)
        elif source == "sqlserver_url":
            MSSQLConfig.from_url(f"sqlserver://{remote}?encryption={encryption}", token_provider=provider)
        else:
            msgspec.structs.replace(
                MSSQLConfig(host="sql.remote.example", token_provider=provider),
                encryption=encryption,
            )
    assert "test-token-placeholder" not in str(exc_info.value)


@pytest.mark.parametrize("encryption", ["required", "strict"])
@pytest.mark.parametrize("source", ["field", "url_snake", "url_pascal", "dbapi_vtb_url"])
def test_mssql_entra_remote_host_rejects_trust_server_certificate(encryption: str, source: str) -> None:
    """Verify an Entra token provider on a remote host rejects skipping server certificate verification."""
    provider = _make_mssql_entra_provider()
    remote = f"entra_user@sql.remote.example:1433/appdb?encryption={encryption}"
    if source == "dbapi_vtb_url":
        with pytest.raises(vertebra_dbapi.InterfaceError, match="trust_server_certificate") as dbapi_exc:
            vertebra_dbapi.connect(f"mssql+vertebra://{remote}&trust_server_certificate=true", token_provider=provider)
        assert isinstance(dbapi_exc.value.__cause__, ImproperConfigurationError)
        return
    with pytest.raises(ImproperConfigurationError, match="trust_server_certificate"):
        if source == "field":
            MSSQLConfig(
                host="sql.remote.example",
                encryption=encryption,
                trust_server_certificate=True,
                token_provider=provider,
            )
        elif source == "url_snake":
            MSSQLConfig.from_url(f"mssql://{remote}&trust_server_certificate=true", token_provider=provider)
        else:
            MSSQLConfig.from_url(f"mssql://{remote}&TrustServerCertificate=yes", token_provider=provider)


@pytest.mark.parametrize("encryption", _MSSQL_TLS_LOGIN_MODES)
@pytest.mark.parametrize("host", ["sql.remote.example", "10.0.0.42", "localhost%evil.example.com"])
def test_mssql_entra_remote_host_accepts_verified_tls_modes(encryption: str, host: str) -> None:
    """Verify an Entra token provider on a remote host keeps accepting verified full-session TLS modes."""
    cfg = MSSQLConfig(host=host, encryption=encryption, token_provider=_make_mssql_entra_provider())
    assert cfg.encryption == encryption
    assert cfg.trust_server_certificate is False
    assert cfg.token_provider.scope == AZURE_MSSQL_SCOPE


@pytest.mark.parametrize("encryption", ["not_supported", "off", "login_only", "required"])
@pytest.mark.parametrize("trust_server_certificate", [False, True])
@pytest.mark.parametrize(
    ("host", "with_provider"),
    [
        ("127.0.0.1", True),
        ("localhost", True),
        ("::1", True),
        ("sql.remote.example", False),
    ],
)
def test_mssql_transport_security_unchanged_for_loopback_or_password_auth(
    encryption: str,
    trust_server_certificate: bool,
    host: str,
    with_provider: bool,
) -> None:
    """Verify loopback Entra targets and remote password logins keep every encryption and trust setting."""
    cfg = MSSQLConfig(
        host=host,
        encryption=encryption,
        trust_server_certificate=trust_server_certificate,
        token_provider=_make_mssql_entra_provider() if with_provider else None,
    )
    assert cfg.encryption == encryption
    assert cfg.trust_server_certificate is trust_server_certificate


def test_mssql_entra_token_provider_reexport_and_ropc_doc() -> None:
    """`AzureEntraTokenProvider` is re-exported from `vertebra.db.adapters.mssql` and documents ROPC as unsupported."""
    assert MSSQLAzureEntraTokenProvider is AzureEntraTokenProvider
    doc = AzureEntraTokenProvider.__doc__ or ""
    assert "ActiveDirectoryPassword" in doc
    assert "unsupported" in doc.lower()


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        ({}, "compatible"),
        ({"encryption": "required", "tls_profile": "compatible"}, "compatible"),
        ({"encryption": "strict", "trust_server_certificate": True, "tls_profile": "compatible"}, "compatible"),
        ({"encryption": "strict", "tls_profile": "strict"}, "strict"),
        ({"encryption": "strict", "tls_profile": " Strict "}, "strict"),
        ({"encryption": "verify-full", "tls_profile": "strict"}, "strict"),
    ],
)
def test_mssql_tls_profile_accepted_combinations(kwargs: dict[str, Any], expected: str) -> None:
    """`MSSQLConfig` and the native client accept `strict` when TLS is established before the TDS handshake."""
    cfg = MSSQLConfig(**kwargs)
    assert cfg.tls_profile == expected
    client = MSSQLCore.create_sync_rust_client(cfg)
    try:
        assert client.tls_profile == expected
    finally:
        client.close()


@pytest.mark.parametrize(
    ("kwargs", "match_pattern"),
    [
        ({"tls_profile": "modern"}, "expected `compatible` or `strict`"),
        ({"tls_profile": "strict"}, "cannot be combined with"),
        ({"encryption": "required", "tls_profile": "strict"}, "cannot be combined with"),
        ({"encryption": "optional", "tls_profile": "strict"}, "cannot be combined with"),
        ({"encryption": "not_supported", "tls_profile": "strict"}, "cannot be combined with"),
        (
            {"encryption": "strict", "trust_server_certificate": True, "tls_profile": "strict"},
            "trust_server_certificate",
        ),
    ],
)
def test_mssql_tls_profile_rejected_combinations(kwargs: dict[str, Any], match_pattern: str) -> None:
    """`MSSQLConfig` and the native client reject an unknown profile and `strict` without strict encryption."""
    with pytest.raises(ImproperConfigurationError, match=match_pattern):
        MSSQLConfig(**kwargs)
    with pytest.raises(InterfaceError, match=match_pattern):
        mssql_native.SyncMSSQLClient("mssql://127.0.0.1:1433/master", **kwargs)


def test_mssql_tls_profile_from_url_and_dsn_parameter() -> None:
    """`MSSQLConfig.from_url` and the native DSN parser read the `tls_profile` query parameter."""
    url = "mssql://sa:pw@sql.internal:1433/master?encrypt=strict&tls_profile=strict"
    assert MSSQLConfig.from_url(url).tls_profile == "strict"
    client = mssql_native.SyncMSSQLClient(url)
    try:
        assert client.tls_profile == "strict"
    finally:
        client.close()
    with pytest.raises(InterfaceError, match="encryption mode `strict`"):
        mssql_native.SyncMSSQLClient("mssql://sa:pw@sql.internal:1433/master?encrypt=required&tls_profile=strict")


@pytest.mark.parametrize(
    ("kwargs", "expected_host", "expected_port", "expected_instance"),
    [
        ({}, "127.0.0.1", 1433, None),
        ({"instance_name": "SQLEXPRESS"}, "127.0.0.1", None, "SQLEXPRESS"),
        ({"host": "db\\SQLEXPRESS"}, "db", None, "SQLEXPRESS"),
        ({"host": "db.local\\SQLEXPRESS", "port": 50000}, "db.local", 50000, "SQLEXPRESS"),
        ({"port": 50000, "instance_name": "SQLEXPRESS"}, "127.0.0.1", 50000, "SQLEXPRESS"),
    ],
)
def test_mssql_config_named_instance_constructor(
    kwargs: dict[str, Any],
    expected_host: str,
    expected_port: int | None,
    expected_instance: str | None,
) -> None:
    r"""Verify `MSSQLConfig` defaults port to 1433 only when no instance is set and splits `host\\instance`."""
    cfg = MSSQLConfig(**kwargs)
    assert cfg.host == expected_host
    assert cfg.port == expected_port
    assert cfg.instance_name == expected_instance
    assert f"instance_name={expected_instance!r}" in repr(cfg)


@pytest.mark.parametrize(
    ("url", "expected_host", "expected_port", "expected_instance"),
    [
        ("mssql://sa:pw@db\\SQLEXPRESS/mydb", "db", None, "SQLEXPRESS"),
        ("mssql://sa:pw@db%5CSQLEXPRESS/mydb", "db", None, "SQLEXPRESS"),
        ("mssql://sa:pw@db.local%5cMyInst/mydb", "db.local", None, "MyInst"),
        ("mssql://sa:pw@db/mydb?instance_name=MyInst", "db", None, "MyInst"),
        ("mssql://sa:pw@db:51234/mydb?instance=MyInst", "db", 51234, "MyInst"),
        ("mssql://sa:pw@db.local:14330/mydb?instance_name=SQLEXPRESS", "db.local", 14330, "SQLEXPRESS"),
    ],
)
def test_mssql_config_named_instance_from_url(
    url: str,
    expected_host: str,
    expected_port: int | None,
    expected_instance: str | None,
) -> None:
    """Verify `MSSQLConfig.from_url` preserves instance casing and omits default port for dynamic instances."""
    cfg = MSSQLConfig.from_url(url)
    assert cfg.host == expected_host
    assert cfg.port == expected_port
    assert cfg.instance_name == expected_instance


@pytest.mark.parametrize(
    "kwargs",
    [
        {"host": "db\\"},
        {"host": "\\INST"},
        {"host": "a\\b\\c"},
        {"host": "db\\A", "instance_name": "B"},
        {"instance_name": "A" * 33},
        {"instance_name": "INST;bad"},
        {"instance_name": "INST\x00bad"},
        {"port": True},
        {"port": 0},
        {"port": 70000},
    ],
)
def test_mssql_config_named_instance_rejects_invalid_inputs(kwargs: dict[str, Any]) -> None:
    r"""Verify `MSSQLConfig` rejects malformed `host\\instance`, invalid instance names, and bool/out-of-range ports."""
    with pytest.raises(ImproperConfigurationError):
        MSSQLConfig(**kwargs)


@pytest.mark.parametrize(
    "url",
    [
        "mssql://sa:pw@db%5C/mydb",
        "mssql://sa:pw@%5CINST/mydb",
        "mssql://sa:pw@a%5Cb%5Cc/mydb",
        "mssql://sa:pw@db%5CA/mydb?instance_name=B",
        "mssql://sa:pw@db/mydb?instance_name=A&instance=B",
        f"mssql://sa:pw@db/mydb?instance_name={'X' * 33}",
    ],
)
def test_mssql_config_named_instance_from_url_rejects_invalid_inputs(url: str) -> None:
    """Verify `MSSQLConfig.from_url` rejects malformed authority instances and conflicting query parameters."""
    with pytest.raises(ImproperConfigurationError):
        MSSQLConfig.from_url(url)


def test_mssql_config_pool_key_distinguishes_instances_and_ignores_case() -> None:
    """Verify `MSSQLConfig.pool_key` handles `port=None`, distinguishes instances, and folds instance case."""
    inst1_upper = MSSQLConfig(host="db", instance_name="INST1")
    inst1_lower = MSSQLConfig(host="db", instance_name="inst1")
    inst2 = MSSQLConfig(host="db", instance_name="INST2")
    default_port = MSSQLConfig(host="db", port=1433)

    assert inst1_upper.port is None
    assert inst1_upper.pool_key() == inst1_lower.pool_key()
    assert inst1_upper.pool_key() != inst2.pool_key()
    assert inst1_upper.pool_key() != default_port.pool_key()


@pytest.mark.parametrize(
    "cfg",
    [
        MSSQLConfig(host="db", instance_name="SQLEXPRESS"),
        MSSQLConfig(host="db\\SQLEXPRESS"),
        MSSQLConfig.from_url("mssql://sa:pw@db%5CSQLEXPRESS/mydb"),
    ],
)
async def test_mssql_core_creates_native_clients_for_named_instances(cfg: MSSQLConfig) -> None:
    """Verify `MSSQLCore` constructs real sync and async native clients preserving `port=None` and `instance_name`."""
    sync_client = MSSQLCore.create_sync_rust_client(cfg)
    try:
        assert sync_client.host == "db"
        assert sync_client.instance_name == "SQLEXPRESS"
        assert sync_client.port is None
    finally:
        sync_client.close()

    async_client = MSSQLCore.create_async_rust_client(cfg)
    try:
        assert async_client.host == "db"
        assert async_client.instance_name == "SQLEXPRESS"
        assert async_client.port is None
    finally:
        await async_client.close()


_SAMPLE_CA_PEM_STR = "-----BEGIN CERTIFICATE-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A\n-----END CERTIFICATE-----\n"
_SAMPLE_CA_PEM_BYTES = _SAMPLE_CA_PEM_STR.encode("utf-8")


@pytest.mark.parametrize("source", ["ctor_str", "ctor_bytes", "url_query", "url_override", "resolve_replace"])
def test_mssql_config_ca_pem_accepts_str_and_bytes(source: str) -> None:
    """Verify `MSSQLConfig` normalizes `str` and `bytes` `ca_pem` across constructor, URL, and overrides."""
    if source == "ctor_str":
        cfg = MSSQLConfig(ca_pem=_SAMPLE_CA_PEM_STR)
    elif source == "ctor_bytes":
        cfg = MSSQLConfig(ca_pem=_SAMPLE_CA_PEM_BYTES)
    elif source == "url_query":
        encoded = quote(_SAMPLE_CA_PEM_STR, safe="")
        cfg = MSSQLConfig.from_url(f"mssql://sa:pw@127.0.0.1:1433/master?ca_pem={encoded}")
    elif source == "url_override":
        cfg = MSSQLConfig.from_url("mssql://sa:pw@127.0.0.1:1433/master", ca_pem=_SAMPLE_CA_PEM_STR)
    else:
        base = MSSQLConfig()
        cfg = MSSQLConfig._resolve_driver_config(base, {"ca_pem": _SAMPLE_CA_PEM_STR})

    assert isinstance(cfg.ca_pem, bytes)
    assert cfg.ca_pem == _SAMPLE_CA_PEM_BYTES
    kwargs = MSSQLCore._build_rust_client_kwargs(cfg)
    assert kwargs["ca_pem"] == _SAMPLE_CA_PEM_BYTES


@pytest.mark.parametrize(
    ("bad_ca_pem", "source"),
    [
        ("", "ctor"),
        ("   \t\n ", "ctor"),
        (b"", "ctor"),
        (b"   ", "ctor"),
        ("-----BEGIN CERTIFICATE-----\x00\n-----END CERTIFICATE-----", "ctor"),
        (b"-----BEGIN CERTIFICATE-----\x00\n-----END CERTIFICATE-----", "ctor"),
        ("not-a-valid-pem", "ctor"),
        (b"not-a-valid-pem", "ctor"),
        ("-----BEGIN CERTIFICATE-----", "ctor"),
        (12345, "ctor"),
        ("", "url_query"),
        ("not-a-valid-pem", "url_query"),
        ("not-a-valid-pem", "url_override"),
        ("not-a-valid-pem", "resolve_replace"),
    ],
)
def test_mssql_config_ca_pem_rejects_invalid_inputs(bad_ca_pem: Any, source: str) -> None:
    """Verify `MSSQLConfig` rejects empty, NUL, non-PEM, and non-string/bytes `ca_pem` values."""
    with pytest.raises(ImproperConfigurationError, match="PEM"):
        if source == "ctor":
            MSSQLConfig(ca_pem=bad_ca_pem)
        elif source == "url_query":
            MSSQLConfig.from_url(f"mssql://sa:pw@127.0.0.1:1433/master?ca_pem={quote(str(bad_ca_pem), safe='')}")
        elif source == "url_override":
            MSSQLConfig.from_url("mssql://sa:pw@127.0.0.1:1433/master", ca_pem=bad_ca_pem)
        else:
            MSSQLConfig._resolve_driver_config(MSSQLConfig(), {"ca_pem": bad_ca_pem})


@pytest.mark.parametrize(
    "bad_token",
    [
        "",
        "   ",
        "\t\n",
        "bad\x00token",
    ],
)
@pytest.mark.parametrize("source", ["ctor", "url_query", "resolve_replace"])
def test_mssql_config_aad_token_rejects_empty_blank_and_nul(bad_token: str, source: str) -> None:
    """Verify `MSSQLConfig.aad_token` rejects empty, blank, and NUL-containing tokens."""
    with pytest.raises(ImproperConfigurationError, match="aad_token"):
        if source == "ctor":
            MSSQLConfig(aad_token=bad_token)
        elif source == "url_query":
            MSSQLConfig.from_url(f"mssql://127.0.0.1:1433/master?aad_token={quote(bad_token, safe='')}")
        else:
            MSSQLConfig._resolve_driver_config(MSSQLConfig(), {"aad_token": bad_token})


def test_mssql_config_pool_key_isolates_distinct_aad_tokens() -> None:
    """Verify `MSSQLConfig.pool_key()` digests static `aad_token` values and isolates distinct tokens."""
    tok_a = "test-token-placeholder-alpha"
    tok_b = "test-token-placeholder-beta"
    cfg_none = MSSQLConfig(host="127.0.0.1")
    cfg_a1 = MSSQLConfig(host="127.0.0.1", aad_token=tok_a)
    cfg_a2 = MSSQLConfig(host="127.0.0.1", aad_token=f"  {tok_a}  ")
    cfg_b = MSSQLConfig(host="127.0.0.1", aad_token=tok_b)

    assert cfg_a1.aad_token == tok_a
    assert cfg_a2.aad_token == tok_a
    assert cfg_a1.pool_key() == cfg_a2.pool_key()
    assert cfg_a1.pool_key() != cfg_b.pool_key()
    assert cfg_a1.pool_key() != cfg_none.pool_key()
    assert tok_a not in repr(cfg_a1.pool_key())
    assert tok_a not in repr(cfg_a1)


@pytest.mark.parametrize(
    ("source", "entra_kwargs", "expected_fields"),
    [
        (
            "url_query",
            {
                "fedauth": "ActiveDirectoryServicePrincipal",
                "tenant_id": "contoso.onmicrosoft.com",
                "client_id": "mssql-client",
                "client_secret": "test-client-secret-placeholder",
                "authority_host": "https://login.microsoftonline.com",
                "scope": "https://custom.database.windows.net/.default",
            },
            {
                "tenant_id": "contoso.onmicrosoft.com",
                "client_id": "mssql-client",
                "authority_host": "https://login.microsoftonline.com",
                "scope": "https://custom.database.windows.net/.default",
            },
        ),
        (
            "from_url_overrides",
            {
                "authentication": "ActiveDirectoryWorkloadIdentity",
                "tenant_id": "contoso.onmicrosoft.com",
                "client_id": "wi-client",
                "federated_token_file": "/var/run/secrets/azure/tokens/azure-identity-token",
            },
            {
                "tenant_id": "contoso.onmicrosoft.com",
                "client_id": "wi-client",
                "federated_token_file": "/var/run/secrets/azure/tokens/azure-identity-token",
                "scope": AZURE_MSSQL_SCOPE,
            },
        ),
        (
            "resolve_config_replace",
            {
                "fedauth": "ActiveDirectoryManagedIdentity",
                "client_id": "uami-client",
                "imds_endpoint": "http://169.254.169.254/metadata/identity/oauth2/token",
            },
            {
                "client_id": "uami-client",
                "imds_endpoint": "http://169.254.169.254/metadata/identity/oauth2/token",
                "scope": AZURE_MSSQL_SCOPE,
            },
        ),
        (
            "resolve_none",
            {
                "fedauth": "ActiveDirectoryDefault",
            },
            {
                "scope": AZURE_MSSQL_SCOPE,
            },
        ),
        (
            "resolve_none_dsn",
            {
                "dsn": "mssql://127.0.0.1:1433/appdb",
                "authentication": "ActiveDirectoryServicePrincipal",
                "tenant_id": "contoso.onmicrosoft.com",
                "client_id": "sp-client",
                "client_secret": "test-client-secret-placeholder",
                "token_endpoint": "https://login.microsoftonline.com/contoso/oauth2/v2.0/token",
            },
            {
                "tenant_id": "contoso.onmicrosoft.com",
                "client_id": "sp-client",
                "token_endpoint": "https://login.microsoftonline.com/contoso/oauth2/v2.0/token",
                "scope": AZURE_MSSQL_SCOPE,
            },
        ),
    ],
)
def test_mssql_config_entra_param_forwarding_synthesizes_provider(
    source: str,
    entra_kwargs: dict[str, Any],
    expected_fields: dict[str, Any],
) -> None:
    """Verify Entra parameters in URL query or overrides synthesize `AzureEntraTokenProvider`."""
    if source == "url_query":
        query = "&".join(f"{k}={quote(str(v), safe='')}" for k, v in entra_kwargs.items())
        cfg = MSSQLConfig.from_url(f"mssql://127.0.0.1:1433/appdb?{query}")
    elif source == "from_url_overrides":
        cfg = MSSQLConfig.from_url("mssql://127.0.0.1:1433/appdb", **entra_kwargs)
    elif source == "resolve_config_replace":
        cfg = MSSQLConfig._resolve_driver_config(MSSQLConfig(host="127.0.0.1"), entra_kwargs)
    elif source == "resolve_none":
        cfg = MSSQLConfig._resolve_driver_config(None, {"host": "127.0.0.1", **entra_kwargs})
    else:
        cfg = MSSQLConfig._resolve_driver_config(None, entra_kwargs)

    assert isinstance(cfg.token_provider, AzureEntraTokenProvider)
    for field_name, expected_val in expected_fields.items():
        assert getattr(cfg.token_provider, field_name) == expected_val
    assert "test-client-secret-placeholder" not in repr(cfg)


@pytest.mark.parametrize("param_key", ["authentication", "fedauth"])
@pytest.mark.parametrize(
    "source",
    ["url_query", "from_url_override", "resolve_replace", "resolve_none"],
)
def test_mssql_config_rejects_active_directory_password_ropc(param_key: str, source: str) -> None:
    """Verify `ActiveDirectoryPassword` (ROPC) continues raising `ImproperConfigurationError` across all entry points."""
    with pytest.raises(ImproperConfigurationError, match="ActiveDirectoryPassword"):
        if source == "url_query":
            MSSQLConfig.from_url(f"mssql://127.0.0.1:1433/appdb?{param_key}=ActiveDirectoryPassword")
        elif source == "from_url_override":
            MSSQLConfig.from_url("mssql://127.0.0.1:1433/appdb", **{param_key: "ActiveDirectoryPassword"})
        elif source == "resolve_replace":
            MSSQLConfig._resolve_driver_config(MSSQLConfig(), {param_key: "ActiveDirectoryPassword"})
        else:
            MSSQLConfig._resolve_driver_config(None, {"host": "127.0.0.1", param_key: "ActiveDirectoryPassword"})


@pytest.mark.parametrize(
    ("bad_tls_kwargs", "match_pattern"),
    [
        ({"encryption": "not_supported"}, "encryption"),
        ({"encryption": "optional"}, "encryption"),
        ({"trust_server_certificate": True}, "trust_server_certificate"),
    ],
)
@pytest.mark.parametrize("auth_mode", ["aad_token_field", "aad_token_url", "entra_url_params"])
def test_mssql_entra_and_aad_token_enforce_remote_transport_security(
    bad_tls_kwargs: dict[str, Any],
    match_pattern: str,
    auth_mode: str,
) -> None:
    """Verify static `aad_token` and synthesized Entra providers enforce remote host TLS checks."""
    with pytest.raises(ImproperConfigurationError, match=match_pattern):
        if auth_mode == "aad_token_field":
            MSSQLConfig(host="sql.remote.example", aad_token="test-token-placeholder", **bad_tls_kwargs)
        elif auth_mode == "aad_token_url":
            MSSQLConfig.from_url(
                "mssql://sql.remote.example:1433/appdb?aad_token=test-token-placeholder",
                **bad_tls_kwargs,
            )
        else:
            MSSQLConfig.from_url(
                "mssql://sql.remote.example:1433/appdb?fedauth=ActiveDirectoryDefault",
                **bad_tls_kwargs,
            )


async def test_mssql_core_forwards_static_aad_token_to_native_clients() -> None:
    """Verify `MSSQLCore` forwards `config.aad_token` to both `SyncMSSQLClient` and `AsyncMSSQLClient`."""
    token = "test-token-placeholder-static-aad"
    cfg = MSSQLConfig.from_url(f"mssql://127.0.0.1:1433/appdb?aad_token={token}")
    assert cfg.aad_token == token
    assert token not in repr(cfg)

    kwargs = MSSQLCore._build_rust_client_kwargs(cfg)
    assert kwargs["aad_token"] == token

    sync_client = MSSQLCore.create_sync_rust_client(cfg)
    try:
        assert 'aad_token=Some("[REDACTED]")' in repr(sync_client)
        assert token not in repr(sync_client)
    finally:
        sync_client.close()

    async_client = MSSQLCore.create_async_rust_client(cfg)
    try:
        assert 'aad_token=Some("[REDACTED]")' in repr(async_client)
        assert token not in repr(async_client)
    finally:
        await async_client.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_driver_reset_session_clears_transaction_and_requires_open(
    mode: Literal["sync", "async"],
) -> None:
    """Verify `SyncMSSQLDriver.reset_session()` and `AsyncMSSQLDriver.reset_session()` reset state and fail when closed."""
    server = LoopbackTdsServer()
    driver: Any = SyncMSSQLDriver(server.dsn) if mode == "sync" else AsyncMSSQLDriver(server.dsn)

    def _tx_active() -> bool:
        return bool(driver.in_transaction)

    try:
        await settle(mode, driver.connect())
        await settle(mode, driver.begin())
        assert _tx_active() is True

        await settle(mode, driver.reset_session())
        assert _tx_active() is False
        assert await settle(mode, driver.select_value("SELECT 1")) == 1
    finally:
        await settle(mode, driver.close())
        server.close()

    with pytest.raises(OperationalError, match="closed"):
        await settle(mode, driver.reset_session())


async def test_async_mssql_token_cursor_nextset_advances_result_sets() -> None:
    """Verify `_AsyncMSSQLTokenCursor.nextset()` delegates to `AsyncMSSQLCursor.nextset()`."""
    server = LoopbackTdsServer()
    seen_scopes: list[str] = []

    def _fetch(scope: str) -> tuple[str, float]:
        seen_scopes.append(scope)
        return ("test-token-placeholder-cursor-nextset", 5000.0)

    provider = AzureEntraTokenProvider(fetcher=_fetch, clock=lambda: 1000.0)
    driver = AsyncMSSQLDriver(server.dsn, token_provider=provider)
    try:
        cur = driver.cursor()
        await cur.execute("SELECT_MULTI")
        assert await cur.fetchall() == [(10,), (20,)]
        assert await cur.nextset() is True
        assert await cur.fetchall() == [(99,)]
        assert await cur.nextset() is False
        assert seen_scopes == [AZURE_MSSQL_SCOPE]
    finally:
        await driver.close()
        server.close()
