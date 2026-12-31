"""Unit tests for SYBASE_DIALECT_TAG, SybaseConfig, and SybaseCore."""

import sys
import types
from typing import Any, Literal

import pytest

from vertebra.db.adapters.sybase.config import SybaseConfig
from vertebra.db.adapters.sybase.core import SybaseCore, rewrite_sybase_placeholders
from vertebra.typing import ImproperConfigurationError, reset_dependency_cache

_VALID_PEM = b"-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"
_VALID_KEY_PEM = b"-----BEGIN PRIVATE KEY-----\nMIIB\n-----END PRIVATE KEY-----\n"


@pytest.mark.parametrize(
    ("url", "expected_port", "expected_tls_mode", "expected_db"),
    [
        ("sybase://sa:pw@db/app", 5000, "disable", "app"),
        ("sybases://sa:pw@db:5005/app", 5005, "verify-full", "app"),
        ("sybase+vertebra://sa:pw@db:5001/reporting?sslmode=require", 5001, "require", "reporting"),
        ("sybases+vertebra_async://sa:pw@db/analytics?tls_profile=strict", 5000, "verify-full", "analytics"),
    ],
)
def test_from_url_parses_sybase_and_sybases_schemes(
    url: str,
    expected_port: int,
    expected_tls_mode: str,
    expected_db: str,
) -> None:
    """from_url parses sybase:// and sybases:// URIs with distinct default TLS modes and query options."""
    cfg = SybaseConfig.from_url(url)
    assert cfg.host == "db"
    assert cfg.port == expected_port
    assert cfg.database == expected_db
    assert cfg.user == "sa"
    assert cfg.password == "pw"
    assert cfg.tls_mode == expected_tls_mode
    assert cfg.dsn == url


def test_from_url_parses_query_options_and_applies_overrides() -> None:
    """from_url decodes query parameters and lets explicit keyword overrides take precedence."""
    url = (
        "sybase://admin:s%40cret@ase.internal:5100/ledger"
        "?tls_mode=verify-ca&tls_profile=strict&password_encryption=required"
        "&charset=iso_1&packet_size=8192&application_name=billing-svc"
        "&server_name=ase.example.com&connect_timeout_ms=4000&query_timeout_ms=15000"
        "&statement_cache_capacity=64"
    )
    cfg = SybaseConfig.from_url(url, port=5200, charset="utf8")
    assert cfg.host == "ase.internal"
    assert cfg.port == 5200
    assert cfg.database == "ledger"
    assert cfg.user == "admin"
    assert cfg.password == "s@cret"
    assert cfg.tls_mode == "verify-ca"
    assert cfg.tls_profile == "strict"
    assert cfg.password_encryption == "required"
    assert cfg.charset == "utf8"
    assert cfg.packet_size == 8192
    assert cfg.application_name == "billing-svc"
    assert cfg.server_name == "ase.example.com"
    assert cfg.connect_timeout_ms == 4000
    assert cfg.query_timeout_ms == 15000
    assert cfg.statement_cache_capacity == 64


@pytest.mark.parametrize(
    "bad_url",
    [
        "memory://x",
        "postgresql://localhost:5432/app",
        "mssql://sa:pw@localhost:1433/master",
        "sybase://sa:pw@db/app?packet_size=notanint",
        "sybase://sa:pw@db/app?tls_mode=unknown",
        "sybase://sa:pw@db/app?tls_profile=strict",
        "sybase://sa:pw@db/app?password_encryption=plaintext",
        "sybase://sa:pw@db/app?enable_lowercase_column_names=maybe",
        "sybase://sa:pw@db/app?enable_lowercase_column_names=invalid",
        "sybase://sa:pw@db/app?allow_plaintext_login=maybe",
        "sybase://sa:pw@db/app?allow_plaintext_login=invalid",
    ],
)
def test_from_url_rejects_unknown_schemes_and_invalid_options(bad_url: str) -> None:
    """Unsupported schemes and malformed query values raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        SybaseConfig.from_url(bad_url)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"tls_profile": "strict"},
        {"tls_profile": "strict", "tls_mode": "prefer"},
        {"tls_profile": "bogus"},
        {"tls_mode": "bogus"},
        {"password_encryption": "bogus"},
        {"host": ""},
        {"host": "   "},
        {"port": 0},
        {"port": 70000},
        {"packet_size": 256},
        {"packet_size": 1000},
        {"packet_size": 65536},
        {"connect_timeout_ms": 0},
        {"query_timeout_ms": 0},
        {"statement_cache_capacity": -1},
        {"client_cert_pem": _VALID_PEM},
        {"client_key_pem": _VALID_KEY_PEM},
        {"ca_pem": b"not-a-pem"},
        {"host": "bad\x00host"},
        {"database": ""},
        {"database": "bad]db"},
        {"database": "bad\ndb"},
        {"database": "a" * 256},
        {"enable_lowercase_column_names": "true"},
        {"enable_lowercase_column_names": 1},
        {"allow_plaintext_login": "true"},
        {"allow_plaintext_login": 1},
        {"tls_mode": "require", "tls_profile": "strict"},
    ],
)
def test_sybase_config_validation_rejects_invalid_fields(kwargs: dict[str, Any]) -> None:
    """Invalid TLS combinations, bounds, PEM bundles, and database names raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        SybaseConfig(**kwargs)


@pytest.mark.parametrize("tls_mode", ["require", "verify-ca", "verify-full"])
def test_sybase_config_accepts_strict_tls_profile_with_immediate_tls_modes(tls_mode: str) -> None:
    """tls_profile='strict' succeeds with require, verify-ca, and verify-full."""
    cfg = SybaseConfig(
        tls_mode=tls_mode,
        tls_profile="STRICT",
        ca_pem=_VALID_PEM,
        client_cert_pem=_VALID_PEM,
        client_key_pem=_VALID_KEY_PEM,
    )
    assert cfg.tls_profile == "strict"
    assert cfg.tls_mode == tls_mode


def test_for_database_rebuilds_dsn_and_changes_pool_key() -> None:
    """for_database returns a new SybaseConfig targeting the requested catalog with a distinct pool_key."""
    cfg = SybaseConfig.from_url("sybase://sa:s3cr3t@db.local:5000/master?charset=utf8")
    sales = cfg.for_database("sales")
    assert sales.database == "sales"
    assert sales.dsn == "sybase://sa:s3cr3t@db.local:5000/sales?charset=utf8"
    assert sales.pool_key() != cfg.pool_key()
    assert cfg.database == "master"

    for bad_db in ("", "   ", "bad]name", "bad\x00name", "bad\tname", "x" * 256):
        with pytest.raises(ImproperConfigurationError):
            cfg.for_database(bad_db)


def test_pool_key_covers_protocol_and_tls_fields_and_repr_redacts_password() -> None:
    """pool_key varies across TLS, charset, packet size, and password encryption while repr hides secrets."""
    base = SybaseConfig.from_url("sybases://sa:topsecret@db.local:5000/app")
    assert "topsecret" not in repr(base)
    assert "[REDACTED]" in repr(base)

    variants = (
        SybaseConfig.from_url("sybases://sa:topsecret@db.local:5000/app?charset=iso_1"),
        SybaseConfig.from_url("sybases://sa:topsecret@db.local:5000/app?packet_size=8192"),
        SybaseConfig.from_url("sybases://sa:topsecret@db.local:5000/app?password_encryption=required"),
        SybaseConfig.from_url("sybases://sa:topsecret@db.local:5000/app?tls_profile=strict"),
        SybaseConfig.from_url("sybase://sa:topsecret@db.local:5000/app"),
        SybaseConfig.from_url("sybases://sa:topsecret@db.local:5000/app?enable_lowercase_column_names=true"),
        SybaseConfig.from_url("sybases://sa:topsecret@db.local:5000/app?allow_plaintext_login=true"),
    )
    for variant in variants:
        assert variant.pool_key() != base.pool_key()
    assert "enable_lowercase_column_names=False" in repr(base)
    assert "enable_lowercase_column_names=True" in repr(variants[-2])
    assert "allow_plaintext_login=False" in repr(base)
    assert "allow_plaintext_login=True" in repr(variants[-1])


def test_enable_lowercase_column_names_default_and_for_database() -> None:
    """enable_lowercase_column_names defaults to False and is preserved across for_database."""
    default_cfg = SybaseConfig()
    assert default_cfg.enable_lowercase_column_names is False

    enabled = SybaseConfig.from_url("sybase://sa@127.0.0.1:5000/master?enable_lowercase_column_names=true")
    assert enabled.enable_lowercase_column_names is True
    other = enabled.for_database("other")
    assert other.enable_lowercase_column_names is True
    assert other.pool_key() != enabled.pool_key()
    assert other.pool_key() != SybaseConfig.from_url("sybase://sa@127.0.0.1:5000/other").pool_key()


@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        ("true", True),
        ("TRUE", True),
        ("1", True),
        ("yes", True),
        (" Yes ", True),
        ("on", True),
        ("ON", True),
        ("false", False),
        ("FALSE", False),
        ("0", False),
        ("no", False),
        (" No ", False),
        ("off", False),
        ("OFF", False),
    ],
)
def test_from_url_parses_enable_lowercase_column_names_variants_and_override(
    raw_value: str,
    expected: bool,
) -> None:
    """from_url parses boolean query variants for enable_lowercase_column_names and honors overrides."""
    url = f"sybase://sa@127.0.0.1:5000/master?enable_lowercase_column_names={raw_value}"
    cfg = SybaseConfig.from_url(url)
    assert cfg.enable_lowercase_column_names is expected

    overridden = SybaseConfig.from_url(url, enable_lowercase_column_names=not expected)
    assert overridden.enable_lowercase_column_names is (not expected)


def test_allow_plaintext_login_default_and_for_database() -> None:
    """allow_plaintext_login defaults to False and is preserved across for_database."""
    default_cfg = SybaseConfig()
    assert default_cfg.allow_plaintext_login is False
    assert "allow_plaintext_login=False" in repr(default_cfg)

    enabled = SybaseConfig.from_url("sybase://sa@127.0.0.1:5000/master?allow_plaintext_login=true")
    assert enabled.allow_plaintext_login is True
    assert "allow_plaintext_login=True" in repr(enabled)
    assert enabled.pool_key() != SybaseConfig.from_url("sybase://sa@127.0.0.1:5000/master").pool_key()

    other = enabled.for_database("other")
    assert other.allow_plaintext_login is True
    assert other.pool_key() != enabled.pool_key()
    assert other.pool_key() != SybaseConfig.from_url("sybase://sa@127.0.0.1:5000/other").pool_key()


@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        ("true", True),
        ("TRUE", True),
        ("1", True),
        ("yes", True),
        (" Yes ", True),
        ("on", True),
        ("ON", True),
        ("false", False),
        ("FALSE", False),
        ("0", False),
        ("no", False),
        (" No ", False),
        ("off", False),
        ("OFF", False),
    ],
)
def test_from_url_parses_allow_plaintext_login_variants_and_override(
    raw_value: str,
    expected: bool,
) -> None:
    """from_url parses boolean query variants for allow_plaintext_login and honors overrides."""
    url = f"sybase://sa@127.0.0.1:5000/master?allow_plaintext_login={raw_value}"
    cfg = SybaseConfig.from_url(url)
    assert cfg.allow_plaintext_login is expected

    overridden = SybaseConfig.from_url(url, allow_plaintext_login=not expected)
    assert overridden.allow_plaintext_login is (not expected)


@pytest.mark.parametrize(
    "bad_database",
    [
        "db]injection",
        "bad]db",
        "]leading",
        "trailing]",
    ],
)
def test_sybase_config_rejects_closing_bracket_across_entry_points(bad_database: str) -> None:
    """SybaseConfig rejects closing brackets in database names across constructor, from_url, and for_database."""
    with pytest.raises(ImproperConfigurationError):
        SybaseConfig(database=bad_database)

    with pytest.raises(ImproperConfigurationError):
        SybaseConfig.from_url(f"sybase://sa:pw@db.local/{bad_database}")

    encoded_db = bad_database.replace("]", "%5D")
    with pytest.raises(ImproperConfigurationError):
        SybaseConfig.from_url(f"sybase://sa:pw@db.local/{encoded_db}")

    base = SybaseConfig.from_url("sybase://sa:pw@db.local/master")
    with pytest.raises(ImproperConfigurationError):
        base.for_database(bad_database)


class _RecordingSybaseClient:
    """Fake native Sybase client recording constructor DSN and keyword arguments."""

    def __init__(self, dsn: str, **kwargs: Any) -> None:
        self.dsn = dsn
        self.kwargs = kwargs


def _install_fake_sybase_module(monkeypatch: pytest.MonkeyPatch) -> types.ModuleType:
    """Register a synthetic ``vertebra.db.adapters.sybase._native`` module with recording clients and placeholder rewriter."""
    fake_mod = types.ModuleType("vertebra.db.adapters.sybase._native")
    fake_mod.__dict__["SyncSybaseClient"] = _RecordingSybaseClient
    fake_mod.__dict__["AsyncSybaseClient"] = _RecordingSybaseClient
    fake_mod.__dict__["rewrite_sybase_placeholders"] = lambda sql: (sql.replace(":a", "?"), sql.count(":a"))
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.sybase._native", fake_mod)
    reset_dependency_cache("vertebra.db.adapters.sybase._native")
    return fake_mod


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("compatible", "compatible"),
        ("STRICT", "strict"),
        ("  strict  ", "strict"),
    ],
)
def test_normalize_tls_profile_accepts_valid_values(raw: str, expected: str) -> None:
    """SybaseCore.normalize_tls_profile delegates to shared TLS profile normalization."""
    assert SybaseCore.normalize_tls_profile(raw) == expected


@pytest.mark.parametrize("bad_profile", ["bogus", "", 123, None])
def test_normalize_tls_profile_rejects_invalid_values(bad_profile: object) -> None:
    """SybaseCore.normalize_tls_profile rejects unsupported values with ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        SybaseCore.normalize_tls_profile(bad_profile)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("auto", "auto"),
        ("REQUIRED", "required"),
        (" disabled ", "disabled"),
    ],
)
def test_normalize_password_encryption_accepts_valid_values(raw: str, expected: str) -> None:
    """SybaseCore.normalize_password_encryption accepts auto, required, and disabled."""
    assert SybaseCore.normalize_password_encryption(raw) == expected


@pytest.mark.parametrize("bad_mode", ["bogus", "", 42, None])
def test_normalize_password_encryption_rejects_invalid_values(bad_mode: object) -> None:
    """SybaseCore.normalize_password_encryption raises ImproperConfigurationError on unsupported values."""
    with pytest.raises(ImproperConfigurationError):
        SybaseCore.normalize_password_encryption(bad_mode)


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_create_rust_client_passes_all_single_session_fields(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Client factories forward every single-session SybaseConfig field and omit pool_size/max_overflow."""
    _install_fake_sybase_module(monkeypatch)
    try:
        cfg = SybaseConfig(
            dsn="sybases://admin:pw@ase.local:5002/finance",
            host="ase.local",
            port=5002,
            database="finance",
            user="admin",
            password="pw",
            application_name="ledger-api",
            charset="iso_1",
            packet_size=8192,
            tls_mode="verify-full",
            tls_profile="strict",
            password_encryption="required",
            ca_pem=_VALID_PEM,
            client_cert_pem=_VALID_PEM,
            client_key_pem=_VALID_KEY_PEM,
            server_name="ase.example.com",
            connect_timeout_ms=4500,
            query_timeout_ms=12000,
            statement_cache_capacity=64,
            enable_lowercase_column_names=True,
            allow_plaintext_login=True,
        )
        client: Any = (
            SybaseCore.create_sync_rust_client(cfg) if mode == "sync" else SybaseCore.create_async_rust_client(cfg)
        )
        assert isinstance(client, _RecordingSybaseClient)
        assert client.dsn == cfg.dsn
        assert client.kwargs == {
            "host": "ase.local",
            "port": 5002,
            "database": "finance",
            "user": "admin",
            "password": "pw",
            "application_name": "ledger-api",
            "charset": "iso_1",
            "packet_size": 8192,
            "tls_mode": "verify-full",
            "tls_profile": "strict",
            "password_encryption": "required",
            "ca_pem": _VALID_PEM,
            "client_cert_pem": _VALID_PEM,
            "client_key_pem": _VALID_KEY_PEM,
            "server_name": "ase.example.com",
            "connect_timeout_ms": 4500,
            "query_timeout_ms": 12000,
            "statement_cache_capacity": 64,
            "enable_lowercase_column_names": True,
            "allow_plaintext_login": True,
        }
        assert "pool_size" not in client.kwargs
        assert "max_overflow" not in client.kwargs
    finally:
        reset_dependency_cache("vertebra.db.adapters.sybase._native")


def test_rewrite_sybase_placeholders_delegates_to_native_module(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """rewrite_sybase_placeholders delegates to vertebra.db.adapters.sybase._native.rewrite_sybase_placeholders."""
    _install_fake_sybase_module(monkeypatch)
    try:
        assert rewrite_sybase_placeholders("SELECT :a") == ("SELECT ?", 1)
    finally:
        reset_dependency_cache("vertebra.db.adapters.sybase._native")


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("allow_plaintext", [False, True])
def test_create_rust_client_forwards_allow_plaintext_login(
    mode: Literal["sync", "async"],
    allow_plaintext: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Client factories forward allow_plaintext_login defaults and overrides to the native client."""
    _install_fake_sybase_module(monkeypatch)
    try:
        cfg = SybaseConfig(allow_plaintext_login=allow_plaintext)
        client: Any = (
            SybaseCore.create_sync_rust_client(cfg) if mode == "sync" else SybaseCore.create_async_rust_client(cfg)
        )
        assert isinstance(client, _RecordingSybaseClient)
        assert client.kwargs["allow_plaintext_login"] is allow_plaintext
    finally:
        reset_dependency_cache("vertebra.db.adapters.sybase._native")
