"""Unit tests for SYBASE_DIALECT_TAG and SybaseConfig."""

import ast
from pathlib import Path
from typing import Any

import pytest

from vertebra._vertebra import LeaseBroker
from vertebra.db import driver as driver_pkg
from vertebra.db.adapters.sybase import config as sybase_config_module
from vertebra.db.adapters.sybase.config import SYBASE_DIALECT_TAG, SybaseConfig
from vertebra.db.driver import _common as driver_common
from vertebra.typing import ImproperConfigurationError

_VALID_PEM = b"-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"
_VALID_KEY_PEM = b"-----BEGIN PRIVATE KEY-----\nMIIB\n-----END PRIVATE KEY-----\n"


def test_sybase_dialect_tag_exported_in_driver_package() -> None:
    """SYBASE_DIALECT_TAG equals 16 and is exported from vertebra.db.driver._common and vertebra.db.driver."""
    assert driver_common.SYBASE_DIALECT_TAG == 16
    assert driver_pkg.SYBASE_DIALECT_TAG == 16
    assert SYBASE_DIALECT_TAG == 16
    assert "SYBASE_DIALECT_TAG" in driver_common.__all__
    assert "SYBASE_DIALECT_TAG" in driver_pkg.__all__
    assert SybaseConfig.dialect == "sybase"
    assert SybaseConfig.dialect_tag == 16
    assert SybaseConfig.url_schemes == ("sybase", "sybases")
    assert SybaseConfig.driver_module == "vertebra.db.adapters.sybase.driver"
    assert SybaseConfig.sync_driver_name == "SyncSybaseDriver"
    assert SybaseConfig.async_driver_name == "AsyncSybaseDriver"


@pytest.mark.parametrize(
    ("url", "expected_port", "expected_tls_mode", "expected_db"),
    [
        ("sybase://sa:pw@db/app", 5000, "disable", "app"),
        ("sybases://sa:pw@db:5005/app", 5005, "verify-full", "app"),
        ("sybase+vtb://sa:pw@db:5001/reporting?sslmode=require", 5001, "require", "reporting"),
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


def test_sybase_config_accepts_broker_with_zero_upward_imports() -> None:
    """SybaseConfig accepts a LeaseBroker and imports nothing upward from vertebra.extensions."""
    broker = LeaseBroker(pool_size=2, max_overflow=0)
    cfg = SybaseConfig(host="127.0.0.1", port=5000, database="master", broker=broker)
    assert cfg.broker is broker

    assert sybase_config_module.__file__ is not None
    tree = ast.parse(Path(sybase_config_module.__file__).read_text(encoding="utf-8"))
    imports = [
        node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module is not None
    ] + [alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names]
    assert not any(mod.startswith("vertebra.extensions") for mod in imports)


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
