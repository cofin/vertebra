"""Unit tests for ``DB2_DIALECT_TAG``, ``DB2Config``, ``DB2Core``, and Db2 registry URL dispatch."""

from typing import Any, cast

import pytest

from vertebra.db.adapters.db2.config import DB2Config, resolve_driver_config
from vertebra.db.adapters.db2.core import DB2Core
from vertebra.db.driver import DB2_DIALECT_TAG
from vertebra.db.registry import SCHEME_REGISTRY, DatabaseRegistry
from vertebra.typing import ImproperConfigurationError

_VALID_CA_PEM = b"-----BEGIN CERTIFICATE-----\nMIIBtestcertpayload==\n-----END CERTIFICATE-----\n"


def test_dialect_tag_is_15_and_exported_from_driver_package() -> None:
    """``DB2_DIALECT_TAG`` equals 15 and matches ``DB2Config.dialect_tag``."""
    assert DB2_DIALECT_TAG == 15
    assert DB2Config.dialect_tag == 15
    assert DB2Config.dialect == "db2"
    assert DB2Config.url_schemes == ("db2", "db2s")
    assert DB2Config.sync_driver_name == "SyncDB2Driver"
    assert DB2Config.async_driver_name == "AsyncDB2Driver"


@pytest.mark.parametrize(
    ("url", "overrides", "expected"),
    [
        (
            "db2://db2user:s%40cret@db2.internal:50000/appdb?application_name=billing&current_schema=FIN&secmec=9&connect_timeout_ms=4000&query_timeout_ms=9000",
            {},
            {
                "host": "db2.internal",
                "port": 50_000,
                "effective_port": 50_000,
                "database": "appdb",
                "user": "db2user",
                "password": "s@cret",
                "application_name": "billing",
                "current_schema": "FIN",
                "secmec": "eusridpwd",
                "effective_tls_enabled": False,
                "connect_timeout_ms": 4_000,
                "query_timeout_ms": 9_000,
            },
        ),
        (
            "db2s://admin:p%23ss@secure.db2.internal/proddb?secmec=auto",
            {"application_name": "override-app", "query_timeout_ms": 15_000},
            {
                "host": "secure.db2.internal",
                "port": None,
                "effective_port": 50_001,
                "database": "proddb",
                "user": "admin",
                "password": "p#ss",
                "application_name": "override-app",
                "current_schema": None,
                "secmec": "auto",
                "effective_tls_enabled": True,
                "connect_timeout_ms": 10_000,
                "query_timeout_ms": 15_000,
            },
        ),
        (
            "db2://u:p@host/mydb?security=SSL",
            {},
            {
                "host": "host",
                "port": None,
                "effective_port": 50_001,
                "database": "mydb",
                "user": "u",
                "password": "p",
                "application_name": "vertebra-db2",
                "current_schema": None,
                "secmec": "auto",
                "effective_tls_enabled": True,
                "connect_timeout_ms": 10_000,
                "query_timeout_ms": 30_000,
            },
        ),
    ],
    ids=["db2-query-params", "db2s-overrides-win", "db2-security-ssl"],
)
def test_from_url_parses_db2_and_db2s_with_overrides(
    url: str,
    overrides: dict[str, Any],
    expected: dict[str, Any],
) -> None:
    """``DB2Config.from_url`` unquotes credentials, reads query params, and applies overrides."""
    cfg = DB2Config.from_url(url, **overrides)
    for attr, expected_value in expected.items():
        assert getattr(cfg, attr) == expected_value


@pytest.mark.parametrize(
    "bad_url",
    [
        "",
        ":memory:",
        "memory",
        "memory://",
        "memory://testdb",
        "postgres://u:p@localhost:5432/db",
        "http://localhost:50000/testdb",
        "db2://localhost:50000/",
        "db2:///testdb",
        "db2://u:p@localhost:50000/test\x00db",
        "db2://u:p@localhost:99999/testdb",
    ],
)
def test_from_url_rejects_memory_and_unknown_schemes(bad_url: str) -> None:
    """``DB2Config.from_url`` rejects memory targets, unknown schemes, NUL bytes, and invalid endpoints."""
    with pytest.raises(ImproperConfigurationError):
        DB2Config.from_url(bad_url)


@pytest.mark.parametrize(
    ("url", "overrides"),
    [
        ("db2s://u:p@host:50001/mydb?tls=false", {}),
        ("db2s://u:p@host:50001/mydb?ssl=0", {}),
        ("db2s://u:p@host:50001/mydb?security=TCP", {}),
        ("db2s://u:p@host:50001/mydb?security=none", {}),
        ("db2s://u:p@host:50001/mydb", {"tls_enabled": False}),
        ("db2s://u:p@host:50001/mydb", {"security": "tcpip"}),
        ("db2://u:p@host:50001/mydb?security=SSL&tls=false", {}),
    ],
)
def test_db2s_rejects_tls_downgrade(url: str, overrides: dict[str, Any]) -> None:
    """``db2s://`` and ``security=SSL`` refuse plaintext downgrades."""
    with pytest.raises(ImproperConfigurationError):
        DB2Config.from_url(url, **overrides)


def test_tls_port_defaults_and_50000_rejected() -> None:
    """Default port is 50000 without TLS and 50001 with TLS; explicit port 50000 with TLS fails."""
    plain_cfg = DB2Config(host="db.local", database="mydb")
    assert plain_cfg.effective_tls_enabled is False
    assert plain_cfg.effective_port == 50_000

    tls_cfg = DB2Config(host="db.local", database="mydb", tls_enabled=True)
    assert tls_cfg.effective_tls_enabled is True
    assert tls_cfg.effective_port == 50_001

    custom_tls = DB2Config(host="db.local", port=50_443, database="mydb", security="ssl")
    assert custom_tls.effective_port == 50_443

    with pytest.raises(ImproperConfigurationError, match="50000"):
        DB2Config(host="db.local", port=50_000, database="mydb", tls_enabled=True)

    with pytest.raises(ImproperConfigurationError, match="50000"):
        DB2Config.from_url("db2s://u:p@db.local:50000/mydb")


@pytest.mark.parametrize(
    ("kwargs", "pattern"),
    [
        ({"tls_profile": "strict"}, r"Db2"),
        ({"tls_profile": "STRICT"}, r"Db2"),
        ({"tls_profile": "invalid"}, r"TLS profile"),
        ({"trust_server_certificate": True}, r"DB2Config\.trust_server_certificate"),
        ({"server_name": "override.internal"}, r"DB2Config\.server_name"),
    ],
    ids=["strict-lower", "strict-upper", "invalid-profile", "trust-server-cert", "sni-override"],
)
def test_strict_tls_trust_and_sni_rejected(kwargs: dict[str, Any], pattern: str) -> None:
    """Strict TLS profile, trust_server_certificate=True, and SNI server_name are rejected."""
    with pytest.raises(ImproperConfigurationError, match=pattern):
        DB2Config(host="db.local", database="mydb", **kwargs)


def test_kerberos_token_rules() -> None:
    """Kerberos security enforces fail-closed token rules without accepting empty or duplicate tokens."""

    def _provider() -> bytes:
        return b"fresh-token"

    static_cfg = DB2Config(security="kerberos", krb_token=b"static-gss-token")
    assert static_cfg.normalized_security == "kerberos"
    assert static_cfg.krb_token == b"static-gss-token"

    provider_cfg = DB2Config(security="kerberos+ssl", token_provider=_provider)
    assert provider_cfg.effective_tls_enabled is True
    assert provider_cfg.token_provider is _provider

    with pytest.raises(ImproperConfigurationError):
        DB2Config(security="kerberos")

    with pytest.raises(ImproperConfigurationError):
        DB2Config(security="kerberos+ssl")

    with pytest.raises(ImproperConfigurationError, match=r"DB2Config\.krb_token"):
        DB2Config(security="kerberos", krb_token=b"")

    with pytest.raises(ImproperConfigurationError, match=r"DB2Config\.krb_token.*DB2Config\.token_provider"):
        DB2Config(security="kerberos", krb_token=b"tok", token_provider=_provider)

    with pytest.raises(ImproperConfigurationError, match=r"DB2Config\.token_provider"):
        DB2Config(security="kerberos", token_provider=cast("Any", "not-callable"))


def test_pool_key_stable_without_raw_secrets() -> None:
    """``pool_key()`` is deterministic and never leaks passwords, CA PEM text, or Kerberos token bytes."""
    secret_pw = "ultra-secret-password-99"
    secret_tok = b"super-secret-kerberos-ticket"
    cfg_a = DB2Config(
        host="DB2.EXAMPLE.COM",
        port=50_001,
        database="prod",
        user="svc",
        password=secret_pw,
        security="kerberos+ssl",
        ca_pem=_VALID_CA_PEM,
        krb_token=secret_tok,
        krb_principal="db2/db2.example.com@REALM",
    )
    cfg_b = DB2Config(
        host="db2.example.com",
        port=50_001,
        database="prod",
        user="svc",
        password="different-password",
        security="gssapi+ssl",
        ca_pem=_VALID_CA_PEM,
        krb_token=secret_tok,
        krb_principal="db2/db2.example.com@REALM",
    )
    key_a = cfg_a.pool_key()
    key_b = cfg_b.pool_key()
    assert key_a == key_b
    assert len(key_a) == 16
    assert key_a[0] == "db2"
    assert key_a[1] == "db2.example.com"
    assert key_a[2] == 50_001
    assert key_a[5] == "kerberos+ssl"
    assert key_a[14] is True
    assert key_a[15] is True
    rendered = repr(key_a)
    assert secret_pw not in rendered
    assert "super-secret-kerberos-ticket" not in rendered
    assert "BEGIN CERTIFICATE" not in rendered


def test_repr_redacts_password_and_token() -> None:
    """``__repr__`` masks passwords, DSN credentials, CA PEM bodies, and Kerberos tokens."""
    cfg = DB2Config.from_url(
        "db2s://db2inst1:hunter2secret@db2.example.com:50001/appdb",
        krb_token=b"raw-gssapi-bytes",
        ca_pem=_VALID_CA_PEM,
    )
    text = repr(cfg)
    assert text.startswith("DB2Config(")
    assert "hunter2secret" not in text
    assert "raw-gssapi-bytes" not in text
    assert "BEGIN CERTIFICATE" not in text
    assert "[REDACTED]" in text


@pytest.mark.parametrize(
    "kwargs",
    [
        {"connect_timeout_ms": 0},
        {"connect_timeout_ms": -1},
        {"query_timeout_ms": 0},
        {"pool_min_size": 0},
        {"pool_max_size": 0},
        {"pool_min_size": 5, "pool_max_size": 2},
        {"acquire_timeout": 0.0},
        {"acquire_timeout": -5.0},
        {"acquire_timeout": float("inf")},
        {"statement_cache_size": 0},
        {"fetch_batch_size": 0},
        {"lob_chunk_size": 0},
        {"ca_pem": b""},
        {"ca_pem": b"not-a-certificate"},
        {"host": ""},
        {"database": "   "},
        {"host": ":memory:"},
        {"database": "memory"},
        {"port": 0},
        {"port": 65_536},
    ],
)
def test_numeric_bounds_and_ca_pem_validation(kwargs: dict[str, Any]) -> None:
    """Non-positive sizes/timeouts, invalid pool ordering, bad ports, and malformed PEMs raise."""
    with pytest.raises(ImproperConfigurationError, match=r"DB2Config\."):
        DB2Config(**kwargs)


def test_resolve_driver_config_and_registry_dispatch() -> None:
    """``resolve_driver_config`` and ``DatabaseRegistry.parse_url`` handle ``db2://`` and ``db2s://``."""
    assert SCHEME_REGISTRY["db2"] is DB2Config
    assert SCHEME_REGISTRY["db2s"] is DB2Config

    plain = DatabaseRegistry.parse_url("db2://u:p@h:50000/mydb")
    assert isinstance(plain, DB2Config)
    assert plain.effective_tls_enabled is False
    assert plain.effective_port == 50_000

    tls = DatabaseRegistry.parse_url("db2s://u:p@h:50001/mydb")
    assert isinstance(tls, DB2Config)
    assert tls.effective_tls_enabled is True
    assert tls.effective_port == 50_001

    ssl_param = DatabaseRegistry.parse_url("db2://u:p@h/mydb?security=SSL")
    assert isinstance(ssl_param, DB2Config)
    assert ssl_param.effective_tls_enabled is True
    assert ssl_param.effective_port == 50_001

    resolved_from_url = resolve_driver_config("db2://u:p@h:50000/mydb", {"application_name": "svc"})
    assert resolved_from_url.application_name == "svc"
    resolved_from_cfg = resolve_driver_config(resolved_from_url, {"database": "otherdb"})
    assert resolved_from_cfg.database == "otherdb"
    resolved_from_none = resolve_driver_config(None, {"host": "db2.local", "database": "prod"})
    assert resolved_from_none.host == "db2.local"
    assert resolved_from_none.database == "prod"


def test_enable_lowercase_column_names_config_and_url() -> None:
    """``DB2Config.enable_lowercase_column_names`` defaults to ``True``, parses query params, and validates bools."""
    default_cfg = DB2Config(host="db2.local", database="mydb")
    assert default_cfg.enable_lowercase_column_names is True
    assert "enable_lowercase_column_names=True" in repr(default_cfg)

    url_false = DB2Config.from_url("db2://u:p@db2.local:50000/mydb?enable_lowercase_column_names=false")
    assert url_false.enable_lowercase_column_names is False
    assert url_false.pool_key() != default_cfg.pool_key()

    with pytest.raises(ImproperConfigurationError, match=r"DB2Config\.enable_lowercase_column_names"):
        DB2Config(host="db2.local", database="mydb", enable_lowercase_column_names=cast("Any", "yes"))


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, "none"),
        ("", "none"),
        ("none", "none"),
        ("TCP", "none"),
        ("TCPIP", "none"),
        ("SSL", "ssl"),
        ("tls", "ssl"),
        ("KERBEROS", "kerberos"),
        ("gssapi", "kerberos"),
        ("KERBEROS+SSL", "kerberos+ssl"),
        ("SSL+KERBEROS", "kerberos+ssl"),
        ("GSSAPI+SSL", "kerberos+ssl"),
    ],
)
def test_normalize_security_option(raw: str | None, expected: str) -> None:
    """``DB2Core.normalize_security_option`` maps IBM security aliases to canonical tokens."""
    assert DB2Core.normalize_security_option(raw) == expected


def test_normalize_security_option_rejects_unknown() -> None:
    """``DB2Core.normalize_security_option`` rejects unrecognized security modes."""
    with pytest.raises(ImproperConfigurationError):
        DB2Core.normalize_security_option("bogus")


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("auto", "auto"),
        ("AUTO", "auto"),
        ("3", "usridpwd"),
        (3, "usridpwd"),
        ("usridpwd", "usridpwd"),
        ("7", "usrencpwd"),
        (7, "usrencpwd"),
        ("usrencpwd", "usrencpwd"),
        ("9", "eusridpwd"),
        (9, "eusridpwd"),
        ("EUSRIDPWD", "eusridpwd"),
    ],
)
def test_normalize_secmec(raw: str | int, expected: str) -> None:
    """``DB2Core.normalize_secmec`` accepts numeric and named DRDA SECMEC values."""
    assert DB2Core.normalize_secmec(raw) == expected


def test_normalize_secmec_rejects_unknown() -> None:
    """``DB2Core.normalize_secmec`` rejects invalid SECMEC codes."""
    with pytest.raises(ImproperConfigurationError):
        DB2Core.normalize_secmec("99")


def test_normalize_tls_profile_delegates_and_rejects_strict() -> None:
    """``DB2Core.normalize_tls_profile`` accepts ``compatible`` and rejects ``strict``."""
    assert DB2Core.normalize_tls_profile("compatible") == "compatible"
    assert DB2Core.normalize_tls_profile("COMPATIBLE") == "compatible"
    with pytest.raises(ImproperConfigurationError, match="Db2"):
        DB2Core.normalize_tls_profile("STRICT")


def test_build_rust_kwargs_omits_password_for_static_token() -> None:
    """When ``krb_token`` is configured, ``password`` is omitted and ``krb_token`` is forwarded."""
    cfg = DB2Config(
        host="db2.local",
        database="appdb",
        user="db2inst1",
        password="should-not-be-forwarded",
        security="kerberos",
        krb_token=b"t",
    )
    kwargs = DB2Core.build_rust_kwargs(cfg)
    assert "password" not in kwargs
    assert kwargs["krb_token"] == b"t"
    assert kwargs["port"] == 50_000
    assert kwargs["security"] == "kerberos"
    assert kwargs["statement_cache_capacity"] == cfg.statement_cache_size


def test_build_rust_kwargs_forwards_token_provider_unchanged() -> None:
    """When ``token_provider`` is configured, ``password`` is omitted and the same callable is forwarded."""

    def _provider() -> bytes:
        return b"fresh-token"

    cfg = DB2Config(
        host="db2.local",
        database="appdb",
        password="should-not-be-forwarded",
        security="kerberos+ssl",
        token_provider=_provider,
    )
    kwargs = DB2Core.build_rust_kwargs(cfg)
    assert "password" not in kwargs
    assert kwargs["token_provider"] is _provider
    assert kwargs["tls_enabled"] is True
    assert kwargs["port"] == 50_001


def test_build_rust_kwargs_forwards_password_when_no_token() -> None:
    """Password authentication forwards ``password`` and omits token kwargs."""
    cfg = DB2Config(host="db2.local", port=50_010, database="appdb", user="u", password="pw")
    kwargs = DB2Core.build_rust_kwargs(cfg)
    assert kwargs["password"] == "pw"
    assert kwargs["port"] == 50_010
    assert kwargs["enable_lowercase_column_names"] is True
    assert "krb_token" not in kwargs
    assert "token_provider" not in kwargs

    custom = DB2Config(host="db2.local", database="appdb", enable_lowercase_column_names=False)
    assert DB2Core.build_rust_kwargs(custom)["enable_lowercase_column_names"] is False
