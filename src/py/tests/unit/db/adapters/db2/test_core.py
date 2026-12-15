"""Unit tests for ``DB2Core`` option normalization, kwargs builder, and ``_DB2DriverBase``."""

import sys

import pytest

from vertebra.db.adapters.db2.config import DB2Config
from vertebra.db.adapters.db2.core import DB2_DIALECT_TAG, DB2Core
from vertebra.db.adapters.db2.driver import _DB2DriverBase
from vertebra.typing import ImproperConfigurationError, MissingDependencyError, reset_dependency_cache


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


def test_require_native_module_raises_missing_dependency_when_wheel_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Absent ``vertebra._db2`` raises ``MissingDependencyError`` naming ``vertebra-core[db2]``."""
    monkeypatch.setitem(sys.modules, "vertebra._db2", None)
    reset_dependency_cache("vertebra._db2")
    try:
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[db2\]") as exc_info:
            DB2Core.require_native_module()
        assert exc_info.value.package == "vertebra-core[db2]"
        assert exc_info.value.install_package == "vertebra-core[db2]"
    finally:
        reset_dependency_cache("vertebra._db2")


def test_db2_driver_base_slots_and_dialect_metadata() -> None:
    """``_DB2DriverBase`` declares empty ``__slots__`` and Db2 dialect metadata."""
    assert _DB2DriverBase.__slots__ == ()
    assert _DB2DriverBase.dialect == "db2"
    assert _DB2DriverBase.dialect_tag == 15
    assert DB2_DIALECT_TAG == 15
