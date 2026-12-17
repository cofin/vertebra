"""Unit tests for SybaseCore native bridge, normalizers, and _SybaseDriverBase."""

import sys
import types
from typing import Any, Literal

import pytest

from vertebra.db.adapters.sybase.config import SYBASE_DIALECT_TAG, SybaseConfig
from vertebra.db.adapters.sybase.core import SybaseCore, rewrite_sybase_placeholders
from vertebra.db.adapters.sybase.driver import _SybaseDriverBase
from vertebra.db.driver._common import CommonDriverMixin
from vertebra.typing import ImproperConfigurationError, MissingDependencyError, reset_dependency_cache

_VALID_CA = b"-----BEGIN CERTIFICATE-----\nCA\n-----END CERTIFICATE-----\n"
_VALID_CERT = b"-----BEGIN CERTIFICATE-----\nCERT\n-----END CERTIFICATE-----\n"
_VALID_KEY = b"-----BEGIN PRIVATE KEY-----\nKEY\n-----END PRIVATE KEY-----\n"


class _RecordingSybaseClient:
    """Fake native Sybase client recording constructor DSN and keyword arguments."""

    def __init__(self, dsn: str, **kwargs: Any) -> None:
        self.dsn = dsn
        self.kwargs = kwargs


def _install_fake_sybase_module(monkeypatch: pytest.MonkeyPatch) -> types.ModuleType:
    """Register a synthetic ``vertebra._sybase`` module with recording clients and placeholder rewriter."""
    fake_mod = types.ModuleType("vertebra._sybase")
    fake_mod.__dict__["SyncSybaseClient"] = _RecordingSybaseClient
    fake_mod.__dict__["AsyncSybaseClient"] = _RecordingSybaseClient
    fake_mod.__dict__["rewrite_sybase_placeholders"] = lambda sql: (sql.replace(":a", "?"), sql.count(":a"))
    monkeypatch.setitem(sys.modules, "vertebra._sybase", fake_mod)
    reset_dependency_cache("vertebra._sybase")
    return fake_mod


def test_require_native_module_raises_missing_dependency_when_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Missing ``vertebra._sybase`` raises MissingDependencyError naming ``vertebra-core[sybase]``."""
    monkeypatch.setitem(sys.modules, "vertebra._sybase", None)
    reset_dependency_cache("vertebra._sybase")
    try:
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[sybase\]") as exc_info:
            SybaseCore.require_native_module()
        assert exc_info.value.package == "vertebra-core[sybase]"
        assert exc_info.value.hint == "Install it with: uv add vertebra-core[sybase]"
    finally:
        reset_dependency_cache("vertebra._sybase")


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
            ca_pem=_VALID_CA,
            client_cert_pem=_VALID_CERT,
            client_key_pem=_VALID_KEY,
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
            "ca_pem": _VALID_CA,
            "client_cert_pem": _VALID_CERT,
            "client_key_pem": _VALID_KEY,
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
        reset_dependency_cache("vertebra._sybase")


def test_rewrite_sybase_placeholders_delegates_to_native_module(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """rewrite_sybase_placeholders delegates to vertebra._sybase.rewrite_sybase_placeholders."""
    _install_fake_sybase_module(monkeypatch)
    try:
        assert rewrite_sybase_placeholders("SELECT :a") == ("SELECT ?", 1)
    finally:
        reset_dependency_cache("vertebra._sybase")


def test_sybase_driver_base_slots_and_inheritance() -> None:
    """_SybaseDriverBase declares empty __slots__, inherits CommonDriverMixin, and sets dialect metadata."""
    assert _SybaseDriverBase.__slots__ == ()
    assert issubclass(_SybaseDriverBase, CommonDriverMixin)
    assert _SybaseDriverBase.dialect == "sybase"
    assert _SybaseDriverBase.dialect_tag == SYBASE_DIALECT_TAG == 16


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
        reset_dependency_cache("vertebra._sybase")
