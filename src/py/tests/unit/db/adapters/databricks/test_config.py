"""Unit tests for DATABRICKS_DIALECT_TAG, DatabricksConfig, and DatabricksCore."""

import base64
import hashlib
import sys
import types
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, Literal, cast

import pytest

from vertebra.db.adapters.databricks.auth import DEFAULT_OAUTH_SCOPE, DatabricksTokenProvider
from vertebra.db.adapters.databricks.config import DatabricksConfig
from vertebra.db.adapters.databricks.core import DatabricksCore
from vertebra.typing import ImproperConfigurationError, reset_dependency_cache
from vertebra.utils.serializers import decode_json


def test_databricks_tls_defaults() -> None:
    """DatabricksConfig defaults to compatible TLS with no client certificate identity."""
    default_cfg = DatabricksConfig()
    assert default_cfg.client_cert_pem is None
    assert default_cfg.client_key_pem is None
    assert default_cfg.tls_profile == "compatible"


@pytest.mark.parametrize(
    "scheme",
    [
        "databricks",
        "databricks+vtb",
        "databricks+vertebra",
        "databricks+vtb_async",
        "databricks+vertebra_async",
    ],
)
def test_from_url_accepts_all_databricks_schemes_and_overrides(scheme: str) -> None:
    """from_url parses PAT, host, port, catalog, schema, query params, and applies overrides last."""
    url = (
        f"{scheme}://dapi-url-token@adb-12345.azuredatabricks.net:8443/main_cat/analytics"
        "?http_path=sql/1.0/warehouses/wh99&warehouse_id=wh99&protocol=rest"
        "&disposition=inline&wait_timeout_secs=25&query_timeout_ms=12000"
        "&auth_type=pat&cli_provider=az&config_profile=staging"
    )
    cfg = DatabricksConfig.from_url(
        url,
        token="dapi-override-token",
        catalog="override_cat",
        wait_timeout_secs=40,
    )
    assert cfg.host == "https://adb-12345.azuredatabricks.net:8443"
    assert cfg.http_path == "/sql/1.0/warehouses/wh99"
    assert cfg.warehouse_id == "wh99"
    assert cfg.catalog == "override_cat"
    assert cfg.schema == "analytics"
    assert cfg.token == "dapi-override-token"
    assert cfg.protocol == "rest"
    assert cfg.disposition == "inline"
    assert cfg.wait_timeout_secs == 40
    assert cfg.query_timeout_ms == 12000
    assert cfg.auth_type == "pat"
    assert cfg.cli_provider == "az"
    assert cfg.config_profile == "staging"
    assert cfg.oauth_scope == DEFAULT_OAUTH_SCOPE
    assert cfg.dsn == url


def test_from_url_preserves_cluster_http_path_with_auto_protocol() -> None:
    """Cluster http_path stays intact and protocol defaults to auto."""
    cfg = DatabricksConfig.from_url(
        "databricks://dapi-cluster@adb-999.cloud.databricks.com"
        "?http_path=/sql/protocolv1/o/123456789/0102-030405-abcde&scheme=http"
    )
    assert cfg.host == "http://adb-999.cloud.databricks.com"
    assert cfg.http_path == "/sql/protocolv1/o/123456789/0102-030405-abcde"
    assert cfg.protocol == "auto"
    assert cfg.token == "dapi-cluster"


@pytest.mark.parametrize(
    "bad_url",
    [
        "postgresql://localhost/db",
        "https://adb-123.azuredatabricks.net",
        "databricks:///main/default",
        "databricks://@:443/main",
        "databricks://adb-123.azuredatabricks.net?protocol=grpc",
        "databricks://adb-123.azuredatabricks.net?disposition=stream",
        "databricks://adb-123.azuredatabricks.net?scheme=ftp",
        "databricks://adb-123.azuredatabricks.net?wait_timeout_secs=abc",
        "databricks://adb-123.azuredatabricks.net?cli_provider=aws",
        "databricks://adb-123.azuredatabricks.net?auth_type=kerberos",
    ],
)
def test_from_url_rejects_invalid_urls(bad_url: str) -> None:
    """Unsupported schemes, blank hosts, and invalid query values raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        DatabricksConfig.from_url(bad_url)


def test_pool_key_hashes_secrets_and_returns_none_with_token_provider() -> None:
    """pool_key hashes token and client_secret with SHA-256 and returns None when token_provider is set."""
    raw_token = "dapi_super_secret_pat_12345"
    raw_secret = "oauth_super_secret_67890"
    cfg_a = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token=raw_token,
        client_id="cid",
        client_secret=raw_secret,
    )
    cfg_b = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token="dapi_different_pat",
        client_id="cid",
        client_secret=raw_secret,
    )
    key_a = cfg_a.pool_key()
    key_b = cfg_b.pool_key()
    assert key_a is not None
    assert key_b is not None
    assert key_a != key_b
    assert hash(key_a) != hash(key_b)

    serialized = " ".join(str(part) for part in key_a)
    assert raw_token not in serialized
    assert raw_secret not in serialized
    assert hashlib.sha256(raw_token.encode("utf-8")).hexdigest() in key_a
    assert hashlib.sha256(raw_secret.encode("utf-8")).hexdigest() in key_a
    assert raw_token not in repr(cfg_a)
    assert raw_secret not in repr(cfg_a)

    cb_cfg = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token_provider=lambda: "dynamic-token",
    )
    assert cb_cfg.pool_key() is None

    provider_cfg = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token_provider=DatabricksTokenProvider(
            host="adb-1.azuredatabricks.net",
            token="dapi-tok",
            environ={},
        ),
    )
    assert provider_cfg.pool_key() is None


def test_effective_host_and_path_normalization_and_dsn_fallback() -> None:
    """effective_host_and_path falls back to dsn, adds missing leading /, and derives warehouse paths."""
    cfg_direct = DatabricksConfig(
        host="adb-1.azuredatabricks.net/",
        http_path="sql/1.0/warehouses/wh1/",
    )
    assert cfg_direct.effective_host_and_path() == (
        "https://adb-1.azuredatabricks.net",
        "/sql/1.0/warehouses/wh1",
    )

    cfg_dsn = DatabricksConfig(
        dsn="databricks://tok@adb-2.azuredatabricks.net?http_path=sql/1.0/endpoints/ep2",
    )
    assert cfg_dsn.effective_host_and_path() == (
        "https://adb-2.azuredatabricks.net",
        "/sql/1.0/endpoints/ep2",
    )

    cfg_wh = DatabricksConfig(
        host="http://127.0.0.1:8080/",
        warehouse_id="wh42",
        wait_timeout_secs=0,
    )
    assert cfg_wh.effective_host_and_path() == (
        "http://127.0.0.1:8080",
        "/sql/1.0/warehouses/wh42",
    )


@pytest.mark.parametrize("bad_timeout", [-1, 1, 2, 3, 4, 51, 120])
def test_effective_host_and_path_rejects_invalid_wait_timeout_secs(bad_timeout: int) -> None:
    """wait_timeout_secs outside 0 or 5..=50 raises ImproperConfigurationError."""
    cfg = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        wait_timeout_secs=bad_timeout,
    )
    with pytest.raises(ImproperConfigurationError, match="wait_timeout_secs"):
        cfg.effective_host_and_path()


@pytest.mark.parametrize("valid_timeout", [0, 5, 30, 50])
def test_effective_host_and_path_accepts_valid_wait_timeout_secs(valid_timeout: int) -> None:
    """wait_timeout_secs of 0 or within 5..=50 succeeds."""
    cfg = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        wait_timeout_secs=valid_timeout,
    )
    assert cfg.effective_host_and_path() == (
        "https://adb-1.azuredatabricks.net",
        "/sql/1.0/warehouses/wh1",
    )


def test_effective_host_and_path_rejects_missing_host_or_path() -> None:
    """Missing host or missing http_path/warehouse_id raises ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        DatabricksConfig(http_path="/sql/1.0/warehouses/wh1").effective_host_and_path()
    with pytest.raises(ImproperConfigurationError):
        DatabricksConfig(host="adb-1.azuredatabricks.net").effective_host_and_path()


@pytest.mark.parametrize("bad_protocol", ["grpc", "http", "ws", "AUTO", ""])
def test_databricks_config_rejects_invalid_protocol_on_init(bad_protocol: str) -> None:
    """Direct construction rejects unsupported wire protocol values with ImproperConfigurationError."""
    bad_value: Any = bad_protocol
    with pytest.raises(ImproperConfigurationError, match="Unsupported Databricks protocol"):
        DatabricksConfig(
            host="adb-1.azuredatabricks.net",
            http_path="/sql/1.0/warehouses/wh1",
            protocol=bad_value,
        )


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        ({"http_path": "/sql/1.0/warehouses/wh1", "protocol": "auto"}, "rest"),
        ({"http_path": "/sql/1.0/endpoints/ep1", "protocol": "auto"}, "rest"),
        ({"warehouse_id": "wh1", "protocol": "auto"}, "rest"),
        ({"http_path": "/sql/1.0/warehouses/wh1", "protocol": "rest"}, "rest"),
        ({"http_path": "/sql/1.0/warehouses/wh1", "protocol": "thrift"}, "thrift"),
        ({"http_path": "/sql/protocolv1/o/12345/0102-cluster", "protocol": "auto"}, "thrift"),
        (
            {
                "http_path": "/sql/protocolv1/o/12345/0102-cluster",
                "warehouse_id": "wh1",
                "protocol": "auto",
            },
            "rest",
        ),
        ({"http_path": "/custom/thrift/endpoint", "protocol": "auto"}, "thrift"),
        (
            {"dsn": "databricks://test-token-placeholder@adb-1.azuredatabricks.net?http_path=/sql/protocolv1/o/1/c-1"},
            "thrift",
        ),
    ],
)
def test_resolved_protocol_matches_transport_rules(
    kwargs: dict[str, Any],
    expected: str,
) -> None:
    """``resolved_protocol`` resolves REST vs Thrift consistently with the Rust transport rules."""
    cfg = DatabricksConfig(host="adb-1.azuredatabricks.net", **kwargs)
    assert cfg.resolved_protocol() == expected


def _expected_tls_fingerprint(cert: bytes, key: bytes) -> str:
    """Compute the expected length-prefixed SHA-256 fingerprint for a client TLS PEM pair."""
    hasher = hashlib.sha256()
    hasher.update(len(cert).to_bytes(8, "big"))
    hasher.update(cert)
    hasher.update(len(key).to_bytes(8, "big"))
    hasher.update(key)
    return hasher.hexdigest()


def test_pool_key_partitions_tls_identity_and_profile_and_redacts_repr() -> None:
    """Equal text/bytes PEMs share a pool_key; distinct cert, key, or profile separates pools; repr omits identity."""
    cert_text = "-----BEGIN CERTIFICATE-----\nCERT-A-MATERIAL\n-----END CERTIFICATE-----\n"
    key_text = "-----BEGIN PRIVATE KEY-----\nKEY-A-SECRET\n-----END PRIVATE KEY-----\n"
    cert_bytes = cert_text.encode("utf-8")
    key_bytes = key_text.encode("utf-8")

    cfg_default = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token="dapi-tok",
    )
    cfg_strict_no_id = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token="dapi-tok",
        tls_profile="strict",
    )
    cfg_text = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token="dapi-tok",
        client_cert_pem=cert_text,
        client_key_pem=key_text,
    )
    cfg_bytes = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token="dapi-tok",
        client_cert_pem=cert_bytes,
        client_key_pem=key_bytes,
    )
    cfg_other_cert = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token="dapi-tok",
        client_cert_pem="-----BEGIN CERTIFICATE-----\nCERT-B-MATERIAL\n-----END CERTIFICATE-----\n",
        client_key_pem=key_text,
    )
    cfg_other_key = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token="dapi-tok",
        client_cert_pem=cert_text,
        client_key_pem="-----BEGIN PRIVATE KEY-----\nKEY-B-SECRET\n-----END PRIVATE KEY-----\n",
    )
    cfg_strict_id = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token="dapi-tok",
        client_cert_pem=cert_text,
        client_key_pem=key_text,
        tls_profile="strict",
    )

    key_default = cfg_default.pool_key()
    key_strict_no_id = cfg_strict_no_id.pool_key()
    key_text_id = cfg_text.pool_key()
    key_bytes_id = cfg_bytes.pool_key()
    key_other_cert = cfg_other_cert.pool_key()
    key_other_key = cfg_other_key.pool_key()
    key_strict_id = cfg_strict_id.pool_key()

    assert key_default is not None
    assert key_strict_no_id is not None
    assert key_text_id is not None
    assert key_bytes_id is not None
    assert key_other_cert is not None
    assert key_other_key is not None
    assert key_strict_id is not None

    assert key_default[-2:] == (None, "compatible")
    assert key_strict_no_id[-2:] == (None, "strict")
    expected_fp = _expected_tls_fingerprint(cert_bytes, key_bytes)
    assert key_text_id[-2:] == (expected_fp, "compatible")
    assert key_text_id == key_bytes_id
    assert key_strict_id[-2:] == (expected_fp, "strict")
    assert len({key_default, key_strict_no_id, key_text_id, key_other_cert, key_other_key, key_strict_id}) == 6

    cfg_boundary_a = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        client_cert_pem="AB",
        client_key_pem="C",
    )
    cfg_boundary_b = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        client_cert_pem="A",
        client_key_pem="BC",
    )
    assert cfg_boundary_a.pool_key() != cfg_boundary_b.pool_key()

    serialized_key = " ".join(str(part) for part in key_text_id)
    assert "CERT-A-MATERIAL" not in serialized_key
    assert "KEY-A-SECRET" not in serialized_key
    rendered = repr(cfg_text)
    assert "CERT-A-MATERIAL" not in rendered
    assert "KEY-A-SECRET" not in rendered
    assert "client_cert_pem" not in rendered
    assert "client_key_pem" not in rendered

    dsn_cfg = DatabricksConfig.from_url(
        "databricks://dapi-tok@adb-1.azuredatabricks.net?http_path=/sql/1.0/warehouses/wh1&tls_profile=strict",
        client_cert_pem=cert_bytes,
        client_key_pem=key_bytes,
    )
    assert dsn_cfg.pool_key() == key_strict_id

    provider_cfg = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token_provider=lambda: "dynamic-token",
        client_cert_pem=cert_text,
        client_key_pem=key_text,
        tls_profile="strict",
    )
    assert provider_cfg.pool_key() is None


@pytest.mark.parametrize(
    ("kwargs", "match_pattern"),
    [
        ({"client_cert_pem": "CERT"}, "must both be provided together"),
        ({"client_key_pem": "KEY"}, "must both be provided together"),
        ({"client_cert_pem": "", "client_key_pem": "KEY"}, "non-empty"),
        ({"client_cert_pem": "   \n\t ", "client_key_pem": "KEY"}, "non-empty"),
        ({"client_cert_pem": "CERT", "client_key_pem": b""}, "non-empty"),
        ({"client_cert_pem": "CERT", "client_key_pem": b"  \r\n "}, "non-empty"),
        ({"client_cert_pem": "CERT\x00BAD", "client_key_pem": "KEY"}, "NUL"),
        ({"client_cert_pem": 123, "client_key_pem": "KEY"}, "bytes or str"),
        ({"tls_profile": "modern"}, "expected `compatible` or `strict`"),
        ({"tls_profile": ""}, "expected `compatible` or `strict`"),
        ({"tls_profile": 123}, "expected `compatible` or `strict`"),
        ({"host": "http://127.0.0.1:8080", "tls_profile": "strict"}, "https://"),
        (
            {"host": "http://127.0.0.1:8080", "client_cert_pem": "CERT", "client_key_pem": "KEY"},
            "https://",
        ),
        (
            {
                "host": "",
                "dsn": "databricks://tok@127.0.0.1:8080?scheme=http&http_path=/sql/1.0/warehouses/wh1",
                "tls_profile": "strict",
            },
            "https://",
        ),
        (
            {
                "host": "",
                "dsn": "databricks://tok@127.0.0.1:8080?scheme=http&http_path=/sql/1.0/warehouses/wh1",
                "client_cert_pem": "CERT",
                "client_key_pem": "KEY",
            },
            "https://",
        ),
    ],
)
def test_databricks_config_rejects_malformed_tls_identity_profiles_and_cleartext(
    kwargs: dict[str, Any],
    match_pattern: str,
) -> None:
    """Reject unpaired/blank/typed identity inputs, unknown profiles, and HTTP hosts with identity or strict TLS."""
    base: dict[str, Any] = {
        "host": "adb-1.azuredatabricks.net",
        "http_path": "/sql/1.0/warehouses/wh1",
    }
    base.update(kwargs)
    with pytest.raises(ImproperConfigurationError, match=match_pattern):
        DatabricksConfig(**base)


@pytest.mark.parametrize(
    ("url", "overrides", "match_pattern"),
    [
        ("databricks://adb-1.azuredatabricks.net?tls_profile=modern", {}, "expected `compatible` or `strict`"),
        ("databricks://adb-1.azuredatabricks.net?tls_profile=", {}, "expected `compatible` or `strict`"),
        ("databricks://adb-1.azuredatabricks.net?scheme=http&tls_profile=strict", {}, "https://"),
        (
            "databricks://adb-1.azuredatabricks.net?scheme=http",
            {"client_cert_pem": "CERT", "client_key_pem": "KEY"},
            "https://",
        ),
        ("databricks://adb-1.azuredatabricks.net?client_cert_pem=CERT", {}, "client_cert_pem"),
        ("databricks://adb-1.azuredatabricks.net?client_key_pem=KEY", {}, "client_key_pem"),
        ("databricks://adb-1.azuredatabricks.net?client_cert_pem=", {}, "client_cert_pem"),
        ("databricks://adb-1.azuredatabricks.net?CLIENT_KEY_PEM=KEY", {}, "client_key_pem"),
    ],
)
def test_from_url_rejects_invalid_tls_profile_cleartext_and_identity_url_params(
    url: str,
    overrides: dict[str, Any],
    match_pattern: str,
) -> None:
    """from_url rejects unknown tls_profile, cleartext strict/mTLS, and identity query parameters."""
    with pytest.raises(ImproperConfigurationError, match=match_pattern):
        DatabricksConfig.from_url(url, **overrides)


def test_explicit_https_host_overrides_http_dsn_for_strict_tls() -> None:
    """An explicit HTTPS host satisfies the effective-host check even when dsn uses http."""
    cfg = DatabricksConfig(
        host="https://adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        dsn="databricks://tok@127.0.0.1:8080?scheme=http&http_path=/sql/1.0/warehouses/wh1",
        client_cert_pem="CERT",
        client_key_pem="KEY",
        tls_profile=cast("Literal['compatible', 'strict']", " Strict "),
    )
    assert cfg.tls_profile == "strict"
    assert cfg.effective_host_and_path() == (
        "https://adb-1.azuredatabricks.net",
        "/sql/1.0/warehouses/wh1",
    )


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("auth_branch", ["static", "callback"])
@pytest.mark.parametrize("tls_profile", ["compatible", "strict"])
def test_databricks_core_forwards_tls_options_on_both_client_and_auth_branches(
    monkeypatch: pytest.MonkeyPatch,
    mode: Literal["sync", "async"],
    auth_branch: Literal["static", "callback"],
    tls_profile: Literal["compatible", "strict"],
) -> None:
    """DatabricksCore forwards client_cert_pem, client_key_pem, and tls_profile to sync/async native clients only."""
    recorded: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []
    provider_kwargs: list[dict[str, Any]] = []

    class _FakeNativeModule:
        @staticmethod
        def SyncDatabricksClient(*args: Any, **kwargs: Any) -> dict[str, Any]:
            recorded.append(("sync", args, kwargs))
            return {"kind": "sync", "kwargs": kwargs}

        @staticmethod
        def AsyncDatabricksClient(*args: Any, **kwargs: Any) -> dict[str, Any]:
            recorded.append(("async", args, kwargs))
            return {"kind": "async", "kwargs": kwargs}

    orig_build_provider = DatabricksCore.build_token_provider

    def _spy_build_provider(config: DatabricksConfig, **kwargs: Any) -> DatabricksTokenProvider:
        provider_kwargs.append(kwargs)
        return orig_build_provider(config, **kwargs)

    monkeypatch.setattr(DatabricksCore, "load_native_module", staticmethod(_FakeNativeModule))
    monkeypatch.setattr(DatabricksCore, "build_token_provider", staticmethod(_spy_build_provider))

    cert = "-----BEGIN CERTIFICATE-----\nCERT-FORWARD\n-----END CERTIFICATE-----\n"
    key = b"-----BEGIN PRIVATE KEY-----\nKEY-FORWARD\n-----END PRIVATE KEY-----\n"
    cfg = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token="dapi-static-tok" if auth_branch == "static" else None,
        token_provider=(lambda: "dapi-cb-tok") if auth_branch == "callback" else None,
        client_cert_pem=cert,
        client_key_pem=key,
        tls_profile=tls_profile,
    )

    if mode == "sync":
        DatabricksCore.create_sync_rust_client(cfg)
    else:
        DatabricksCore.create_async_rust_client(cfg)

    assert len(recorded) == 1
    kind, args, kwargs = recorded[0]
    assert kind == mode
    assert args == ("https://adb-1.azuredatabricks.net", "/sql/1.0/warehouses/wh1")
    assert kwargs["client_cert_pem"] == cert
    assert kwargs["client_key_pem"] == key
    assert kwargs["tls_profile"] == tls_profile
    if auth_branch == "static":
        assert kwargs["token"] == "dapi-static-tok"
        assert "token_provider" not in kwargs
    else:
        assert callable(kwargs["token_provider"])
        assert "token" not in kwargs
    assert provider_kwargs == [{}]


class _RecordingNativeClient:
    """Fake native Databricks client capturing constructor arguments."""

    def __init__(self, host: str, http_path: str = "", **kwargs: Any) -> None:
        self.host = host
        self.http_path = http_path
        self.kwargs = kwargs


def _install_fake_native_module(monkeypatch: pytest.MonkeyPatch) -> types.ModuleType:
    """Register a synthetic ``vertebra.db.adapters.databricks._native`` module with recording client classes."""
    fake_mod = types.ModuleType("vertebra.db.adapters.databricks._native")
    fake_mod.__dict__["SyncDatabricksClient"] = _RecordingNativeClient
    fake_mod.__dict__["AsyncDatabricksClient"] = _RecordingNativeClient
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.databricks._native", fake_mod)
    reset_dependency_cache("vertebra.db.adapters.databricks._native")
    return fake_mod


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_create_rust_client_passes_only_token_for_pat_config(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PAT configurations pass ``token=`` only and forward workspace, catalog, and protocol options."""
    _install_fake_native_module(monkeypatch)
    try:
        cfg = DatabricksConfig(
            host="adb-123.azuredatabricks.net",
            http_path="sql/1.0/warehouses/wh1",
            token="dapi-secret-pat",
            catalog="main",
            schema="analytics",
            protocol="rest",
            wait_timeout_secs=20,
            query_timeout_ms=5000,
            disposition="inline",
            user_agent="vertebra-test/1.0",
        )
        client: Any = (
            DatabricksCore.create_sync_rust_client(cfg)
            if mode == "sync"
            else DatabricksCore.create_async_rust_client(cfg)
        )
        assert isinstance(client, _RecordingNativeClient)
        assert client.host == "https://adb-123.azuredatabricks.net"
        assert client.http_path == "/sql/1.0/warehouses/wh1"
        assert client.kwargs["token"] == "dapi-secret-pat"
        assert "token_provider" not in client.kwargs
        assert client.kwargs["catalog"] == "main"
        assert client.kwargs["schema"] == "analytics"
        assert client.kwargs["protocol"] == "rest"
        assert client.kwargs["wait_timeout_secs"] == 20
        assert client.kwargs["query_timeout_ms"] == 5000
        assert client.kwargs["disposition"] == "inline"
        assert client.kwargs["user_agent"] == "vertebra-test/1.0"
    finally:
        reset_dependency_cache("vertebra.db.adapters.databricks._native")


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_create_rust_client_passes_only_token_provider_for_oauth_config(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OAuth M2M configurations pass a callable ``token_provider=`` only without ``token=``."""
    _install_fake_native_module(monkeypatch)
    try:
        cfg = DatabricksConfig(
            host="adb-123.azuredatabricks.net",
            http_path="/sql/1.0/warehouses/wh1",
            client_id="sp-client-id",
            client_secret="sp-client-secret",
            auth_type="oauth-m2m",
        )
        client: Any = (
            DatabricksCore.create_sync_rust_client(cfg)
            if mode == "sync"
            else DatabricksCore.create_async_rust_client(cfg)
        )
        assert isinstance(client, _RecordingNativeClient)
        assert "token" not in client.kwargs
        assert callable(client.kwargs["token_provider"])
    finally:
        reset_dependency_cache("vertebra.db.adapters.databricks._native")


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_create_rust_client_passes_through_caller_token_provider_callback(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Caller-supplied ``config.token_provider`` passes through as ``token_provider=`` only."""
    _install_fake_native_module(monkeypatch)
    seen_force: list[bool] = []

    def _custom_cb(force_refresh: bool = False) -> str:
        seen_force.append(force_refresh)
        return "dapi-refreshed" if force_refresh else "dapi-initial"

    try:
        cfg = DatabricksConfig(
            host="adb-123.azuredatabricks.net",
            http_path="/sql/1.0/warehouses/wh1",
            token_provider=_custom_cb,
        )
        client: Any = (
            DatabricksCore.create_sync_rust_client(cfg)
            if mode == "sync"
            else DatabricksCore.create_async_rust_client(cfg)
        )
        assert "token" not in client.kwargs
        cb = client.kwargs["token_provider"]
        assert callable(cb)
        assert cb(False) == "dapi-initial"
        assert cb(True) == "dapi-refreshed"
        assert seen_force == [False, True]
    finally:
        reset_dependency_cache("vertebra.db.adapters.databricks._native")


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_create_rust_client_passes_through_caller_token_provider_instance(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An explicit ``DatabricksTokenProvider`` on ``config.token_provider`` routes through ``token_provider=``."""
    _install_fake_native_module(monkeypatch)
    explicit_provider = DatabricksTokenProvider(
        host="adb-123.azuredatabricks.net",
        token="dapi-from-provider",
        environ={},
    )
    try:
        cfg = DatabricksConfig(
            host="adb-123.azuredatabricks.net",
            http_path="/sql/1.0/warehouses/wh1",
            token_provider=explicit_provider,
        )
        assert DatabricksCore.build_token_provider(cfg) is explicit_provider
        client: Any = (
            DatabricksCore.create_sync_rust_client(cfg)
            if mode == "sync"
            else DatabricksCore.create_async_rust_client(cfg)
        )
        assert "token" not in client.kwargs
        assert client.kwargs["token_provider"](False) == "dapi-from-provider"
    finally:
        reset_dependency_cache("vertebra.db.adapters.databricks._native")


def test_build_token_provider_extracts_dsn_token_fallback() -> None:
    """``build_token_provider`` falls back to credentials embedded in ``config.dsn``."""
    cfg = DatabricksConfig(
        dsn="databricks://dapi-from-dsn@adb-123.azuredatabricks.net?http_path=/sql/1.0/warehouses/wh1",
    )
    provider = DatabricksCore.build_token_provider(cfg, environ={})
    assert provider.is_static() is True
    assert provider.get_token() == "dapi-from-dsn"


@pytest.mark.parametrize("empty_value", [None, "", [], (), {}])
def test_encode_parameters_json_returns_none_for_empty_inputs(empty_value: Any) -> None:
    """``None`` and empty strings, sequences, and mappings return ``None``."""
    assert DatabricksCore.encode_parameters_json(empty_value) is None


def test_encode_parameters_json_returns_pre_encoded_string_unchanged() -> None:
    """A non-empty JSON string passes through ``encode_parameters_json`` unchanged."""
    raw = '[{"name":"id","type":"BIGINT","value":"42"}]'
    assert DatabricksCore.encode_parameters_json(raw) == raw


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (True, {"type": "BOOLEAN", "value": "true"}),
        (False, {"type": "BOOLEAN", "value": "false"}),
        (42, {"type": "BIGINT", "value": "42"}),
        (3.25, {"type": "DOUBLE", "value": "3.25"}),
        (Decimal("123.450"), {"type": "DECIMAL", "value": "123.450"}),
        (date(2026, 12, 8), {"type": "DATE", "value": "2026-12-08"}),
        (
            datetime(2026, 12, 8, 1, 2, 3, tzinfo=UTC),
            {"type": "TIMESTAMP", "value": "2026-12-08T01:02:03+00:00"},
        ),
        (
            b"\x00\x01abc",
            {"type": "BINARY", "value": base64.b64encode(b"\x00\x01abc").decode("ascii")},
        ),
        (None, {"type": "VOID"}),
        ("hello", {"type": "STRING", "value": "hello"}),
    ],
)
def test_encode_parameters_json_positional_and_named_types(
    value: Any,
    expected: dict[str, str],
) -> None:
    """Positional and named parameter descriptors map every Python scalar type accurately."""
    positional_raw = DatabricksCore.encode_parameters_json([value])
    assert positional_raw is not None
    positional_decoded = decode_json(positional_raw)
    assert positional_decoded == [expected]
    assert "name" not in positional_decoded[0]
    if value is None:
        assert "value" not in positional_decoded[0]

    named_raw = DatabricksCore.encode_parameters_json({":param_x": value})
    assert named_raw is not None
    named_decoded = decode_json(named_raw)
    expected_named = {"name": "param_x", **expected}
    assert named_decoded == [expected_named]
    if value is None:
        assert "value" not in named_decoded[0]
