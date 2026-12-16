"""Unit tests for DATABRICKS_DIALECT_TAG and DatabricksConfig."""

import ast
import hashlib
from pathlib import Path
from typing import Any

import pytest

from vertebra._vertebra import LeaseBroker
from vertebra.db.adapters.databricks import config as databricks_config_module
from vertebra.db.adapters.databricks.auth import DEFAULT_OAUTH_SCOPE, DatabricksTokenProvider
from vertebra.db.adapters.databricks.config import DATABRICKS_DIALECT_TAG, DatabricksConfig
from vertebra.db.driver import _common as driver_common
from vertebra.typing import ImproperConfigurationError


def test_databricks_dialect_tag_exported_in_common() -> None:
    """DATABRICKS_DIALECT_TAG equals 13 and is exported from vertebra.db.driver._common."""
    assert driver_common.DATABRICKS_DIALECT_TAG == 13
    assert DATABRICKS_DIALECT_TAG == 13
    assert "DATABRICKS_DIALECT_TAG" in driver_common.__all__
    assert DatabricksConfig.dialect == "databricks"
    assert DatabricksConfig.dialect_tag == 13
    assert DatabricksConfig.url_schemes == ("databricks",)
    assert DatabricksConfig.driver_module == "vertebra.db.adapters.databricks.driver"
    assert DatabricksConfig.sync_driver_name == "SyncDatabricksDriver"
    assert DatabricksConfig.async_driver_name == "AsyncDatabricksDriver"
    assert DatabricksConfig.requires_statement_autocommit is False
    assert not hasattr(DatabricksConfig(), "tls_profile")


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


def test_databricks_config_accepts_typed_broker_with_no_extensions_import() -> None:
    """DatabricksConfig accepts a LeaseBroker and imports nothing upward from vertebra.extensions."""
    broker = LeaseBroker(pool_size=2, max_overflow=0)
    cfg = DatabricksConfig(
        host="adb-1.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        broker=broker,
    )
    assert cfg.broker is broker

    assert databricks_config_module.__file__ is not None
    source = Path(databricks_config_module.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    imports: list[Any] = [
        node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module is not None
    ] + [alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names]
    assert not any(str(mod).startswith("vertebra.extensions") for mod in imports)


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
