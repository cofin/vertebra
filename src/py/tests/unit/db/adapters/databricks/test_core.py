"""Unit tests for DatabricksCore native bridge, token wiring, and parameter JSON encoding."""

import base64
import sys
import types
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, Literal

import pytest

from vertebra.db.adapters.databricks.auth import DatabricksTokenProvider
from vertebra.db.adapters.databricks.config import DatabricksConfig
from vertebra.db.adapters.databricks.core import DatabricksCore
from vertebra.typing import MissingDependencyError, reset_dependency_cache
from vertebra.utils.serializers import decode_json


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


def test_load_native_module_raises_missing_dependency_when_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Missing ``vertebra.db.adapters.databricks._native`` raises MissingDependencyError naming ``vertebra-core[databricks]``."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.databricks._native", None)
    reset_dependency_cache("vertebra.db.adapters.databricks._native")
    try:
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[databricks\]") as exc_info:
            DatabricksCore.load_native_module()
        assert exc_info.value.package == "vertebra-core[databricks]"
        assert exc_info.value.hint == "Install it with: uv add vertebra-core[databricks]"
    finally:
        reset_dependency_cache("vertebra.db.adapters.databricks._native")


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
