"""Unit tests for Oracle adapter configuration, URLs, wallets, relay options, and TLS profiles."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import pytest

import vertebra._oracle as _oracle
from tests.unit.db.adapters.oracle._doubles import (
    _MOCK_OAUTH_TOKEN,
    _build_wallet_zip_bytes,
)
from vertebra.db.adapters.oracle.config import (
    DEFAULT_ORACLE_DSN,
    OracleConfig,
    OracleConnectDescriptor,
    OracleDRCPConfig,
    OracleDriverFeatures,
    OracleTopologyConfig,
    OracleWallet,
)
from vertebra.db.driver import (
    InterfaceError,
)
from vertebra.extensions.sqlspec.adapters.oracle import OracleAsyncConfig, OracleSyncConfig
from vertebra.extensions.sqlspec.adapters.oracle._typing import OracleConnectionParams, OraclePoolParams
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from pathlib import Path


@pytest.mark.parametrize(
    ("kwargs", "expected_host", "expected_port", "expected_service", "expected_sid", "expected_protocol"),
    [
        (
            {},
            "localhost",
            1521,
            "FREEPDB1",
            None,
            "TCP",
        ),
        (
            {"host": "db.internal", "port": 1530, "service_name": "ORCLPDB1"},
            "db.internal",
            1530,
            "ORCLPDB1",
            None,
            "TCP",
        ),
        (
            {"host": "legacy.internal", "port": 1521, "sid": "ORCLSID"},
            "legacy.internal",
            1521,
            None,
            "ORCLSID",
            "TCP",
        ),
        (
            {"dsn": "oracle://rac.internal:1525/PROD"},
            "rac.internal",
            1525,
            "PROD",
            None,
            "TCP",
        ),
        (
            {
                "connect_descriptor_str": (
                    "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=explicit.internal)(PORT=1522))"
                    "(CONNECT_DATA=(SERVICE_NAME=EXPLICIT_SVC)))"
                ),
                "dsn": "oracle://rac.internal:1525/PROD",
                "host": "db.internal",
            },
            "explicit.internal",
            1522,
            "EXPLICIT_SVC",
            None,
            "TCPS",
        ),
    ],
)
def test_oracle_config_connect_descriptor_precedence(
    kwargs: dict[str, Any],
    expected_host: str,
    expected_port: int,
    expected_service: str | None,
    expected_sid: str | None,
    expected_protocol: str,
) -> None:
    """Verify descriptor precedence in `OracleConfig.connect_descriptor()`."""
    cfg = OracleConfig(**kwargs)
    assert DEFAULT_ORACLE_DSN == "oracle://localhost:1521/FREEPDB1"
    desc = cfg.connect_descriptor()
    assert isinstance(desc, OracleConnectDescriptor)
    assert desc.host == expected_host
    assert desc.port == expected_port
    assert desc.service_name == expected_service
    assert desc.sid == expected_sid
    assert desc.protocol == expected_protocol


@pytest.mark.parametrize(
    "bad_kwargs",
    [
        {"host": "memory"},
        {"host": ":memory:"},
        {"dsn": ":memory:"},
        {"dsn": "memory://"},
        {"dsn": "oracle://:memory:"},
        {"dsn": "oracle://memory/FREEPDB1"},
        {"connect_descriptor_str": "memory"},
    ],
)
def test_oracle_rejects_synthetic_memory_endpoints_across_config_and_native_types(
    bad_kwargs: dict[str, Any],
) -> None:
    """Verify Python `OracleConfig` and Rust `_oracle` types reject synthetic memory endpoints."""
    with pytest.raises(ImproperConfigurationError):
        OracleConfig(**bad_kwargs)

    native_kwargs = dict(bad_kwargs)
    if "connect_descriptor_str" in native_kwargs:
        native_kwargs["connect_descriptor"] = native_kwargs.pop("connect_descriptor_str")
    with pytest.raises(InterfaceError):
        _oracle.SyncOracleClient(**native_kwargs)
    with pytest.raises(InterfaceError):
        _oracle.AsyncOracleClient(**native_kwargs)
    with pytest.raises(InterfaceError):
        _oracle.SyncOraclePool(min_size=0, max_size=1, **native_kwargs)
    with pytest.raises(InterfaceError):
        _oracle.AsyncOraclePool(min_size=0, max_size=1, **native_kwargs)


def test_oracle_config_topology_and_wallet_resolution(tmp_path: Path) -> None:
    """Verify `OracleTopologyConfig.to_tns_descriptor()` and `OracleWallet` alias resolution."""
    topo_cfg = OracleConfig(
        topology=OracleTopologyConfig(
            hosts=("rac1.internal", "rac2.internal"),
            port=1522,
            service_name="RAC_SVC",
            protocol="TCPS",
        ),
        host="ignored.internal",
    )
    topo_desc = topo_cfg.connect_descriptor()
    assert topo_desc.host == "rac1.internal"
    assert topo_desc.port == 1522
    assert topo_desc.service_name == "RAC_SVC"
    assert topo_desc.protocol == "TCPS"

    wallet_bytes = _build_wallet_zip_bytes()
    wallet_cfg = OracleConfig(wallet_zip=wallet_bytes, tns_alias="mydb_high")
    wallet_desc = wallet_cfg.connect_descriptor()
    assert wallet_desc.host == "adb.us-ashburn-1.oraclecloud.com"
    assert wallet_desc.port == 1522
    assert wallet_desc.service_name == "g1_mydb_high.adb.oraclecloud.com"
    assert wallet_desc.protocol == "TCPS"

    zip_file = tmp_path / "Wallet_MYDB.zip"
    zip_file.write_bytes(wallet_bytes)
    path_cfg = OracleConfig(
        wallet_path=str(zip_file),
        tns_alias="mydb_high",
        drcp=OracleDRCPConfig(cclass="APP_POOL", purity="SELF", connection_tag="ROLE=ADMIN"),
        auth_mode="token",
        access_token=_MOCK_OAUTH_TOKEN,
    )
    path_desc = path_cfg.connect_descriptor()
    assert path_desc.host == "adb.us-ashburn-1.oraclecloud.com"
    assert path_cfg.drcp.cclass == "APP_POOL"
    assert path_cfg.drcp.purity == "SELF"
    assert path_cfg.drcp.connection_tag == "ROLE=ADMIN"
    assert path_cfg.auth_mode == "token"
    assert path_cfg.access_token == _MOCK_OAUTH_TOKEN
    wallet = OracleWallet.from_path(zip_file)
    assert "MYDB_HIGH" in wallet.aliases


def test_oracle_config_relay_default() -> None:
    """Verify OracleConfig.enable_reset_relay defaults to True and propagates to kwargs."""
    cfg = OracleConfig()
    assert cfg.enable_reset_relay is True
    assert cfg.to_client_kwargs()["enable_reset_relay"] is True
    resolved_cfg, pool_kw = OracleConfig.resolve_pool_kwargs(cfg, {})
    assert resolved_cfg.enable_reset_relay is True
    assert pool_kw["enable_reset_relay"] is True


@pytest.mark.parametrize("enable_reset_relay", [True, False])
def test_oracle_config_relay_client_kwargs(enable_reset_relay: bool) -> None:
    """Verify OracleConfig.to_client_kwargs emits enable_reset_relay and keeps pool_key unchanged."""
    cfg = OracleConfig(enable_reset_relay=enable_reset_relay)
    assert cfg.enable_reset_relay is enable_reset_relay
    assert cfg.to_client_kwargs()["enable_reset_relay"] is enable_reset_relay
    assert cfg.pool_key() == OracleConfig(enable_reset_relay=not enable_reset_relay).pool_key()


@pytest.mark.parametrize("enable_reset_relay", [True, False])
def test_oracle_config_relay_pool_kwargs(enable_reset_relay: bool) -> None:
    """Verify resolve_pool_kwargs preserves enable_reset_relay from config and overrides."""
    resolved_from_cfg, kw_from_cfg = OracleConfig.resolve_pool_kwargs(
        OracleConfig(enable_reset_relay=enable_reset_relay),
        {},
    )
    assert resolved_from_cfg.enable_reset_relay is enable_reset_relay
    assert kw_from_cfg["enable_reset_relay"] is enable_reset_relay

    resolved_from_override, kw_from_override = OracleConfig.resolve_pool_kwargs(
        None,
        {"enable_reset_relay": enable_reset_relay},
    )
    assert resolved_from_override.enable_reset_relay is enable_reset_relay
    assert kw_from_override["enable_reset_relay"] is enable_reset_relay


@pytest.mark.parametrize("enable_reset_relay", [True, False])
def test_oracle_config_relay_native_construct(enable_reset_relay: bool) -> None:
    """Verify native Oracle clients and pools construct from OracleConfig kwargs for both relay states."""
    cfg = OracleConfig(
        host="nonexistent.invalid",
        port=1521,
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        enable_reset_relay=enable_reset_relay,
    )
    client_kw = cfg.to_client_kwargs()
    sync_client = _oracle.SyncOracleClient(**client_kw)
    is_closed = sync_client.closed
    assert is_closed is False
    sync_client.close()
    is_closed = sync_client.closed
    assert is_closed is True

    async_client = _oracle.AsyncOracleClient(**client_kw)
    is_closed = async_client.closed
    assert is_closed is False

    async def _close_async(obj: Any) -> None:
        await obj.close()

    asyncio.run(_close_async(async_client))
    is_closed = async_client.closed
    assert is_closed is True

    _, pool_kw = OracleConfig.resolve_pool_kwargs(cfg, {})
    sync_pool = _oracle.SyncOraclePool(**pool_kw)
    is_closed = sync_pool.closed
    assert is_closed is False
    sync_pool.close()
    is_closed = sync_pool.closed
    assert is_closed is True

    async_pool = _oracle.AsyncOraclePool(**pool_kw)
    is_closed = async_pool.closed
    assert is_closed is False
    asyncio.run(_close_async(async_pool))
    is_closed = async_pool.closed
    assert is_closed is True


@pytest.mark.parametrize("enable_reset_relay", [True, False])
def test_oracle_config_relay_from_url(enable_reset_relay: bool) -> None:
    """Verify OracleConfig.from_url accepts enable_reset_relay keyword override and defaults to True."""
    default_cfg = OracleConfig.from_url("oracle://u:test-token-placeholder@h:1521/svc")
    assert default_cfg.enable_reset_relay is True

    overridden_cfg = OracleConfig.from_url(
        "oracle://u:test-token-placeholder@h:1521/svc",
        enable_reset_relay=enable_reset_relay,
    )
    assert overridden_cfg.enable_reset_relay is enable_reset_relay
    assert overridden_cfg.to_client_kwargs()["enable_reset_relay"] is enable_reset_relay


def test_oracle_config_forwards_seps_wallet_and_session_callback(tmp_path: Path) -> None:
    """`OracleConfig` forwards `externalauth`, `wallet_password`, `tns_admin`, and handles single-file wallets."""
    sso_file = tmp_path / "cwallet.sso"
    sso_file.write_bytes(b"\x30\x00")
    wallet = OracleWallet.from_path(sso_file)
    assert wallet.cwallet_sso is not None

    def _on_session(conn: Any) -> None:
        _ = conn

    cfg = OracleConfig(
        dsn="oracle://alias_entry",
        externalauth=True,
        wallet_password="wallet-secret-placeholder",
        tns_admin=str(tmp_path),
        session_callback=_on_session,
        homogeneous=False,
        driver_features=OracleDriverFeatures(prefetchrows=20, arraysize=200),
    )
    client_kwargs = cfg.to_client_kwargs()
    assert client_kwargs["externalauth"] is True
    assert client_kwargs["wallet_password"] == "wallet-secret-placeholder"
    assert client_kwargs["tns_admin"] == str(tmp_path)
    assert client_kwargs["prefetchrows"] == 20
    assert client_kwargs["arraysize"] == 200


@pytest.mark.parametrize("config_cls", [OracleSyncConfig, OracleAsyncConfig])
@pytest.mark.parametrize(
    ("bad_kwargs", "expected_match"),
    [
        ({"thick_mode": True}, "thick"),
        ({"lib_dir": "/opt/oracle/instantclient"}, "thick"),
        ({"unknown_pool_option": 123}, "unknown_pool_option"),
    ],
)
def test_oracle_sqlspec_rejects_unsupported_pool_params(
    config_cls: type[Any],
    bad_kwargs: dict[str, Any],
    expected_match: str,
) -> None:
    """`OracleSyncConfig` and `OracleAsyncConfig` reject thick-mode and unknown `OraclePoolParams` keys."""
    with pytest.raises(ImproperConfigurationError, match=expected_match):
        config_cls(
            dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
            share_pool=False,
            connection_config=bad_kwargs,
        )


@pytest.mark.parametrize(
    "param_key",
    sorted({*OracleConnectionParams.__annotations__, *OraclePoolParams.__annotations__}),
)
def test_oracle_sqlspec_param_typeddict_keys_are_not_rejected_as_unknown(param_key: str) -> None:
    """Every key the Oracle parameter TypedDicts declare reaches value validation instead of the unknown-key error."""
    message = ""
    try:
        OracleSyncConfig(
            dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
            share_pool=False,
            connection_config={param_key: None},
        )
    except (ImproperConfigurationError, TypeError, AttributeError) as exc:
        message = str(exc)

    assert "parameter(s)" not in message


@pytest.mark.parametrize(
    ("auth_kwargs", "expected_auth_mode"),
    [
        pytest.param({}, "password", id="default"),
        pytest.param({"externalauth": True}, "external", id="externalauth-flag"),
        pytest.param({"auth_mode": "external"}, "external", id="explicit-external"),
        pytest.param({"externalauth": True, "auth_mode": "external"}, "external", id="both"),
    ],
)
def test_oracle_config_auth_mode_reports_external_authentication(
    auth_kwargs: dict[str, Any],
    expected_auth_mode: str,
) -> None:
    """`OracleConfig.auth_mode` reads `external` whenever `externalauth=True`, matching `to_client_kwargs()`."""
    cfg = OracleConfig(dsn="oracle://alias_entry", **auth_kwargs)

    assert (cfg.auth_mode, cfg.to_client_kwargs()["auth_mode"]) == (expected_auth_mode, expected_auth_mode)


@pytest.mark.parametrize("value", ["compatible", " Compatible "])
def test_oracle_config_accepts_compatible_tls_profile(value: str) -> None:
    """`OracleConfig` accepts the compatible TLS profile and forwards it to the native client kwargs."""
    cfg = OracleConfig(host="db.internal", service_name="FREEPDB1", tls_profile=value)
    assert cfg.tls_profile == "compatible"
    assert cfg.to_client_kwargs()["tls_profile"] == "compatible"


@pytest.mark.parametrize(
    ("kwargs", "match_pattern"),
    [
        ({"tls_profile": "modern"}, "expected `compatible` or `strict`"),
        ({"tls_profile": "strict"}, "not available for the Oracle driver"),
        ({"tls_profile": "strict", "protocol": "tcp"}, "not available for the Oracle driver"),
        ({"tls_profile": "strict", "protocol": "tcps"}, "not available for the Oracle driver"),
    ],
)
def test_oracle_tls_profile_rejects_unknown_and_strict(kwargs: dict[str, Any], match_pattern: str) -> None:
    """`OracleConfig` and the native client reject an unknown TLS profile and the strict profile."""
    with pytest.raises(ImproperConfigurationError, match=match_pattern):
        OracleConfig(host="db.internal", service_name="FREEPDB1", **kwargs)
    with pytest.raises(Exception, match=match_pattern) as exc_info:
        _oracle.SyncOracleClient(host="db.internal", port=1521, service_name="FREEPDB1", user="hr", **kwargs)
    assert not isinstance(exc_info.value, TypeError)


def test_oracle_config_session_callback_narrowed_catch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Wrap ValueError from validate_identifier as ImproperConfigurationError while propagating unexpected errors."""
    with pytest.raises(ImproperConfigurationError, match="Invalid Oracle session_callback"):
        OracleConfig(session_callback="bad;proc")

    def _boom(*args: Any, **kwargs: Any) -> str:
        _ = (args, kwargs)
        msg = "unexpected identifier validator failure"
        raise RuntimeError(msg)

    monkeypatch.setattr("vertebra.db.adapters.oracle.config.validate_identifier", _boom)
    with pytest.raises(RuntimeError, match="unexpected identifier validator failure"):
        OracleConfig(session_callback="pkg.init_session")
