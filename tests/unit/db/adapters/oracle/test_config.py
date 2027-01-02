"""Unit tests for Oracle adapter configuration, URLs, wallets, relay options, and TLS profiles."""

import asyncio
import hashlib
import hmac as std_hmac
import io
import socket
import zipfile
from typing import TYPE_CHECKING, Any

import pytest
from cryptography.hazmat.decrepit.ciphers.algorithms import TripleDES
from cryptography.hazmat.primitives.ciphers import Cipher, modes
from cryptography.hazmat.primitives.padding import PKCS7

from tests._support.sql_adapters.oracle import MOCK_OAUTH_TOKEN, build_wallet_zip_bytes
from vertebra.db.adapters.oracle import _native as _oracle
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
from vertebra.extensions.sqlspec.adapters.oracle.config import OracleConnectionParams, OraclePoolParams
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


def test_oracle_config_topology_and_wallet_resolution(tmp_path: "Path") -> None:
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

    wallet_bytes = build_wallet_zip_bytes()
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
        access_token=MOCK_OAUTH_TOKEN,
    )
    path_desc = path_cfg.connect_descriptor()
    assert path_desc.host == "adb.us-ashburn-1.oraclecloud.com"
    assert path_cfg.drcp.cclass == "APP_POOL"
    assert path_cfg.drcp.purity == "SELF"
    assert path_cfg.drcp.connection_tag == "ROLE=ADMIN"
    assert path_cfg.auth_mode == "token"
    assert path_cfg.access_token == MOCK_OAUTH_TOKEN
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


def test_oracle_config_forwards_seps_wallet_and_session_callback(tmp_path: "Path") -> None:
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


def _der_tlv(tag: int, value: bytes) -> bytes:
    length = len(value)
    if length < 0x80:
        header = bytes([tag, length])
    elif length <= 0xFF:
        header = bytes([tag, 0x81, length])
    else:
        header = bytes([tag, 0x82, (length >> 8) & 0xFF, length & 0xFF])
    return header + value


def _der_seq(items: list[bytes]) -> bytes:
    return _der_tlv(0x30, b"".join(items))


def _der_set(items: list[bytes]) -> bytes:
    return _der_tlv(0x31, b"".join(items))


def _der_int(val: int) -> bytes:
    if val == 0:
        return _der_tlv(0x02, b"\x00")
    raw = bytearray()
    cur = val
    while cur > 0:
        raw.append(cur & 0xFF)
        cur >>= 8
    raw.reverse()
    if raw[0] & 0x80:
        raw.insert(0, 0)
    return _der_tlv(0x02, bytes(raw))


def _der_oid(oid: str) -> bytes:
    arcs = [int(part) for part in oid.split(".")]
    out = bytearray([arcs[0] * 40 + arcs[1]])
    for arc in arcs[2:]:
        if arc < 0x80:
            out.append(arc)
        else:
            buf: list[int] = []
            cur = arc
            while cur > 0:
                buf.append(cur & 0x7F)
                cur >>= 7
            buf.reverse()
            for idx, b in enumerate(buf):
                out.append(b | 0x80 if idx < len(buf) - 1 else b)
    return _der_tlv(0x06, bytes(out))


def _pkcs12_kdf_sha1(key_id: int, password: str, salt: bytes, iterations: int, out_len: int) -> bytes:
    v = 64
    u = 20
    bmp_pw = b"\x00\x00" if not password else password.encode("utf-16-be") + b"\x00\x00"
    d = bytes([key_id]) * v
    s_len = 0 if not salt else v * ((len(salt) + v - 1) // v)
    s = bytes(salt[i % len(salt)] for i in range(s_len))
    p_len = 0 if not bmp_pw else v * ((len(bmp_pw) + v - 1) // v)
    p = bytes(bmp_pw[i % len(bmp_pw)] for i in range(p_len))
    i_buf = bytearray(s + p)
    c = (out_len + u - 1) // u
    derived = bytearray()
    for block_idx in range(c):
        a = hashlib.sha1(d + i_buf).digest()
        for _ in range(1, iterations):
            a = hashlib.sha1(a).digest()
        derived.extend(a)
        if block_idx + 1 < c:
            b = bytes(a[i % len(a)] for i in range(v))
            for offset in range(0, len(i_buf), v):
                carry = 1
                for j in range(v - 1, -1, -1):
                    total = i_buf[offset + j] + b[j] + carry
                    i_buf[offset + j] = total & 0xFF
                    carry = total >> 8
    return bytes(derived[:out_len])


def _build_3des_pkcs12_wallet(
    *,
    alias: str,
    username: str,
    password: str,
    wallet_password: str,
    pbe_oid: str,
    key_len: int,
    sso_prefix: bool,
) -> bytes:
    def _secret_bag(name: str, val: str) -> bytes:
        bag_val = _der_seq([_der_oid("1.2.840.113549.1.9.20"), _der_tlv(0xA0, _der_tlv(0x0C, val.encode("utf-8")))])
        attr = _der_seq([_der_oid("1.2.840.113549.1.9.20"), _der_set([_der_tlv(0x1E, name.encode("utf-16-be"))])])
        return _der_seq([_der_oid("1.2.840.113549.1.12.10.1.5"), _der_tlv(0xA0, bag_val), _der_set([attr])])

    safe_contents = _der_seq(
        [
            _secret_bag("oracle.security.client.connect_string1", alias),
            _secret_bag("oracle.security.client.username1", username),
            _secret_bag("oracle.security.client.password1", password),
        ]
    )
    salt = b"3desSalt"
    iterations = 1024
    raw_key = _pkcs12_kdf_sha1(1, wallet_password, salt, iterations, key_len)
    cipher_key = raw_key + raw_key[:8] if key_len == 16 else raw_key
    iv = _pkcs12_kdf_sha1(2, wallet_password, salt, iterations, 8)
    padder = PKCS7(64).padder()
    padded = padder.update(safe_contents) + padder.finalize()
    encryptor = Cipher(TripleDES(cipher_key), modes.CBC(iv)).encryptor()
    ciphertext = encryptor.update(padded) + encryptor.finalize()

    pbe_params = _der_seq([_der_tlv(0x04, salt), _der_int(iterations)])
    content_enc_alg = _der_seq([_der_oid(pbe_oid), pbe_params])
    enc_content_info = _der_seq([_der_oid("1.2.840.113549.1.7.1"), content_enc_alg, _der_tlv(0x80, ciphertext)])
    encrypted_data = _der_seq([_der_int(0), enc_content_info])
    content_info = _der_seq([_der_oid("1.2.840.113549.1.7.6"), _der_tlv(0xA0, encrypted_data)])
    auth_safe_list = _der_seq([content_info])
    auth_safe = _der_seq([_der_oid("1.2.840.113549.1.7.1"), _der_tlv(0xA0, _der_tlv(0x04, auth_safe_list))])

    mac_key = _pkcs12_kdf_sha1(3, wallet_password, salt, iterations, 20)
    mac_digest = std_hmac.new(mac_key, auth_safe_list, hashlib.sha1).digest()
    digest_info = _der_seq([_der_seq([_der_oid("1.3.14.3.2.26"), _der_tlv(0x05, b"")]), _der_tlv(0x04, mac_digest)])
    mac_data = _der_seq([digest_info, _der_tlv(0x04, salt), _der_int(iterations)])
    pfx = _der_seq([_der_int(3), auth_safe, mac_data])
    if sso_prefix:
        return b"\xa1\xf8\x4e\x37" + (b"\x00" * 8) + pfx
    return pfx


@pytest.mark.parametrize(
    ("pbe_oid", "key_len", "filename", "wallet_password"),
    [
        pytest.param("1.2.840.113549.1.12.1.3", 24, "ewallet.p12", "wallet-secret-placeholder", id="3key-ewallet"),
        pytest.param("1.2.840.113549.1.12.1.4", 16, "ewallet.p12", "wallet-secret-placeholder", id="2key-ewallet"),
        pytest.param("1.2.840.113549.1.12.1.3", 24, "cwallet.sso", "", id="3key-cwallet-sso"),
        pytest.param("1.2.840.113549.1.12.1.4", 16, "cwallet.sso", "", id="2key-cwallet-sso"),
    ],
)
def test_oracle_config_decrypts_3des_pkcs12_seps_wallet(
    tmp_path: "Path",
    pbe_oid: str,
    key_len: int,
    filename: str,
    wallet_password: str,
) -> None:
    """`OracleConfig` decrypts legacy 3-Key and 2-Key 3DES PKCS#12 SEPS wallets (`ewallet.p12` and `cwallet.sso`)."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        unused_port = sock.getsockname()[1]

    alias = f"127.0.0.1:{unused_port}/FREEPDB1"
    wallet_bytes = _build_3des_pkcs12_wallet(
        alias=alias,
        username="seps_user",
        password="test-token-placeholder",
        wallet_password=wallet_password,
        pbe_oid=pbe_oid,
        key_len=key_len,
        sso_prefix=filename == "cwallet.sso",
    )
    wallet_file = tmp_path / filename
    wallet_file.write_bytes(wallet_bytes)

    mismatch_cfg = OracleConfig(
        host="127.0.0.1",
        port=unused_port,
        service_name="UNKNOWN_PDB",
        externalauth=True,
        wallet_path=str(wallet_file),
        wallet_password=wallet_password or None,
    )
    mismatch_client = _oracle.SyncOracleClient(**mismatch_cfg.to_client_kwargs())
    with pytest.raises(Exception, match="does not contain credentials matching"):
        mismatch_client.connect()

    if wallet_password:
        bad_pw_cfg = OracleConfig(
            host="127.0.0.1",
            port=unused_port,
            service_name="FREEPDB1",
            externalauth=True,
            wallet_path=str(wallet_file),
            wallet_password="wrong-wallet-password",
        )
        bad_pw_client = _oracle.SyncOracleClient(**bad_pw_cfg.to_client_kwargs())
        with pytest.raises(Exception, match="failed to decrypt Oracle SEPS wallet"):
            bad_pw_client.connect()

    matched_cfg = OracleConfig(
        host="127.0.0.1",
        port=unused_port,
        service_name="FREEPDB1",
        externalauth=True,
        wallet_path=str(wallet_file),
        wallet_password=wallet_password or None,
    )
    matched_client = _oracle.SyncOracleClient(**matched_cfg.to_client_kwargs())
    with pytest.raises(Exception) as exc_info:
        matched_client.connect()
    err_msg = str(exc_info.value)
    assert "failed to decrypt Oracle SEPS wallet" not in err_msg
    assert "does not contain credentials matching" not in err_msg


def test_oracle_wallet_from_zip_bytes_enforces_entry_and_size_caps() -> None:
    """OracleWallet.from_zip_bytes rejects excessive entry counts, per-entry sizes, and total uncompressed size."""
    too_many_buf = io.BytesIO()
    with zipfile.ZipFile(too_many_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for idx in range(65):
            zf.writestr(f"file_{idx}.txt", b"x")
    with pytest.raises(ImproperConfigurationError, match="maximum entry count"):
        OracleWallet.from_zip_bytes(too_many_buf.getvalue())

    oversized_entry_buf = io.BytesIO()
    with zipfile.ZipFile(oversized_entry_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("tnsnames.ora", b"A" * (1_048_576 + 1))
    with pytest.raises(ImproperConfigurationError, match="maximum uncompressed size"):
        OracleWallet.from_zip_bytes(oversized_entry_buf.getvalue())

    oversized_total_buf = io.BytesIO()
    with zipfile.ZipFile(oversized_total_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for idx in range(5):
            zf.writestr(f"part_{idx}.pem", b"B" * 1_000_000)
    with pytest.raises(ImproperConfigurationError, match="maximum total uncompressed size"):
        OracleWallet.from_zip_bytes(oversized_total_buf.getvalue())


def test_oracle_config_proxy_user_session_timezone_and_pem_cert_data() -> None:
    """Verify `proxy_user`, `session_timezone`, and `pem_cert_data` propagate into `pool_key()` and kwargs."""
    pem_bytes = b"-----BEGIN CERTIFICATE-----\nMIIB...\n-----END CERTIFICATE-----\n"
    base_cfg = OracleConfig(host="db.internal", service_name="FREEPDB1", user="svc_app")
    cfg = OracleConfig(
        host="db.internal",
        service_name="FREEPDB1",
        user="svc_app",
        proxy_user="tenant_user",
        session_timezone="America/New_York",
        pem_cert_data=pem_bytes,
    )

    assert cfg.proxy_user == "tenant_user"
    assert cfg.session_timezone == "America/New_York"
    assert cfg.pem_cert_data == pem_bytes

    assert cfg.pool_key() != base_cfg.pool_key()
    assert (
        cfg.pool_key()
        != OracleConfig(
            host="db.internal",
            service_name="FREEPDB1",
            user="svc_app",
            proxy_user="other_tenant",
            session_timezone="America/New_York",
        ).pool_key()
    )
    assert (
        cfg.pool_key()
        != OracleConfig(
            host="db.internal",
            service_name="FREEPDB1",
            user="svc_app",
            proxy_user="tenant_user",
            session_timezone="inherit",
        ).pool_key()
    )

    client_kw = cfg.to_client_kwargs()
    assert client_kw["proxy_user"] == "tenant_user"
    assert client_kw["session_timezone"] == "America/New_York"
    assert client_kw["pem_cert_data"] == pem_bytes

    resolved_cfg, pool_kw = OracleConfig.resolve_pool_kwargs(cfg, {})
    assert resolved_cfg.proxy_user == "tenant_user"
    assert resolved_cfg.session_timezone == "America/New_York"
    assert resolved_cfg.pem_cert_data == pem_bytes
    assert pool_kw["proxy_user"] == "tenant_user"
    assert pool_kw["session_timezone"] == "America/New_York"
    assert pool_kw["pem_cert_data"] == pem_bytes

    override_cfg, override_kw = OracleConfig.resolve_pool_kwargs(
        None,
        {
            "proxy_user": "override_proxy",
            "session_timezone": "inherit",
            "pem_cert_data": pem_bytes,
        },
    )
    assert override_cfg.proxy_user == "override_proxy"
    assert override_cfg.session_timezone == "inherit"
    assert override_kw["proxy_user"] == "override_proxy"
    assert override_kw["session_timezone"] == "inherit"
    assert override_kw["pem_cert_data"] == pem_bytes


def test_oracle_config_and_wallet_repr_redacts_secrets() -> None:
    """`OracleConfig.__repr__` and `OracleWallet.__repr__` redact passwords, wallet secrets, PEM/zip bytes, and tokens."""
    pem_secret = b"-----BEGIN PRIVATE KEY-----\nTOP-SECRET-PEM-MATERIAL\n-----END PRIVATE KEY-----\n"
    sso_secret = b"TOP-SECRET-SSO-BINARY-BYTES"
    zip_secret = build_wallet_zip_bytes() + b"TOP-SECRET-ZIP-TRAILER"

    cfg = OracleConfig(
        dsn="oracle://scott:dsn-secret-pass@db.internal:1521/FREEPDB1?wallet_password=qs-wallet-secret",
        host="db.internal",
        service_name="FREEPDB1",
        user="scott",
        password="field-secret-pass",
        wallet_password="wallet-secret-pass",
        pem_cert_data=pem_secret,
        wallet_zip=zip_secret,
        access_token="bearer-secret-tok",
        token_auth_options={"client_secret": "oauth-secret-val", "scope": "db"},
    )
    rendered_cfg = repr(cfg)
    assert rendered_cfg.startswith("OracleConfig(")
    assert "<redacted>" in rendered_cfg
    assert "db.internal" in rendered_cfg
    assert "scott" in rendered_cfg
    assert "client_secret" in rendered_cfg
    for secret in (
        "dsn-secret-pass",
        "qs-wallet-secret",
        "field-secret-pass",
        "wallet-secret-pass",
        "TOP-SECRET-PEM-MATERIAL",
        "TOP-SECRET-ZIP-TRAILER",
        "bearer-secret-tok",
        "oauth-secret-val",
    ):
        assert secret not in rendered_cfg

    ez_cfg = OracleConfig(dsn="scott/ez-secret-pass@db.internal:1521/FREEPDB1", wallet_zip="/etc/oracle/wallet.zip")
    rendered_ez = repr(ez_cfg)
    assert "ez-secret-pass" not in rendered_ez
    assert "/etc/oracle/wallet.zip" in rendered_ez

    wallet = OracleWallet(
        tnsnames_ora="mydb = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=h)(PORT=1522))(CONNECT_DATA=(SERVICE_NAME=s)))",
        sqlnet_ora="WALLET_LOCATION=(SOURCE=(METHOD=file))",
        ewallet_pem=pem_secret,
        cwallet_sso=sso_secret,
        aliases={"MYDB": "(DESCRIPTION=...)"},
    )
    rendered_wallet = repr(wallet)
    assert rendered_wallet.startswith("OracleWallet(")
    assert "<redacted>" in rendered_wallet
    assert "MYDB" in rendered_wallet
    assert "TOP-SECRET-PEM-MATERIAL" not in rendered_wallet
    assert "TOP-SECRET-SSO-BINARY-BYTES" not in rendered_wallet
