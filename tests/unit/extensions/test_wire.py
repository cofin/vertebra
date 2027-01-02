"""Unit and loopback tests for ``vertebra.extensions.wire`` PGWire and Delta Sharing facades."""

import asyncio
import struct
import sys
import urllib.error
import urllib.request
from typing import Any, cast

import msgspec
import pytest

import vertebra.extensions.wire as wire_pkg
from vertebra.extensions.wire import (
    DeltaSharingConfig,
    DeltaSharingPresignConfig,
    DeltaSharingProfile,
    DeltaSharingServer,
    PgWireAuthConfig,
    PgWireConfig,
    PgWireServer,
    PgWireTlsConfig,
    ensure_native_module,
)
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import reset_dependency_cache
from vertebra.utils.serializers import decode_json


def test_wire_package_lazy_exports_and_dir() -> None:
    """Verify PEP 562 lazy exports expose all PGWire and Delta Sharing public symbols."""
    names = dir(wire_pkg)
    for expected in (
        "PgWireAuthConfig",
        "PgWireConfig",
        "PgWireServer",
        "PgWireTlsConfig",
        "DeltaSharingConfig",
        "DeltaSharingPresignConfig",
        "DeltaSharingProfile",
        "DeltaSharingServer",
        "ensure_native_module",
    ):
        assert expected in names
        assert getattr(wire_pkg, expected) is not None


def test_pgwire_configs_validate_and_redact_secrets() -> None:
    """Verify PGWire configs enforce bounds, freeze attributes, and redact passwords in repr."""
    auth = PgWireAuthConfig(mode="scram-sha-256", users={"alice": "super-secret-pw"}, scram_iterations=4096)
    assert "super-secret-pw" not in repr(auth)
    assert "user_count=1" in repr(auth)

    tls = PgWireTlsConfig(cert_path="/tmp/cert.pem", key_path="/tmp/key.pem", require_tls=True)
    cfg = PgWireConfig(host="127.0.0.1", port=0, auth=auth, tls=tls)
    assert cfg.effective_require_tls is True

    with pytest.raises(AttributeError):
        cast("Any", cfg).port = 5433

    with pytest.raises(ValueError, match="scram_iterations"):
        PgWireAuthConfig(mode="scram-sha-256", scram_iterations=100)

    with pytest.raises(ValueError, match="max_connections"):
        PgWireConfig(max_connections=0)

    with pytest.raises(ValueError, match="max_message_bytes"):
        PgWireConfig(max_message_bytes=16)

    with pytest.raises(ValueError, match="cert_path"):
        PgWireTlsConfig(cert_path="  ", key_path="/tmp/key.pem")


def test_delta_sharing_configs_validate_serialize_and_redact_secrets() -> None:
    """Verify Delta Sharing configs validate bounds, serialize profiles, and redact secrets."""
    profile = DeltaSharingProfile(
        endpoint="https://sharing.example.com/delta",
        bearer_token="top-secret-bearer-token",
        expiration_time="2028-01-01T00:00:00Z",
    )
    assert "top-secret-bearer-token" not in repr(profile)
    parsed = decode_json(profile.to_json())
    assert parsed["shareCredentialsVersion"] == 1
    assert parsed["endpoint"] == "https://sharing.example.com/delta"
    assert parsed["bearerToken"] == "top-secret-bearer-token"
    assert parsed["expirationTime"] == "2028-01-01T00:00:00Z"

    presign = DeltaSharingPresignConfig(
        backend="s3",
        s3_bucket="lakehouse",
        s3_region="us-east-1",
        s3_access_key_id="AKIAEXAMPLE",
        s3_secret_access_key="very-secret-aws-key",
        s3_session_token="sts-temp-token",
    )
    assert "very-secret-aws-key" not in repr(presign)
    assert "sts-temp-token" not in repr(presign)

    cfg = DeltaSharingConfig(
        host="127.0.0.1",
        port=0,
        bearer_tokens=("tok-secret-1",),
        presign=presign,
    )
    assert "tok-secret-1" not in repr(cfg)
    assert "token_count=1" in repr(cfg)

    with pytest.raises(ValueError, match="presign_ttl_secs"):
        DeltaSharingConfig(presign_ttl_secs=0)

    with pytest.raises(ValueError, match="tls_cert_path"):
        DeltaSharingConfig(tls_cert_path="/tmp/cert.pem")

    with pytest.raises(ValueError, match="share_credentials_version"):
        DeltaSharingProfile(endpoint="https://example.com", bearer_token="tok", share_credentials_version=2)

    with pytest.raises(msgspec.ValidationError):
        msgspec.convert({"port": "bad"}, PgWireConfig)


def test_missing_native_wheel_raises_missing_dependency_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify missing ``vertebra.extensions.wire._native`` raises ``MissingDependencyError`` naming ``vertebra-core[wire]``."""
    module_name = "vertebra.extensions.wire._native"
    monkeypatch.setitem(sys.modules, module_name, None)
    reset_dependency_cache(module_name)
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            ensure_native_module()
        assert exc_info.value.install_package == "vertebra-core[wire]"
        assert "vertebra-core[wire]" in exc_info.value.hint

        pg_server = PgWireServer(PgWireConfig(port=0))
        with pytest.raises(MissingDependencyError) as pg_exc:
            pg_server.start_sync()
        assert pg_exc.value.install_package == "vertebra-core[wire]"

        delta_server = DeltaSharingServer(
            DeltaSharingConfig(
                port=0,
                bearer_tokens=("tok",),
                presign=DeltaSharingPresignConfig(
                    backend="hmac",
                    hmac_secret=b"secret",
                    hmac_base_url="https://files.example.com/data",
                ),
            )
        )
        with pytest.raises(MissingDependencyError) as delta_exc:
            delta_server.start_sync()
        assert delta_exc.value.install_package == "vertebra-core[wire]"
    finally:
        reset_dependency_cache(module_name)


def test_servers_stop_before_start_is_noop() -> None:
    """Verify stopping servers before starting never requires the native extension or raises."""
    pg_server = PgWireServer(PgWireConfig(port=0))
    assert pg_server.local_addr is None
    assert pg_server.is_running is False
    pg_server.stop_sync()
    pg_server.stop_sync()

    delta_server = DeltaSharingServer(DeltaSharingConfig(port=0, bearer_tokens=("tok",)))
    assert delta_server.local_addr is None
    assert delta_server.is_running is False
    delta_server.stop_sync()
    delta_server.stop_sync()


def _fetch_shares_json(url: str, token: str) -> tuple[int, Any]:
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
    with urllib.request.urlopen(req, timeout=5) as resp:
        return (resp.status, decode_json(resp.read()))


def _post_query_ndjson(url: str, token: str, payload: bytes) -> tuple[int, str | None, list[Any]]:
    req = urllib.request.Request(
        url,
        data=payload,
        method="POST",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        version = resp.headers.get("delta-table-version")
        raw = resp.read().decode("utf-8")
        lines = [decode_json(line) for line in raw.splitlines() if line.strip()]
        return (resp.status, version, lines)


def _fetch_status_code(url: str, token: str | None) -> tuple[int, str | None]:
    headers = {"Authorization": f"Bearer {token}"} if token is not None else {}
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return (resp.status, resp.headers.get("WWW-Authenticate"))
    except urllib.error.HTTPError as err:
        return (err.code, err.headers.get("WWW-Authenticate"))


async def _read_pg_frame(reader: asyncio.StreamReader) -> tuple[bytes, bytes]:
    header = await reader.readexactly(5)
    tag = header[:1]
    length = struct.unpack("!i", header[1:5])[0]
    body = await reader.readexactly(length - 4)
    return (tag, body)


async def _run_pgwire_simple_query(addr: str, sql: str) -> list[tuple[bytes, bytes]]:
    host, port_str = addr.rsplit(":", 1)
    reader, writer = await asyncio.open_connection(host, int(port_str))
    try:
        startup_body = struct.pack("!i", 196_608) + b"user\x00tester\x00database\x00testdb\x00\x00"
        writer.write(struct.pack("!i", len(startup_body) + 4) + startup_body)
        await writer.drain()
        while True:
            tag, _ = await _read_pg_frame(reader)
            if tag == b"Z":
                break
        query_payload = sql.encode("utf-8") + b"\x00"
        writer.write(b"Q" + struct.pack("!i", len(query_payload) + 4) + query_payload)
        await writer.drain()
        frames: list[tuple[bytes, bytes]] = []
        while True:
            tag, body = await _read_pg_frame(reader)
            frames.append((tag, body))
            if tag == b"Z":
                break
        writer.write(b"X" + struct.pack("!i", 4))
        await writer.drain()
        return frames
    finally:
        writer.close()
        await writer.wait_closed()


def test_native_pgwire_and_delta_sharing_loopback_lifecycle() -> None:
    """Verify compiled ``vertebra.extensions.wire._native`` serves PGWire callbacks and Delta Sharing queries."""
    native = pytest.importorskip("vertebra.extensions.wire._native")
    assert native.GIL_USED is False
    assert isinstance(native.FREE_THREADED, bool)
    assert isinstance(native.__version__, str) and native.__version__

    seen_calls: list[tuple[str, str]] = []

    def _query_cb(
        sql: str, _params: list[bytes | None], session: dict[str, Any]
    ) -> tuple[list[tuple[str, str]], list[tuple[Any, ...]]]:
        seen_calls.append((sql, str(session["user"])))
        return ([("id", "int4"), ("label", "varchar(32)")], [(42, "hello-wire")])

    async def _async_bad_cb(_sql: str, _params: list[bytes | None], _session: dict[str, Any]) -> Any:
        return ([("id", "int4")], [(1,)])

    async def _run() -> None:
        pg_server = PgWireServer(PgWireConfig(host="127.0.0.1", port=0), query_callback=_query_cb)
        async with pg_server as active_pg:
            assert active_pg.is_running is True
            assert active_pg.local_addr is not None
            frames = await _run_pgwire_simple_query(active_pg.local_addr, "SELECT 42, 'hello-wire'")
            tags = [tag for tag, _ in frames]
            assert tags == [b"T", b"D", b"C", b"Z"]
            assert b"hello-wire" in frames[1][1]
            assert frames[2][1] == b"SELECT 1\x00"
            assert seen_calls == [("SELECT 42, 'hello-wire'", "tester")]
        assert pg_server.is_running is False
        await pg_server.stop()

        async_pg = PgWireServer(PgWireConfig(host="127.0.0.1", port=0), query_callback=_async_bad_cb)
        async with async_pg as active_bad:
            assert active_bad.local_addr is not None
            err_frames = await _run_pgwire_simple_query(active_bad.local_addr, "SELECT 1")
            assert err_frames[0][0] == b"E"
            assert b"C0A000\x00" in err_frames[0][1]
            assert err_frames[1][0] == b"Z"

        delta_cfg = DeltaSharingConfig(
            host="127.0.0.1",
            port=0,
            bearer_tokens=("test-token",),
            presign=DeltaSharingPresignConfig(
                backend="hmac",
                hmac_secret=b"test-hmac-key-0123456789",
                hmac_base_url="https://files.example.com/warehouse",
            ),
        )
        shares = [
            {
                "name": "analytics",
                "id": "share-1",
                "schemas": [
                    {
                        "name": "default",
                        "tables": [
                            {
                                "name": "events",
                                "id": "tbl-1",
                                "version": 3,
                                "files": [
                                    {
                                        "objectPath": "tables/events/part-0.parquet",
                                        "id": "f1",
                                        "size": 512,
                                    }
                                ],
                            }
                        ],
                    }
                ],
            }
        ]
        delta_server = DeltaSharingServer(delta_cfg, shares=shares)
        async with delta_server:
            addr = delta_server.local_addr
            assert addr is not None
            unauth_code, www_auth = await asyncio.to_thread(_fetch_status_code, f"http://{addr}/shares", None)
            assert unauth_code == 401
            assert www_auth == "Bearer"
            wrong_code, _ = await asyncio.to_thread(_fetch_status_code, f"http://{addr}/shares", "wrong-token")
            assert wrong_code == 401

            status, payload = await asyncio.to_thread(_fetch_shares_json, f"http://{addr}/shares", "test-token")
            assert status == 200
            assert payload["items"][0]["name"] == "analytics"

            q_status, q_ver, q_lines = await asyncio.to_thread(
                _post_query_ndjson,
                f"http://{addr}/shares/analytics/schemas/default/tables/events/query",
                "test-token",
                b'{"limitHint": 10}',
            )
            assert q_status == 200
            assert q_ver == "3"
            assert len(q_lines) == 3
            assert q_lines[0]["protocol"]["minReaderVersion"] == 1
            assert q_lines[1]["metaData"]["id"] == "tbl-1"
            assert "X-Vtb-Signature=" in q_lines[2]["file"]["url"]
        assert delta_server.is_running is False
        await delta_server.stop()

    asyncio.run(_run())


def test_native_delta_sharing_handle_rejects_misconfigurations() -> None:
    """Verify native ``DeltaSharingServerHandle`` rejects conflicting auth modes and invalid backend configs."""
    native = pytest.importorskip("vertebra.extensions.wire._native")
    with pytest.raises(ValueError, match="conflicting"):
        native.DeltaSharingServerHandle(
            bearer_tokens=["tok-1"],
            jwks_uri="https://idp.example.com/.well-known/jwks.json",
            hmac_secret=b"secret",
            hmac_base_url="https://files.example.com/data",
        )
    with pytest.raises(ValueError, match="empty"):
        native.DeltaSharingServerHandle(
            bearer_tokens=["   "],
            hmac_secret=b"secret",
            hmac_base_url="https://files.example.com/data",
        )
    with pytest.raises(ValueError, match="hmac_base_url"):
        native.DeltaSharingServerHandle(
            bearer_tokens=["tok-1"],
            hmac_secret=b"secret",
            hmac_base_url="mailto:not-a-base@example.com",
        )
    with pytest.raises(ValueError, match="gcs_private_key_pem"):
        native.DeltaSharingServerHandle(
            bearer_tokens=["tok-1"],
            presign_backend="gcs",
            gcs_bucket="bkt",
            gcs_service_account_email="sa@example.iam.gserviceaccount.com",
            gcs_private_key_pem="   ",
        )
