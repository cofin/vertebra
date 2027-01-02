"""Unit tests for OracleSessionManager, ApexSessionManager, AsyncOraclePool shapes, HMAC leeway, and JWKS auth."""

import asyncio
import base64
import hashlib
import hmac
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from jwt.algorithms import ECAlgorithm, RSAAlgorithm

from tests.unit._wire import StubRequester
from vertebra._vertebra import HttpResponse
from vertebra.extensions.ords.apex.session import (
    ApexHandoffClaims,
    ApexSessionAuth,
    ApexSessionContext,
    ApexSessionManager,
)
from vertebra.extensions.ords.session import (
    OracleSessionContext,
    OracleSessionManager,
    ORDSHandoffClaims,
    ORDSSessionAuth,
)
from vertebra.framework.security.config import JWKSConfig
from vertebra.framework.security.jwt import JWKSVerifier
from vertebra.framework.security.principal import JWKSUnavailableError
from vertebra.utils.serializers import encode_json_bytes


class _SlottedNativeOracleClient:
    """Slotted native-like client exposing only set_session_attrs, execute, close, closed, and connection_tag."""

    __slots__ = (
        "closed",
        "connection_tag",
        "executed",
        "fail_attach",
        "fail_detach",
        "fail_reset_attrs",
        "set_attrs_calls",
    )

    def __init__(
        self,
        *,
        fail_attach: bool = False,
        fail_detach: bool = False,
        fail_reset_attrs: bool = False,
    ) -> None:
        self.closed = False
        self.connection_tag: str | None = None
        self.executed: list[tuple[str, Any]] = []
        self.set_attrs_calls: list[dict[str, str | None]] = []
        self.fail_attach = fail_attach
        self.fail_detach = fail_detach
        self.fail_reset_attrs = fail_reset_attrs

    def set_session_attrs(
        self,
        *,
        client_identifier: str | None = None,
        module: str | None = None,
        action: str | None = None,
        ecid: str | None = None,
    ) -> None:
        self.set_attrs_calls.append(
            {
                "client_identifier": client_identifier,
                "module": module,
                "action": action,
                "ecid": ecid,
            }
        )
        if self.fail_reset_attrs and client_identifier == "":
            raise RuntimeError("reset session attrs failed: secret_marker_123")

    async def execute(self, statement: str, parameters: dict[str, Any] | list[Any] | None = None) -> None:
        self.executed.append((statement, parameters))
        if self.fail_attach and "SET_IDENTIFIER" in statement:
            raise RuntimeError("ORA-01031: attach failed")
        if self.fail_detach and "CLEAR_IDENTIFIER" in statement:
            raise RuntimeError("ORA-03113: detach failed secret_marker_123")

    async def close(self) -> None:
        self.closed = True


class _NativeAcquireReleasePool:
    """Pool matching real AsyncOraclePool.acquire() coroutine + release(client, discard=...) contract."""

    __slots__ = ("client", "release_calls")

    def __init__(self, client: _SlottedNativeOracleClient) -> None:
        self.client = client
        self.release_calls: list[tuple[Any, bool]] = []

    async def acquire(self) -> _SlottedNativeOracleClient:
        return self.client

    async def release(self, client: _SlottedNativeOracleClient, *, discard: bool = False) -> None:
        self.release_calls.append((client, discard))
        if discard:
            await client.close()


class _SlottedDriverWithEvict(_SlottedNativeOracleClient):
    """Slotted AsyncOracleDriver-like handle yielded by AsyncOraclePool.lease()."""

    __slots__ = ("evict_count",)

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.evict_count = 0

    async def evict_connection(self) -> None:
        self.evict_count += 1
        self.closed = True


class _LeasePool:
    """Pool exposing AsyncOraclePool.lease() async context manager alongside coroutine acquire()."""

    __slots__ = ("driver", "lease_exits", "release_discards")

    def __init__(self, driver: _SlottedDriverWithEvict) -> None:
        self.driver = driver
        self.lease_exits = 0
        self.release_discards: list[bool] = []

    async def acquire(self) -> _SlottedDriverWithEvict:
        return self.driver

    @asynccontextmanager
    async def lease(self) -> AsyncGenerator[_SlottedDriverWithEvict]:
        try:
            yield self.driver
        finally:
            self.lease_exits += 1
            self.release_discards.append(bool(self.driver.closed))


class _ThirdPartyAttrOracleConn:
    """Third-party connection exposing writable attributes and no set_session_attrs method."""

    __slots__ = (
        "action",
        "allow_detach_finish",
        "client_identifier",
        "client_info",
        "close_count",
        "ecid",
        "econtext_id",
        "evict_count",
        "executed",
        "fail_attach",
        "fail_detach",
        "fail_evict",
        "module",
        "slow_detach_event",
    )

    def __init__(
        self,
        *,
        fail_attach: bool = False,
        fail_detach: bool = False,
        fail_evict: bool = False,
        slow_detach_event: asyncio.Event | None = None,
        allow_detach_finish: asyncio.Event | None = None,
    ) -> None:
        self.module: str | None = None
        self.action: str | None = None
        self.client_identifier: str | None = None
        self.ecid: str | None = None
        self.econtext_id: str | None = None
        self.client_info: str | None = None
        self.executed: list[tuple[str, Any]] = []
        self.fail_attach = fail_attach
        self.fail_detach = fail_detach
        self.fail_evict = fail_evict
        self.slow_detach_event = slow_detach_event
        self.allow_detach_finish = allow_detach_finish
        self.evict_count = 0
        self.close_count = 0

    def set_client_info(self, value: str | None) -> None:
        self.client_info = value

    async def execute(self, statement: str, parameters: dict[str, Any] | list[Any] | None = None) -> None:
        self.executed.append((statement, parameters))
        if self.fail_attach and "SET_IDENTIFIER" in statement:
            raise RuntimeError("ORA-01031: attach failed")
        if "CLEAR_IDENTIFIER" in statement:
            if self.slow_detach_event is not None:
                self.slow_detach_event.set()
            if self.allow_detach_finish is not None:
                await self.allow_detach_finish.wait()
            if self.fail_detach:
                raise RuntimeError("ORA-03113: detach failed secret_marker_123")

    async def evict_connection(self) -> None:
        self.evict_count += 1
        if self.fail_evict:
            raise RuntimeError("evict failed secret_marker_123")

    async def close(self) -> None:
        self.close_count += 1


_CloseOnlyAttrOracleConn: type[_ThirdPartyAttrOracleConn] = type(
    "_CloseOnlyAttrOracleConn",
    (_ThirdPartyAttrOracleConn,),
    {"evict_connection": None},
)


class _ThirdPartyReusablePool:
    """Third-party pool whose acquire() returns an async context manager."""

    __slots__ = ("conn", "released")

    def __init__(self, conn: _ThirdPartyAttrOracleConn) -> None:
        self.conn = conn
        self.released = False

    @asynccontextmanager
    async def acquire(self) -> AsyncGenerator[_ThirdPartyAttrOracleConn]:
        self.released = False
        try:
            yield self.conn
        finally:
            self.released = True


def _build_rsa_jwks() -> tuple[Any, dict[str, Any]]:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk_dict = RSAAlgorithm.to_jwk(private_key.public_key(), as_dict=True)
    jwk_dict["kid"] = "rsa-key-1"
    jwk_dict["alg"] = "RS256"
    jwk_dict["use"] = "sig"
    return private_key, {"keys": [jwk_dict]}


def _build_ec_jwks() -> tuple[Any, dict[str, Any]]:
    private_key = ec.generate_private_key(ec.SECP256R1())
    jwk_dict = ECAlgorithm.to_jwk(private_key.public_key(), as_dict=True)
    jwk_dict["kid"] = "ec-key-1"
    jwk_dict["alg"] = "ES256"
    jwk_dict["use"] = "sig"
    return private_key, {"keys": [jwk_dict]}


def _conn_attrs(conn: _ThirdPartyAttrOracleConn) -> tuple[str | None, ...]:
    return (conn.module, conn.action, conn.client_identifier, conn.ecid, conn.econtext_id, conn.client_info)


async def test_oracle_session_manager_real_native_acquire_release_pool_and_no_setattr() -> None:
    """OracleSessionManager works with coroutine acquire()+release(discard=...) and slotted native handles."""
    client = _SlottedNativeOracleClient()
    pool = _NativeAcquireReleasePool(client)
    ctx = OracleSessionContext(
        app_user="ALICE",
        client_info="ords-edge",
        vpd_context={"TENANT_CTX": {"TENANT_ID": "ACME"}},
    )

    async with OracleSessionManager.acquire_scoped(
        pool,
        ctx,
        trace_id="trace-1",
        span_id="span-2",
        module="VertebraORDS",
        action="ords.query",
    ) as borrowed:
        assert borrowed is client

    assert client.set_attrs_calls == [
        {
            "client_identifier": "ALICE",
            "module": "VertebraORDS",
            "action": "ords.query",
            "ecid": "trace-1:span-2",
        },
        {
            "client_identifier": "",
            "module": "",
            "action": "",
            "ecid": "",
        },
    ]
    assert len(client.executed) == 2
    attach_sql, attach_binds = client.executed[0]
    detach_sql, detach_binds = client.executed[1]
    assert "APEX_SESSION" not in attach_sql
    assert "APEX_UTIL" not in attach_sql
    assert "DBMS_SESSION.SET_IDENTIFIER(:app_user);" in attach_sql
    assert "DBMS_APPLICATION_INFO.SET_CLIENT_INFO(:client_info);" in attach_sql
    assert "DBMS_SESSION.SET_CONTEXT(:vpd_ns_0, :vpd_attr_0, :vpd_val_0);" in attach_sql
    assert attach_binds["app_user"] == "ALICE"
    assert "APEX_SESSION" not in detach_sql
    assert "DBMS_SESSION.CLEAR_IDENTIFIER;" in detach_sql
    assert detach_binds == {"vpd_ns_0": "TENANT_CTX", "vpd_attr_0": "TENANT_ID"}
    assert pool.release_calls == [(client, False)]
    assert client.closed is False

    bad_client = _SlottedNativeOracleClient(fail_detach=True)
    bad_pool = _NativeAcquireReleasePool(bad_client)
    with pytest.raises(RuntimeError, match="ORA-03113"):
        async with OracleSessionManager.acquire_scoped(bad_pool, ctx):
            pass
    assert bad_pool.release_calls == [(bad_client, True)]
    assert bad_client.closed is True

    reset_fail_client = _SlottedNativeOracleClient(fail_reset_attrs=True)
    reset_fail_pool = _NativeAcquireReleasePool(reset_fail_client)
    with pytest.raises(RuntimeError, match="reset session attrs failed"):
        async with OracleSessionManager.acquire_scoped(reset_fail_pool, ctx):
            pass
    assert reset_fail_pool.release_calls == [(reset_fail_client, True)]
    assert reset_fail_client.closed is True


async def test_oracle_session_manager_lease_pool_evicts_on_detach_failure() -> None:
    """OracleSessionManager uses pool.lease() when present and calls evict_connection() on detach failure."""
    ok_driver = _SlottedDriverWithEvict()
    ok_pool = _LeasePool(ok_driver)
    ctx = OracleSessionContext(app_user="BOB")

    async with OracleSessionManager.acquire_scoped(ok_pool, ctx, trace_id="t-ok"):
        pass
    assert ok_pool.lease_exits == 1
    assert ok_pool.release_discards == [False]
    assert ok_driver.evict_count == 0
    assert ok_driver.set_attrs_calls[-1] == {
        "client_identifier": "",
        "module": "",
        "action": "",
        "ecid": "",
    }

    bad_driver = _SlottedDriverWithEvict(fail_detach=True)
    bad_pool = _LeasePool(bad_driver)
    with pytest.raises(RuntimeError, match="ORA-03113"):
        async with OracleSessionManager.acquire_scoped(bad_pool, ctx, trace_id="t-bad"):
            pass
    assert bad_driver.evict_count == 1
    assert bad_pool.lease_exits == 1
    assert bad_pool.release_discards == [True]


async def test_apex_session_manager_opt_in_plsql_and_plain_oracle_context_delegation() -> None:
    """ApexSessionManager emits APEX PL/SQL for ApexSessionContext and delegates plain OracleSessionContext."""
    plain_ctx = OracleSessionContext(app_user="ORDS_USER")
    plain_attach, plain_binds = ApexSessionManager.build_attach_plsql(plain_ctx)
    assert "APEX_SESSION" not in plain_attach
    assert "APEX_UTIL" not in plain_attach
    assert plain_binds == {"app_user": "ORDS_USER"}
    plain_detach = ApexSessionManager.build_detach_plsql(plain_ctx)
    assert isinstance(plain_detach, str)
    assert "APEX_SESSION.DETACH" not in plain_detach

    apex_ctx = ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=987654321,
        app_user="APEX_USER",
        workspace_id=1001,
        client_info="apex-edge",
        vpd_context={"APEX_TENANT_CTX": {"TENANT_ID": "ACME"}},
        page_items={"P12_ORDER_ID": "45001"},
    )
    attach_sql, attach_binds = ApexSessionManager.build_attach_plsql(apex_ctx)
    assert "APEX_UTIL.SET_SECURITY_GROUP_ID(p_security_group_id => :workspace_id);" in attach_sql
    assert "APEX_SESSION.ATTACH(p_app_id => :app_id, p_page_id => :page_id, p_session_id => :session_id);" in attach_sql
    assert "APEX_UTIL.SET_SESSION_STATE(:item_k_0, :item_v_0);" in attach_sql
    assert attach_binds["workspace_id"] == 1001
    assert attach_binds["item_k_0"] == "P12_ORDER_ID"
    assert attach_binds["item_v_0"] == "45001"

    detach_res = ApexSessionManager.build_detach_plsql(apex_ctx)
    assert isinstance(detach_res, tuple)
    assert "APEX_SESSION.DETACH;" in detach_res[0]

    driver = _SlottedDriverWithEvict()
    pool = _LeasePool(driver)
    async with ApexSessionManager.acquire_scoped(pool, apex_ctx):
        pass
    assert "APEX_SESSION.ATTACH" in driver.executed[0][0]
    assert "APEX_SESSION.DETACH;" in driver.executed[1][0]


@pytest.mark.parametrize(
    ("secret", "kwargs"),
    [
        (None, {}),
        ("", {}),
        ("   ", {}),
        (b"", {}),
        (b"   ", {}),
        ("valid-secret", {"header_name": "   "}),
        ("valid-secret", {"issuer": ""}),
        ("valid-secret", {"issuer": "   "}),
        ("valid-secret", {"audience": ""}),
        ("valid-secret", {"audience": "   "}),
        ("valid-secret", {"audience": ()}),
        ("valid-secret", {"leeway_seconds": -1}),
        ("valid-secret", {"leeway_seconds": True}),
    ],
)
def test_ords_and_apex_session_auth_reject_invalid_configuration(
    secret: str | bytes | None,
    kwargs: dict[str, Any],
) -> None:
    """ORDSSessionAuth and ApexSessionAuth fail closed on missing/blank auth settings or negative leeway."""
    with pytest.raises(ValueError):
        ORDSSessionAuth(secret, **kwargs)
    with pytest.raises(ValueError):
        ApexSessionAuth(secret, **kwargs)


def test_ords_and_apex_hmac_leeway_and_scoped_claims() -> None:
    """HMAC tokens honor leeway_seconds on exp/nbf boundaries and enforce issuer, audience, and identifiers."""
    secret = "super-secret-handoff-key-xyz"
    ords_auth = ORDSSessionAuth(secret, issuer="ords.example.com", audience=("api-1", "api-2"), leeway_seconds=30)
    ords_claims = ORDSHandoffClaims(
        app_user="ALICE",
        exp=2000,
        nbf=1500,
        roles=("READER",),
        iss="ords.example.com",
        aud="api-2",
    )
    ords_token = ords_auth.issue_handoff_token(ords_claims)
    assert ords_auth.verify_handoff_token(ords_token, now_epoch=1469) is None
    assert ords_auth.verify_handoff_token(ords_token, now_epoch=1470) is not None
    assert ords_auth.verify_handoff_token(ords_token, now_epoch=2029) is not None
    assert ords_auth.verify_handoff_token(ords_token, now_epoch=2030) is None
    ctx = ords_auth.authenticate_headers({"X-ORDS-Handoff-Token": ords_token}, now_epoch=1500)
    assert ctx is not None
    assert ctx.app_user == "ALICE"
    assert ctx.roles == ("READER",)

    scoped_auth = ApexSessionAuth(secret, issuer="apex.example.com", audience="vertebra-api")
    valid_claims = ApexHandoffClaims(
        app_id=105,
        page_id=12,
        session_id=999,
        app_user="ALICE",
        exp=2000,
        iss="apex.example.com",
        aud="vertebra-api",
        nbf=1500,
    )
    token = scoped_auth.issue_handoff_token(valid_claims)
    assert scoped_auth.verify_handoff_token(token, now_epoch=1499) is None
    assert scoped_auth.verify_handoff_token(token, now_epoch=1500) is not None
    assert scoped_auth.verify_handoff_token(token, now_epoch=1999) is not None
    assert scoped_auth.verify_handoff_token(token, now_epoch=2000) is None

    bad_item_token = scoped_auth.issue_handoff_token(
        ApexHandoffClaims(
            app_id=105,
            page_id=12,
            session_id=1,
            app_user="ALICE",
            exp=2000,
            iss="apex.example.com",
            aud="vertebra-api",
            page_items={"BAD;ITEM": "1"},
        )
    )
    assert scoped_auth.verify_handoff_token(bad_item_token, now_epoch=1500) is None

    for malformed in ("", "no-dot", ".", ".sig", "payload.", "café.deadbeef", "!!!.deadbeef"):
        assert scoped_auth.verify_handoff_token(malformed, now_epoch=1500) is None

    no_aud_auth = ORDSSessionAuth(secret)
    unexpected_aud_token = no_aud_auth.issue_handoff_token(
        ORDSHandoffClaims(app_user="ALICE", exp=2000, aud="unexpected-aud")
    )
    assert no_aud_auth.verify_handoff_token(unexpected_aud_token, now_epoch=1500) is None

    blank_user_token = no_aud_auth.issue_handoff_token(ORDSHandoffClaims(app_user="   ", exp=2000))
    assert no_aud_auth.verify_handoff_token(blank_user_token, now_epoch=1500) is None

    jwks_leeway_auth = ORDSSessionAuth(
        jwks_config=JWKSConfig(jwks_url="https://idp.example.com/.well-known/jwks.json", leeway_seconds=5.0),
        leeway_seconds=45,
    )
    assert jwks_leeway_auth._jwks_verifier is not None
    assert jwks_leeway_auth._jwks_verifier._config.leeway_seconds == 45.0


async def test_ords_and_apex_jwks_rs256_and_es256_verification_with_leeway() -> None:
    """ORDSSessionAuth and ApexSessionAuth verify RS256 and ES256 JWTs via JWKSVerifier with clock leeway."""
    rsa_priv, rsa_jwks = _build_rsa_jwks()
    ec_priv, ec_jwks = _build_ec_jwks()
    combined_jwks = {"keys": [*rsa_jwks["keys"], *ec_jwks["keys"]]}
    jwks_stub = StubRequester(lambda *_args: HttpResponse(200, [], encode_json_bytes(combined_jwks)))

    jwks_cfg = JWKSConfig(
        jwks_url="https://idp.example.com/.well-known/jwks.json",
        issuer="https://idp.example.com",
        audience="ords-api",
        algorithms=("RS256", "ES256"),
        leeway_seconds=30.0,
    )
    verifier = JWKSVerifier(jwks_cfg, async_client=jwks_stub)
    ords_auth = ORDSSessionAuth(
        issuer="https://idp.example.com",
        audience="ords-api",
        leeway_seconds=30,
        jwks_verifier=verifier,
    )
    now = int(time.time())

    rs256_jwt = jwt.encode(
        {
            "sub": "user-123",
            "app_user": "ALICE_RS",
            "roles": ["ORDS_ADMIN"],
            "iss": "https://idp.example.com",
            "aud": "ords-api",
            "exp": now + 300,
        },
        rsa_priv,
        algorithm="RS256",
        headers={"kid": "rsa-key-1"},
    )
    rs_claims = await ords_auth.verify_jwt_token(rs256_jwt)
    assert rs_claims is not None
    assert rs_claims.app_user == "ALICE_RS"
    assert rs_claims.roles == ("ORDS_ADMIN",)

    rs_ctx = await ords_auth.authenticate_headers_async({"Authorization": f"Bearer {rs256_jwt}"})
    assert rs_ctx is not None
    assert rs_ctx.app_user == "ALICE_RS"

    within_leeway_jwt = jwt.encode(
        {
            "sub": "user-123",
            "app_user": "ALICE_LEEWAY",
            "iss": "https://idp.example.com",
            "aud": "ords-api",
            "exp": now - 10,
        },
        ec_priv,
        algorithm="ES256",
        headers={"kid": "ec-key-1"},
    )
    leeway_claims = await ords_auth.verify_jwt_token(within_leeway_jwt)
    assert leeway_claims is not None
    assert leeway_claims.app_user == "ALICE_LEEWAY"

    past_leeway_jwt = jwt.encode(
        {
            "sub": "user-123",
            "app_user": "ALICE_EXPIRED",
            "iss": "https://idp.example.com",
            "aud": "ords-api",
            "exp": now - 120,
        },
        ec_priv,
        algorithm="ES256",
        headers={"kid": "ec-key-1"},
    )
    assert await ords_auth.verify_jwt_token(past_leeway_jwt) is None

    wrong_aud_jwt = jwt.encode(
        {
            "sub": "user-123",
            "app_user": "ALICE",
            "iss": "https://idp.example.com",
            "aud": "wrong-aud",
            "exp": now + 300,
        },
        ec_priv,
        algorithm="ES256",
        headers={"kid": "ec-key-1"},
    )
    assert await ords_auth.verify_jwt_token(wrong_aud_jwt) is None

    hs256_jwt = jwt.encode(
        {
            "sub": "user-123",
            "app_user": "ALICE",
            "iss": "https://idp.example.com",
            "aud": "ords-api",
            "exp": now + 300,
        },
        "symmetric-secret-not-allowed-for-jwks",
        algorithm="HS256",
    )
    assert await ords_auth.verify_jwt_token(hs256_jwt) is None

    apex_auth = ApexSessionAuth(
        issuer="https://idp.example.com",
        audience="ords-api",
        jwks_verifier=verifier,
    )
    apex_jwt = jwt.encode(
        {
            "sub": "apex-user-9",
            "app_user": "CODY",
            "app_id": 105,
            "page_id": 12,
            "session_id": 777,
            "workspace_id": 1001,
            "page_items": {"P12_ORDER_ID": "45001"},
            "iss": "https://idp.example.com",
            "aud": "ords-api",
            "exp": now + 300,
        },
        ec_priv,
        algorithm="ES256",
        headers={"kid": "ec-key-1"},
    )
    apex_ctx = await apex_auth.authenticate_headers_async({"X-APEX-Handoff-Token": apex_jwt})
    assert apex_ctx is not None
    assert apex_ctx.app_id == 105
    assert apex_ctx.page_id == 12
    assert apex_ctx.session_id == 777
    assert apex_ctx.page_items == {"P12_ORDER_ID": "45001"}

    wrong_rsa_priv, _ = _build_rsa_jwks()
    wrong_sig_jwt = jwt.encode(
        {
            "sub": "user-123",
            "app_user": "ALICE",
            "iss": "https://idp.example.com",
            "aud": "ords-api",
            "exp": now + 300,
        },
        wrong_rsa_priv,
        algorithm="RS256",
        headers={"kid": "rsa-key-1"},
    )
    assert await ords_auth.verify_jwt_token(wrong_sig_jwt) is None

    unknown_kid_jwt = jwt.encode(
        {
            "sub": "user-123",
            "app_user": "ALICE",
            "iss": "https://idp.example.com",
            "aud": "ords-api",
            "exp": now + 300,
        },
        rsa_priv,
        algorithm="RS256",
        headers={"kid": "unknown-kid-999"},
    )
    assert await ords_auth.verify_jwt_token(unknown_kid_jwt) is None

    failing_jwks_verifier = JWKSVerifier(
        jwks_cfg,
        async_client=StubRequester(lambda *_args: HttpResponse(500, [], b"idp outage")),
    )
    failing_auth = ORDSSessionAuth(
        issuer="https://idp.example.com",
        audience="ords-api",
        jwks_verifier=failing_jwks_verifier,
    )
    with pytest.raises(JWKSUnavailableError):
        await failing_auth.verify_jwt_token(rs256_jwt)

    fractional_apex_jwt = jwt.encode(
        {
            "sub": "apex-user-9",
            "app_user": "CODY",
            "app_id": 105.5,
            "page_id": 12,
            "session_id": 777,
            "iss": "https://idp.example.com",
            "aud": "ords-api",
            "exp": now + 300,
        },
        ec_priv,
        algorithm="ES256",
        headers={"kid": "ec-key-1"},
    )
    assert await apex_auth.verify_jwt_token(fractional_apex_jwt) is None

    dual_auth = ORDSSessionAuth(
        "dual-mode-hmac-secret",
        issuer="https://idp.example.com",
        audience="ords-api",
        jwks_verifier=verifier,
    )
    hmac_token = dual_auth.issue_handoff_token(
        ORDSHandoffClaims(app_user="HMAC_USER", exp=now + 300, iss="https://idp.example.com", aud="ords-api")
    )
    assert await dual_auth.authenticate_headers_async({"Authorization": f"Bearer {hmac_token}"}) is None
    assert await dual_auth.authenticate_headers_async({"Authorization": hmac_token}) is None
    hmac_ctx = await dual_auth.authenticate_headers_async({"X-ORDS-Handoff-Token": hmac_token})
    assert hmac_ctx is not None
    assert hmac_ctx.app_user == "HMAC_USER"


async def test_third_party_pool_reuse_and_shielded_cancellation_cleanup() -> None:
    """Third-party attr-based pools clear metadata on reuse, evict on partial attach, and shield cancellation."""
    conn = _ThirdPartyAttrOracleConn()
    pool = _ThirdPartyReusablePool(conn)
    ctx_one = ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=101,
        app_user="OWNER_ONE",
        client_info="edge-1",
    )
    ctx_two = ApexSessionContext(
        app_id=105,
        page_id=13,
        session_id=102,
        app_user="OWNER_TWO",
    )

    async with ApexSessionManager.acquire_scoped(
        pool,
        ctx_one,
        trace_id="trace-owner-1",
        span_id="span-1",
        module="ModOne",
        action="act.one",
    ):
        conn.set_client_info("edge-1")
        assert _conn_attrs(conn)[0] == "ModOne"
        assert _conn_attrs(conn)[2] == "OWNER_ONE"

    assert pool.released is True
    assert _conn_attrs(conn) == (None, None, None, None, None, None)

    async with ApexSessionManager.acquire_scoped(pool, ctx_two, module="ModTwo", action="act.two"):
        assert _conn_attrs(conn)[2] == "OWNER_TWO"
        assert _conn_attrs(conn)[3] is None

    attach_conn = _CloseOnlyAttrOracleConn(fail_attach=True)
    attach_pool = _ThirdPartyReusablePool(attach_conn)
    with pytest.raises(RuntimeError, match="ORA-01031: attach failed"):
        async with ApexSessionManager.acquire_scoped(attach_pool, ctx_one, trace_id="t1"):
            pass
    assert attach_conn.close_count == 1
    assert attach_pool.released is True

    body_conn = _ThirdPartyAttrOracleConn(fail_detach=True, fail_evict=True)
    body_pool = _ThirdPartyReusablePool(body_conn)
    with pytest.raises(ValueError, match="business error") as exc_info:
        async with ApexSessionManager.acquire_scoped(body_pool, ctx_one, trace_id="t2"):
            raise ValueError("business error")
    assert body_conn.evict_count == 1
    assert body_conn.close_count == 1
    assert exc_info.value.__cause__ is not None
    assert "secret_marker_123" not in str(exc_info.value.__cause__)

    body_entered = asyncio.Event()
    detach_started = asyncio.Event()
    allow_detach_finish = asyncio.Event()
    cancel_conn = _ThirdPartyAttrOracleConn(
        slow_detach_event=detach_started,
        allow_detach_finish=allow_detach_finish,
    )
    cancel_pool = _ThirdPartyReusablePool(cancel_conn)

    async def _runner() -> None:
        async with ApexSessionManager.acquire_scoped(cancel_pool, ctx_one, trace_id="t3"):
            body_entered.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(_runner())
    await asyncio.wait_for(body_entered.wait(), 2.0)
    task.cancel()
    await asyncio.wait_for(detach_started.wait(), 2.0)
    task.cancel()
    allow_detach_finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert _conn_attrs(cancel_conn)[0] is None
    assert any("APEX_SESSION.DETACH;" in sql for sql, _ in cancel_conn.executed)
    assert cancel_pool.released is True


async def test_oracle_session_manager_trusted_package_and_evict_on_failed_detach() -> None:
    """Verify ApexSessionManager supports trusted VPD context procedures and evicts on failed detach."""
    ctx = ApexSessionContext(
        app_id=200,
        page_id=5,
        session_id=123456,
        app_user="ADMIN",
        vpd_context={"APEX_TENANT_CTX": {"TENANT_ID": "ACME"}},
    )
    ok_driver = _SlottedDriverWithEvict()
    ok_pool = _LeasePool(ok_driver)
    async with ApexSessionManager.acquire_scoped(
        ok_pool,
        ctx,
        trace_id="trace-1",
        span_id="span-2",
        context_package_proc="APEX_CTX_PKG.SET_VAL",
        context_clear_proc="APEX_CTX_PKG.CLEAR_VAL",
    ):
        assert ok_driver.set_attrs_calls == [
            {
                "client_identifier": "ADMIN",
                "module": "Vertebra",
                "action": "apex.request",
                "ecid": "trace-1:span-2",
            }
        ]
    assert ok_driver.evict_count == 0
    assert len(ok_driver.executed) == 2
    attach_sql, attach_binds = ok_driver.executed[0]
    assert "APEX_CTX_PKG.SET_VAL(:vpd_ns_0, :vpd_attr_0, :vpd_val_0);" in attach_sql
    assert "DBMS_SESSION.SET_CONTEXT" not in attach_sql
    assert attach_binds["vpd_ns_0"] == "APEX_TENANT_CTX"
    assert attach_binds["vpd_attr_0"] == "TENANT_ID"
    assert attach_binds["vpd_val_0"] == "ACME"

    detach_sql, detach_binds = ok_driver.executed[1]
    assert "APEX_CTX_PKG.CLEAR_VAL(:vpd_ns_0, :vpd_attr_0);" in detach_sql
    assert detach_binds == {"vpd_ns_0": "APEX_TENANT_CTX", "vpd_attr_0": "TENANT_ID"}

    bad_driver = _SlottedDriverWithEvict(fail_detach=True)
    bad_pool = _LeasePool(bad_driver)
    with pytest.raises(RuntimeError, match="ORA-03113"):
        async with ApexSessionManager.acquire_scoped(
            bad_pool,
            ctx,
            context_package_proc="APEX_CTX_PKG.SET_VAL",
            context_clear_proc="APEX_CTX_PKG.CLEAR_VAL",
        ):
            pass
    assert bad_driver.evict_count == 1
    assert bad_driver.set_attrs_calls[-1] == {
        "client_identifier": "",
        "module": "",
        "action": "",
        "ecid": "",
    }


def test_handoff_token_direct_struct_codec_roundtrip_and_malformed_rejection() -> None:
    """Direct msgspec struct encode/decode preserves exact roundtrip and malformed token rejection."""
    auth = ApexSessionAuth(secret="direct-codec-secret", issuer="apex", audience="vertebra")
    claims = ApexHandoffClaims(
        app_id=101,
        page_id=5,
        session_id=999,
        app_user="BOB",
        exp=2_000_000_000,
        roles=("ADMIN",),
        page_items={"P5_ID": "42"},
        iss="apex",
        aud="vertebra",
    )
    token = auth.issue_handoff_token(claims)
    verified = auth.verify_handoff_token(token, now_epoch=1_000_000_000)
    assert verified == claims

    def _sign(raw: bytes) -> str:
        enc = base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")
        sig = hmac.new(b"direct-codec-secret", enc.encode("ascii"), hashlib.sha256).hexdigest()
        return f"{enc}.{sig}"

    assert auth.verify_handoff_token(_sign(b"{not-valid-json"), now_epoch=1_000_000_000) is None
    assert auth.verify_handoff_token(_sign(b'{"app_id": "not-an-int"}'), now_epoch=1_000_000_000) is None
    assert auth.verify_handoff_token("!!!.deadbeef", now_epoch=1_000_000_000) is None
