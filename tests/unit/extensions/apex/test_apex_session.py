"""Unit tests for APEX handoff claim scoping and pooled Oracle session cleanup."""

import asyncio
import base64
import hashlib
import hmac
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from vertebra.extensions.apex.session import (
    ApexHandoffClaims,
    ApexSessionAuth,
    ApexSessionContext,
    OracleSessionManager,
)


class _PooledFakeOracleConn:
    __slots__ = (
        "action",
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
        "fail_reset_attrs",
        "has_evict",
        "module",
        "set_attrs_calls",
        "slow_detach_event",
    )

    def __init__(
        self,
        *,
        fail_attach: bool = False,
        fail_detach: bool = False,
        fail_evict: bool = False,
        fail_reset_attrs: bool = False,
        has_evict: bool = True,
        slow_detach_event: asyncio.Event | None = None,
    ) -> None:
        self.module: str | None = None
        self.action: str | None = None
        self.client_identifier: str | None = None
        self.ecid: str | None = None
        self.econtext_id: str | None = None
        self.client_info: str | None = None
        self.executed: list[tuple[str, Any]] = []
        self.set_attrs_calls: list[dict[str, str | None]] = []
        self.fail_attach = fail_attach
        self.fail_detach = fail_detach
        self.fail_evict = fail_evict
        self.fail_reset_attrs = fail_reset_attrs
        self.has_evict = has_evict
        self.slow_detach_event = slow_detach_event
        self.evict_count = 0
        self.close_count = 0

    def set_client_info(self, value: str | None) -> None:
        self.client_info = value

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
        if self.fail_attach and "APEX_SESSION.ATTACH" in statement:
            raise RuntimeError("ORA-01031: attach failed")
        if "APEX_SESSION.DETACH" in statement:
            if self.slow_detach_event is not None:
                self.slow_detach_event.set()
                await asyncio.sleep(0.02)
            if self.fail_detach:
                raise RuntimeError("ORA-03113: detach failed secret_marker_123")

    async def evict_connection(self) -> None:
        self.evict_count += 1
        if self.fail_evict:
            raise RuntimeError("evict failed secret_marker_123")

    async def close(self) -> None:
        self.close_count += 1


_CloseOnlyFakeOracleConn: type[_PooledFakeOracleConn] = type(
    "_CloseOnlyFakeOracleConn",
    (_PooledFakeOracleConn,),
    {"evict_connection": None},
)


class _ReusablePool:
    __slots__ = ("conn", "released")

    def __init__(self, conn: _PooledFakeOracleConn) -> None:
        self.conn = conn
        self.released = False

    @asynccontextmanager
    async def acquire(self) -> AsyncGenerator[_PooledFakeOracleConn]:
        self.released = False
        try:
            yield self.conn
        finally:
            self.released = True


@pytest.mark.parametrize(
    ("secret", "kwargs"),
    [
        ("", {}),
        ("   ", {}),
        (b"", {}),
        ("valid-secret", {"header_name": "   "}),
        ("valid-secret", {"issuer": ""}),
        ("valid-secret", {"issuer": "   "}),
        ("valid-secret", {"audience": ""}),
        ("valid-secret", {"audience": "   "}),
    ],
)
def test_apex_session_auth_rejects_blank_configuration(secret: str | bytes, kwargs: dict[str, Any]) -> None:
    """ApexSessionAuth rejects empty secrets and blank header/issuer/audience configuration."""
    with pytest.raises(ValueError):
        ApexSessionAuth(secret, **kwargs)


def test_apex_session_auth_scoped_claims_nbf_exp_and_malformed_inputs() -> None:
    """Verify issuer, audience, nbf, exact exp, context validation, and malformed token handling."""
    secret = "super-secret-handoff-key-xyz"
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

    assert scoped_auth.authenticate_headers({"X-APEX-Handoff-Token": token}, now_epoch=1499) is None
    ctx = scoped_auth.authenticate_headers({"X-APEX-Handoff-Token": token}, now_epoch=1500)
    assert ctx is not None
    assert ctx.app_user == "ALICE"

    missing_iss = scoped_auth.issue_handoff_token(
        ApexHandoffClaims(app_id=105, page_id=12, session_id=1, app_user="ALICE", exp=2000, aud="vertebra-api")
    )
    assert scoped_auth.verify_handoff_token(missing_iss, now_epoch=1500) is None
    assert scoped_auth.authenticate_headers({"x-apex-handoff-token": missing_iss}, now_epoch=1500) is None

    wrong_aud = scoped_auth.issue_handoff_token(
        ApexHandoffClaims(
            app_id=105,
            page_id=12,
            session_id=1,
            app_user="ALICE",
            exp=2000,
            iss="apex.example.com",
            aud="other-app",
        )
    )
    assert scoped_auth.verify_handoff_token(wrong_aud, now_epoch=1500) is None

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

    legacy_auth = ApexSessionAuth(secret)
    legacy_token = legacy_auth.issue_handoff_token(
        ApexHandoffClaims(app_id=105, page_id=12, session_id=1, app_user="LEGACY", exp=2000)
    )
    assert legacy_auth.verify_handoff_token(legacy_token, now_epoch=1500) is not None


async def test_pooled_connection_reuse_clears_all_metadata_and_client_info() -> None:
    """Two sequential owners on the same pooled connection see zero leaked metadata or CLIENT_INFO."""
    conn = _PooledFakeOracleConn()
    pool = _ReusablePool(conn)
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

    async with OracleSessionManager.acquire_scoped(
        pool,
        ctx_one,
        trace_id="trace-owner-1",
        span_id="span-1",
        module="ModOne",
        action="act.one",
    ) as borrowed:
        conn.set_client_info("edge-1")
        assert borrowed.module == "ModOne"
        assert borrowed.client_identifier == "OWNER_ONE"

    assert pool.released is True
    assert conn.module is None
    assert conn.action is None
    assert conn.client_identifier is None
    assert conn.ecid is None
    assert conn.econtext_id is None
    assert conn.client_info is None
    assert conn.set_attrs_calls[-1] == {
        "client_identifier": "",
        "module": "",
        "action": "",
        "ecid": "",
    }
    detach_sql = conn.executed[1][0]
    assert "DBMS_APPLICATION_INFO.SET_CLIENT_INFO(NULL);" in detach_sql

    async with OracleSessionManager.acquire_scoped(pool, ctx_two, module="ModTwo", action="act.two") as borrowed:
        assert borrowed.client_identifier == "OWNER_TWO"
        assert borrowed.ecid is None
        assert borrowed.econtext_id is None
        assert conn.client_info is None

    assert conn.module is None
    assert conn.action is None
    assert conn.client_identifier is None


async def test_partial_attach_body_error_and_cancellation_cleanup() -> None:
    """Partial attach evicts/closes, body error chains sanitized cleanup error, and cancellation is shielded."""
    attach_conn = _CloseOnlyFakeOracleConn(fail_attach=True)
    attach_pool = _ReusablePool(attach_conn)
    ctx = ApexSessionContext(app_id=105, page_id=12, session_id=1, app_user="ALICE")

    with pytest.raises(RuntimeError, match="ORA-01031: attach failed"):
        async with OracleSessionManager.acquire_scoped(attach_pool, ctx, trace_id="t1"):
            pass
    assert attach_conn.module is None
    assert attach_conn.action is None
    assert attach_conn.client_identifier is None
    assert attach_conn.ecid is None
    assert attach_conn.close_count == 1
    assert attach_pool.released is True

    body_conn = _PooledFakeOracleConn(fail_detach=True, fail_evict=True)
    body_pool = _ReusablePool(body_conn)
    with pytest.raises(ValueError, match="business error") as exc_info:
        async with OracleSessionManager.acquire_scoped(body_pool, ctx, trace_id="t2"):
            raise ValueError("business error")
    assert body_conn.evict_count == 1
    assert body_conn.close_count == 1
    assert body_conn.module is None
    assert body_conn.client_identifier is None
    assert exc_info.value.__cause__ is not None
    assert "secret_marker_123" not in str(exc_info.value.__cause__)

    detach_started = asyncio.Event()
    cancel_conn = _PooledFakeOracleConn(slow_detach_event=detach_started)
    cancel_pool = _ReusablePool(cancel_conn)

    async def _runner() -> None:
        async with OracleSessionManager.acquire_scoped(cancel_pool, ctx, trace_id="t3"):
            await asyncio.sleep(10)

    task = asyncio.create_task(_runner())
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cancel_conn.module is None
    assert cancel_conn.action is None
    assert cancel_conn.client_identifier is None
    assert cancel_conn.ecid is None
    assert any("APEX_SESSION.DETACH;" in sql for sql, _ in cancel_conn.executed)
    assert cancel_pool.released is True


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
