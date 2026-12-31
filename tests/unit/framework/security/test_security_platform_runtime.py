"""Unit tests for SecurityPlugin wiring, auth sessions, shared rate limits, headers, CSRF, JWT revocation, and CLI."""

import gc
import json
import sys
import threading
import time
import types
import weakref
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import jwt as pyjwt
import msgspec
import pytest
from click.testing import CliRunner
from sqlspec.adapters.aiosqlite import AiosqliteConfig

import vertebra.framework.security.headers as security_headers_mod
from tests._support.http import JWT_SECRET, hs256_token, rsa_key_pair
from tests.unit._wire import StubRequester
from vertebra._vertebra import HttpResponse, Request, Response
from vertebra.cli import cli
from vertebra.cli.plugin_registry import VertebraEnv
from vertebra.di import Provider, TypeDependency
from vertebra.framework import Vertebra, get, post
from vertebra.framework.exceptions import NotAuthorizedException, ServiceUnavailableException
from vertebra.framework.frontend.inertia import InertiaConfig, SyncInertiaMiddleware, inertia
from vertebra.framework.security import (
    RUNTIME_PLAN_OPT_KEY,
    AuthenticationMechanism,
    AuthorizationSnapshot,
    AuthSession,
    ContentSecurityPolicy,
    CSPMode,
    CSPNonce,
    CsrfConfig,
    CurrentUser,
    JWKSConfig,
    JWKSVerifier,
    JWTAuthGuard,
    KVRateLimitStore,
    KVSessionStore,
    MemoryAccessTokenRevocationStore,
    MemoryRateLimitStore,
    MemorySecurityEpochStore,
    MemorySessionStore,
    PermissionDeniedError,
    PresentedCredential,
    Principal,
    PublicController,
    RateLimitConfig,
    RateLimitDecision,
    RedisRateLimitStore,
    RevocationUnavailable,
    SecureController,
    SecurityConfig,
    SecurityContext,
    SecurityHeadersConfig,
    SecurityPlugin,
    SessionAuthMechanism,
    SessionBindingConfig,
    SQLSpecRateLimitStore,
    SQLSpecSessionStore,
    ValkeyRateLimitStore,
    any_of,
    composite_rate_limit_key,
    exclude,
    forwarded_client_key,
    public,
    required,
    requires_role,
    trusted_client_key,
)
from vertebra.framework.sessions import ServerSideSessionConfig, Session, SessionPlugin
from vertebra.framework.stores import MemoryStore, StoresPlugin
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.server.routing.paths import make_handler_id
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import encode_json_bytes

_PEPPER = b"p" * 32
_CSRF_SECRET = "csrf-runtime-test-secret-32-bytes"


class _DemoUser(msgspec.Struct, frozen=True):
    id: str
    email: str


async def test_session_hkdf_and_fallback_secret_rotation() -> None:
    """ServerSideSessionConfig derives HKDF keys and rotates cookies signed by fallback_secrets."""
    store = MemoryStore()
    old_secret = "old-session-signing-secret-v1-32b"
    new_secret = "new-session-signing-secret-v2-32b"

    def make_app(cfg: ServerSideSessionConfig) -> Vertebra:
        @post("/set")
        async def set_value(session: TypeDependency[Session]) -> dict[str, str]:
            session["user"] = "alice"
            return {"status": "set"}

        @get("/get")
        async def get_value(session: TypeDependency[Session]) -> dict[str, Any]:
            return {"user": session.get("user")}

        return Vertebra(
            route_handlers=[set_value, get_value],
            plugins=[StoresPlugin({"sessions": store}), SessionPlugin(cfg)],
        )

    app_v1 = make_app(ServerSideSessionConfig(secret=old_secret, store="sessions", secure=False, renew_on_access=False))
    async with AsyncTestClient(app_v1) as client_v1:
        res_set = await client_v1.post("/set")
        assert res_set.status_code == 200
        old_cookie = client_v1.cookies["session"]

    app_v2 = make_app(
        ServerSideSessionConfig(
            secret=new_secret,
            fallback_secrets=(old_secret,),
            store="sessions",
            secure=False,
            renew_on_access=False,
        )
    )
    async with AsyncTestClient(app_v2) as client_v2:
        res_get = await client_v2.get("/get", cookies={"session": old_cookie})
        assert res_get.status_code == 200
        assert res_get.json() == {"user": "alice"}
        resigned_headers = res_get.get_headers("set-cookie")
        assert resigned_headers
        new_cookie = resigned_headers[0].split(";", 1)[0].split("=", 1)[1]
        assert new_cookie != old_cookie

    app_v2_only = make_app(ServerSideSessionConfig(secret=new_secret, store="sessions", secure=False))
    async with AsyncTestClient(app_v2_only) as client_v2_only:
        res_reverified = await client_v2_only.get("/get", cookies={"session": new_cookie})
        assert res_reverified.json() == {"user": "alice"}
        res_rejected = await client_v2_only.get("/get", cookies={"session": old_cookie})
        assert res_rejected.json() == {"user": None}


def test_session_binding_config_validation() -> None:
    """SessionBindingConfig enforces secure/allow_insecure mutual rules, pepper length, and __Host- prefix."""
    with pytest.raises(ImproperConfigurationError, match="allow_insecure"):
        SessionBindingConfig(pepper=_PEPPER, cookie_name="vtb-binding", secure=False)
    with pytest.raises(ImproperConfigurationError, match="secure=True and allow_insecure=True"):
        SessionBindingConfig(pepper=_PEPPER, secure=True, allow_insecure=True)
    with pytest.raises(ImproperConfigurationError, match="at least 32 bytes"):
        SessionBindingConfig(pepper=b"short")
    with pytest.raises(ImproperConfigurationError, match="__Host-"):
        SessionBindingConfig(pepper=_PEPPER, cookie_name="__Host-binding", secure=False, allow_insecure=True)

    dev_cfg = SessionBindingConfig(pepper=_PEPPER, cookie_name="vtb-binding", secure=False, allow_insecure=True)
    assert "redacted" in repr(dev_cfg)
    assert _PEPPER.decode("ascii") not in repr(dev_cfg)


async def _make_memory_session_store(
    now: datetime,
    _tmp_path: Path,
) -> tuple[Any, Callable[[], Awaitable[None]] | None]:
    return MemorySessionStore(clock=lambda: now), None


async def _make_kv_session_store(
    now: datetime,
    _tmp_path: Path,
) -> tuple[Any, Callable[[], Awaitable[None]] | None]:
    return KVSessionStore(MemoryStore(), clock=lambda: now), None


async def _make_sqlspec_session_store(
    now: datetime,
    tmp_path: Path,
) -> tuple[Any, Callable[[], Awaitable[None]] | None]:
    sqlite_cfg = AiosqliteConfig(connection_config={"database": str(tmp_path / "sessions.db")})
    store = SQLSpecSessionStore(sqlite_cfg, clock=lambda: now)
    await store.create_table()
    return store, sqlite_cfg.close_pool


@pytest.mark.parametrize(
    "store_factory",
    [
        pytest.param(_make_memory_session_store, id="memory"),
        pytest.param(_make_kv_session_store, id="kv"),
        pytest.param(_make_sqlspec_session_store, id="sqlspec"),
    ],
)
async def test_session_stores_crud_ownership_and_rebind(
    store_factory: Callable[[datetime, Path], Awaitable[tuple[Any, Callable[[], Awaitable[None]] | None]]],
    tmp_path: Path,
) -> None:
    """MemorySessionStore, KVSessionStore, and SQLSpecSessionStore support CRUD, ownership revocation, and rebind."""
    now = datetime(2026, 12, 7, 12, 0, tzinfo=UTC)
    store, cleanup = await store_factory(now, tmp_path)
    try:
        s1 = AuthSession(
            session_id="sid-1",
            account_id="acct-1",
            security_epoch=1,
            created_at=now,
            authenticated_at=now,
            last_seen_at=now,
            expires_at=now + timedelta(hours=1),
        )
        s2 = AuthSession(
            session_id="sid-2",
            account_id="acct-1",
            security_epoch=1,
            created_at=now,
            authenticated_at=now,
            last_seen_at=now,
            expires_at=now + timedelta(hours=1),
        )
        await store.create(s1)
        await store.create(s2)
        assert (await store.get("sid-1")) == s1
        assert len(await store.list_for_account("acct-1")) == 2

        touched = await store.touch("sid-1", now=now + timedelta(minutes=10))
        assert touched is not None
        assert touched.last_seen_at == now + timedelta(minutes=10)

        assert await store.revoke("sid-1", account_id="other-acct") is False
        assert await store.get("sid-1") is not None

        replacement = AuthSession(
            session_id="sid-3",
            account_id="acct-1",
            security_epoch=2,
            created_at=now,
            authenticated_at=now,
            last_seen_at=now,
            expires_at=now + timedelta(hours=2),
        )
        rebound = await store.rebind("sid-1", replacement)
        assert rebound == replacement
        assert await store.get("sid-1") is None
        assert await store.get("sid-3") == replacement

        assert await store.revoke_others("acct-1", "sid-3") == 1
        assert await store.get("sid-2") is None
        assert await store.get("sid-3") is not None

        assert await store.revoke_all_for_account("acct-1") == 1
        assert await store.get("sid-3") is None
    finally:
        if cleanup is not None:
            await cleanup()


async def test_session_auth_mechanism_login_rotate_epoch_binding_and_logout() -> None:
    """SessionAuthMechanism rotates session IDs on establish/rebind, checks binding & epoch, and revokes on logout."""
    kv_store = MemoryStore()
    session_store = MemorySessionStore()
    epoch_store = MemorySecurityEpochStore({"alice": 1})
    binding_cfg = SessionBindingConfig(pepper=_PEPPER, cookie_name="vtb-binding", secure=False, allow_insecure=True)
    session_auth = SessionAuthMechanism(session_store, binding=binding_cfg, epoch_store=epoch_store)

    @post("/login", auth=public())
    async def login(request: Request, session: TypeDependency[Session]) -> dict[str, Any]:
        record, _cookie = await session_auth.establish(request, account_id="alice")
        return {"session_id": record.session_id, "rotated": session.rotated}

    @get("/me", auth=required("session"))
    async def me(principal: TypeDependency[Principal | None]) -> dict[str, str | None]:
        return {"subject": principal.subject if principal is not None else None}

    @post("/elevate", auth=required("session"))
    async def elevate(request: Request) -> dict[str, Any]:
        record, _cookie = await session_auth.rebind(request, methods=("password", "totp"))
        return {"session_id": record.session_id}

    @post("/logout", auth=required("session"))
    async def logout(request: Request) -> dict[str, bool]:
        return {"revoked": await session_auth.logout(request)}

    app = Vertebra(
        route_handlers=[login, me, elevate, logout],
        plugins=[
            StoresPlugin({"sessions": kv_store}),
            SessionPlugin(
                ServerSideSessionConfig(secret="session-secret-key-32-bytes-long", store="sessions", secure=False)
            ),
            SecurityPlugin(SecurityConfig(mechanisms=(session_auth,))),
        ],
    )

    async with AsyncTestClient(app) as client:
        unauth = await client.get("/me")
        assert unauth.status_code == 401

        login_resp = await client.post("/login")
        assert login_resp.status_code == 200
        body = login_resp.json()
        assert body["rotated"] is True
        first_sid = body["session_id"]
        assert "session" in client.cookies
        assert "vtb-binding" in client.cookies
        first_transport_cookie = client.cookies["session"]
        first_binding_cookie = client.cookies["vtb-binding"]

        me_resp = await client.get("/me")
        assert me_resp.status_code == 200
        assert me_resp.json() == {"subject": "alice"}

        tampered = await client.get(
            "/me",
            cookies={"session": first_transport_cookie, "vtb-binding": "sb_fake.tampered"},
        )
        assert tampered.status_code == 401

        elevate_resp = await client.post(
            "/elevate",
            cookies={"session": first_transport_cookie, "vtb-binding": first_binding_cookie},
        )
        assert elevate_resp.status_code == 200
        second_sid = elevate_resp.json()["session_id"]
        assert second_sid != first_sid
        assert await session_store.get(first_sid) is None

        me_after_rebind = await client.get("/me")
        assert me_after_rebind.status_code == 200

        await epoch_store.bump_epoch("alice")
        after_bump = await client.get("/me")
        assert after_bump.status_code == 401

        login_again = await client.post("/login")
        assert login_again.status_code == 200
        logout_resp = await client.post("/logout")
        assert logout_resp.status_code == 200
        assert logout_resp.json() == {"revoked": True}
        assert (await client.get("/me")).status_code == 401


def test_rate_limit_key_extractors() -> None:
    """trusted_client_key, forwarded_client_key, and composite_rate_limit_key enforce proxy trust and HMAC PII digests."""
    direct_req = Request.from_parts(
        "POST",
        "/login",
        b"",
        headers=[("x-forwarded-for", "198.51.100.1")],
        client=("203.0.113.5", 44321),
    )
    assert trusted_client_key(direct_req) == "203.0.113.5"

    no_client_req = Request.from_parts("POST", "/login", b"")
    assert trusted_client_key(no_client_req) is None

    fwd_extractor = forwarded_client_key(trusted_proxies=("10.0.0.0/8",))
    assert fwd_extractor(direct_req) == "203.0.113.5"

    proxied_req = Request.from_parts(
        "POST",
        "/login",
        b"",
        headers=[("x-forwarded-for", "spoofed-ignored, 198.51.100.77, 10.1.2.3")],
        client=("10.0.0.5", 50000),
    )
    assert fwd_extractor(proxied_req) == "198.51.100.77"

    hops_extractor = forwarded_client_key(trusted_proxies=("10.0.0.0/8",), trusted_proxy_hops=2)
    assert hops_extractor(proxied_req) == "198.51.100.77"

    comp = composite_rate_limit_key(
        pepper=_PEPPER,
        client_extractor=trusted_client_key,
        subject_extractor=lambda _req: "alice@example.com",
        scope="auth",
    )
    key = comp(direct_req)
    assert key is not None
    assert key.startswith("auth:r:POST /login|c:203.0.113.5|s:")
    assert "alice@example.com" not in key


async def test_shared_rate_limit_stores_and_fail_closed_vs_fail_open(tmp_path: Any) -> None:
    """Memory, KVRateLimitStore, Redis/Valkey Lua, and SQLSpec SQLite stores enforce limits and fail-closed/open modes."""
    now = [1000.0]
    mem_store = MemoryRateLimitStore(clock=lambda: now[0])
    assert (await mem_store.hit("k1", limit=2, window_seconds=10.0)).allowed is True
    assert (await mem_store.hit("k1", limit=2, window_seconds=10.0)).allowed is True
    denied = await mem_store.hit("k1", limit=2, window_seconds=10.0)
    assert denied.allowed is False
    assert denied.retry_after is not None and denied.retry_after >= 1
    now[0] += 11.0
    assert (await mem_store.hit("k1", limit=2, window_seconds=10.0)).allowed is True

    with pytest.raises(ImproperConfigurationError, match="KVRateLimitStore.key_prefix must be non-empty"):
        KVRateLimitStore(MemoryStore(), key_prefix="   ")
    kv_limiter = KVRateLimitStore(MemoryStore(), clock=lambda: now[0])
    assert (await kv_limiter.hit("k2", limit=1, window_seconds=30.0)).allowed is True
    assert (await kv_limiter.hit("k2", limit=1, window_seconds=30.0)).allowed is False

    class _MockRespDriver:
        def __init__(self) -> None:
            self.calls: list[tuple[str, list[str], list[Any]]] = []
            self._counts: dict[str, int] = {}

        async def eval_script(self, script: str, keys: list[str], args: list[Any]) -> list[int]:
            self.calls.append((script, list(keys), list(args)))
            key = keys[0]
            self._counts[key] = self._counts.get(key, 0) + int(args[0])
            return [self._counts[key], int(args[1])]

    redis_driver = _MockRespDriver()
    redis_store = RedisRateLimitStore(redis_driver)
    assert "INCRBY" in redis_store.script
    assert "PEXPIRE" in redis_store.script
    assert (await redis_store.hit("client-a", limit=2, window_seconds=30.0)).allowed is True
    assert (await redis_store.hit("client-a", limit=2, window_seconds=30.0)).allowed is True
    redis_denied = await redis_store.hit("client-a", limit=2, window_seconds=30.0)
    assert redis_denied.allowed is False
    assert redis_denied.retry_after == 30
    assert len(redis_driver.calls) == 3

    valkey_driver = _MockRespDriver()
    valkey_store = ValkeyRateLimitStore(valkey_driver)
    assert (await valkey_store.hit("client-b", limit=1, window_seconds=5.0)).allowed is True
    assert (await valkey_store.hit("client-b", limit=1, window_seconds=5.0)).allowed is False

    sql_now = [2000.0]
    rl_sql_cfg = AiosqliteConfig(connection_config={"database": str(tmp_path / "rl.db")})
    sql_store = SQLSpecRateLimitStore(rl_sql_cfg, clock=lambda: sql_now[0])
    try:
        await sql_store.create_table()
        assert (await sql_store.hit("sql-client", limit=2, window_seconds=60.0)).allowed is True
        assert (await sql_store.hit("sql-client", limit=2, window_seconds=60.0)).allowed is True
        assert (await sql_store.hit("sql-client", limit=2, window_seconds=60.0)).allowed is False
        sql_now[0] += 120.0
        assert await sql_store.purge_expired() >= 1
    finally:
        await rl_sql_cfg.close_pool()

    class _BrokenRateLimitStore:
        async def hit(
            self,
            key: str,
            *,
            limit: int,
            window_seconds: float,
            cost: int = 1,
        ) -> RateLimitDecision:
            _ = (key, limit, window_seconds, cost)
            msg = "backend down"
            raise ConnectionError(msg)

    @get("/ping")
    def ping() -> dict[str, str]:
        return {"ok": "yes"}

    closed_app = Vertebra(
        route_handlers=[ping],
        plugins=[
            SecurityPlugin(
                SecurityConfig(
                    rate_limit=RateLimitConfig(
                        store=_BrokenRateLimitStore(),
                        limit=5,
                        window_seconds=60,
                        fail_closed=True,
                    )
                )
            )
        ],
    )
    async with AsyncTestClient(closed_app) as client:
        res_503 = await client.get("/ping")
        assert res_503.status_code == 503

    open_app = Vertebra(
        route_handlers=[ping],
        plugins=[
            SecurityPlugin(
                SecurityConfig(
                    rate_limit=RateLimitConfig(
                        store=_BrokenRateLimitStore(),
                        limit=5,
                        window_seconds=60,
                        fail_closed=False,
                    )
                )
            )
        ],
    )
    async with AsyncTestClient(open_app) as client:
        res_200 = await client.get("/ping")
        assert res_200.status_code == 200
        assert res_200.json() == {"ok": "yes"}


def test_security_headers_csp_nonce_inertia_and_per_route_override() -> None:
    """SecurityHeadersConfig.hardened(), csp_nonce DI, Inertia propagation, and per-route overrides work end to end."""
    csp = ContentSecurityPolicy(
        directives={"default-src": ("'self'",), "script-src": ("'self'",)},
        mode=CSPMode.ENFORCE,
        nonce_directives=("script-src",),
    )
    headers_cfg = SecurityHeadersConfig.hardened(csp=csp)

    with pytest.raises(ImproperConfigurationError):
        ContentSecurityPolicy(directives={"default-src": ("'self'",)}, nonce_directives=("script-src",))
    with pytest.raises(ImproperConfigurationError):
        SecurityHeadersConfig(static={"Content-Security-Policy": "default-src 'none'"}, csp=csp)

    @get("/page")
    def page(csp_nonce: CSPNonce) -> Response:
        return Response(
            200,
            f"<script nonce='{csp_nonce}'></script>".encode(),
            headers={
                "Content-Type": "text/html",
                "X-Frame-Options": "SAMEORIGIN",
                "Content-Security-Policy": "stale-csp",
            },
        )

    @get("/no-headers", opt={"security_headers": False})
    def no_headers() -> dict[str, bool]:
        return {"raw": True}

    @get(
        "/report-only",
        opt={
            "security_headers": SecurityHeadersConfig(
                static={"X-Custom-Sec": "1"},
                csp=ContentSecurityPolicy(
                    directives={"default-src": ("'self'",)},
                    mode=CSPMode.REPORT_ONLY,
                ),
            )
        },
    )
    def report_only() -> dict[str, bool]:
        return {"report": True}

    app = Vertebra(
        route_handlers=[page, no_headers, report_only],
        plugins=[SecurityPlugin(SecurityConfig(headers=headers_cfg))],
    )

    with SyncTestClient(app) as client:
        r1 = client.get("/page")
        assert r1.status_code == 200
        assert r1.headers["x-content-type-options"] == "nosniff"
        assert r1.headers["referrer-policy"] == "no-referrer"
        assert r1.headers["strict-transport-security"] == "max-age=63072000; includeSubDomains"
        assert r1.headers["x-frame-options"] == "SAMEORIGIN"
        csp_val_1 = r1.headers["content-security-policy"]
        assert "stale-csp" not in csp_val_1
        nonce_1 = r1.text.split("nonce='", 1)[1].split("'", 1)[0]
        assert f"'nonce-{nonce_1}'" in csp_val_1

        r2 = client.get("/page")
        nonce_2 = r2.text.split("nonce='", 1)[1].split("'", 1)[0]
        assert nonce_2 != nonce_1
        assert f"'nonce-{nonce_2}'" in r2.headers["content-security-policy"]

        r_none = client.get("/no-headers")
        assert "x-content-type-options" not in r_none.headers
        assert "content-security-policy" not in r_none.headers

        r_ro = client.get("/report-only")
        assert r_ro.headers["x-custom-sec"] == "1"
        assert r_ro.headers["content-security-policy-report-only"] == "default-src 'self'"

    with pytest.raises(ImproperConfigurationError, match="csp_nonce"):
        Vertebra(
            dependencies={
                "csp_nonce": Provider(lambda: "taken", key="csp_nonce", scope="request", sync_to_thread=False)
            },
            plugins=[SecurityPlugin(SecurityConfig(headers=headers_cfg))],
        )

    inertia_mw = SyncInertiaMiddleware(InertiaConfig(enabled=True, root_template="<script></script>"))
    req_with_state_nonce = Request.from_parts(
        "GET",
        "/dashboard",
        b"",
        headers=[("x-csp-nonce", "header-fallback-nonce")],
    )
    req_with_state_nonce.state["csp_nonce"] = "state-nonce-abc"
    html_resp = inertia_mw.process(req_with_state_nonce, inertia("Dashboard", {"ok": True}))
    html_text = html_resp.body.decode("utf-8")
    assert 'nonce="state-nonce-abc"' in html_text
    assert "header-fallback-nonce" not in html_text


def test_read_request_context_uses_request_client_ip() -> None:
    """_read_request_context reads request.client[0] instead of hardcoding 127.0.0.1."""
    plugin = SecurityPlugin(jwt_auth=JWTAuthGuard(JWT_SECRET))
    app = Vertebra(plugins=[plugin])

    @app.get("/ip")
    def show_ip(ctx: TypeDependency[SecurityContext]) -> dict[str, str]:
        return {"ip": ctx.client_ip}

    spec = compile_handler_spec(app._handlers[make_handler_id("GET", "/ip")])
    req = Request.from_parts("GET", "/ip", b"", client=("198.51.100.42", 51234))
    assert spec.invoker(req) == {"ip": "198.51.100.42"}


async def test_csrf_public_cookie_issuance_and_header_credential_exemption_5_conditions() -> None:
    """Verify public(issue_csrf_cookie=True) and all 5 csrf_exempt_header_credentials runtime invariants."""
    with pytest.raises(ImproperConfigurationError, match="CsrfConfig"):
        SecurityConfig(csrf_exempt_header_credentials=True)

    session_store = MemorySessionStore()
    binding_cfg = SessionBindingConfig(pepper=_PEPPER, cookie_name="vtb-binding", secure=False, allow_insecure=True)
    session_auth = SessionAuthMechanism(session_store, binding=binding_cfg)

    with pytest.raises(ImproperConfigurationError, match="GET, HEAD, or OPTIONS"):
        bad_app = Vertebra(plugins=[SecurityPlugin(SecurityConfig(csrf=CsrfConfig(secret=_CSRF_SECRET)))])

        @bad_app.post("/bad-csrf-cookie", auth=public(issue_csrf_cookie=True))
        def bad_csrf_post() -> dict[str, bool]:
            return {"ok": True}

    with pytest.raises(ImproperConfigurationError, match="requires CsrfConfig"):
        no_csrf_app = Vertebra(plugins=[SecurityPlugin(SecurityConfig())])

        @no_csrf_app.get("/missing-csrf", auth=public(issue_csrf_cookie=True))
        def missing_csrf_get() -> dict[str, bool]:
            return {"ok": True}

    with pytest.raises(ImproperConfigurationError, match="Unknown authentication mechanism"):
        unknown_mech_app = Vertebra(plugins=[SecurityPlugin(SecurityConfig())])

        @unknown_mech_app.get("/unknown", auth=required("nonexistent"))
        def unknown_mech() -> dict[str, bool]:
            return {"ok": True}

    with pytest.raises(ImproperConfigurationError, match="cannot combine explicit auth policy"):
        contradict_app = Vertebra(plugins=[SecurityPlugin(SecurityConfig(exclude_paths=("/healthz",)))])

        @contradict_app.get("/healthz", auth=required())
        def contradict() -> dict[str, bool]:
            return {"ok": True}

    csrf_cfg = CsrfConfig(secret=_CSRF_SECRET, secure=False, allow_insecure=True)
    plugin = SecurityPlugin(
        SecurityConfig(
            csrf=csrf_cfg,
            csrf_exempt_header_credentials=True,
            session_cookie="session",
            binding_cookie="vtb-binding",
            mechanisms=(session_auth,),
        ),
        jwt_auth=JWTAuthGuard(JWT_SECRET),
    )

    @get("/csrf-token", auth=public(issue_csrf_cookie=True))
    async def get_csrf_token() -> dict[str, bool]:
        return {"issued": True}

    @post("/mutate", auth=any_of("bearer", "session"))
    async def mutate(principal: TypeDependency[Principal | None]) -> dict[str, str | None]:
        return {"subject": principal.subject if principal is not None else None}

    kv_store = MemoryStore()
    app = Vertebra(
        route_handlers=[get_csrf_token, mutate],
        plugins=[
            StoresPlugin({"sessions": kv_store}),
            SessionPlugin(
                ServerSideSessionConfig(secret="session-secret-key-32-bytes-long", store="sessions", secure=False)
            ),
            plugin,
        ],
    )

    mutate_route = next(r for r in app.routes if r.path == "/mutate")
    plan = mutate_route.opt[RUNTIME_PLAN_OPT_KEY]
    assert plan.csrf_required is True
    assert plan.csrf_exempt_header_credentials is True

    bearer_token = hs256_token({"sub": "api-client"})
    auth_header = ("authorization", f"Bearer {bearer_token}")

    async with AsyncTestClient(app) as client:
        csrf_res = await client.get("/csrf-token")
        assert csrf_res.status_code == 200
        set_cookies = csrf_res.get_headers("set-cookie")
        assert any(hdr.startswith("vtb_csrf=") for hdr in set_cookies)
        csrf_tok = client.cookies["vtb_csrf"]
        client.cookies.clear()

        ok_exempt = await client.post("/mutate", headers={"authorization": f"Bearer {bearer_token}"})
        assert ok_exempt.status_code == 200
        assert ok_exempt.json() == {"subject": "api-client"}

        ok_benign_cookie = await client.post(
            "/mutate",
            headers={"authorization": f"Bearer {bearer_token}", "cookie": "theme=dark"},
        )
        assert ok_benign_cookie.status_code == 200

        with_csrf_cookie = await client.post(
            "/mutate",
            headers={"authorization": f"Bearer {bearer_token}", "cookie": f"vtb_csrf={csrf_tok}"},
        )
        assert with_csrf_cookie.status_code == 403

        with_session_cookie = await client.post(
            "/mutate",
            headers={"authorization": f"Bearer {bearer_token}", "cookie": "session=abc.def"},
        )
        assert with_session_cookie.status_code == 403

        with_chunked_session_cookie = await client.post(
            "/mutate",
            headers={"authorization": f"Bearer {bearer_token}", "cookie": "session-1=chunk"},
        )
        assert with_chunked_session_cookie.status_code == 403

        with_binding_cookie = await client.post(
            "/mutate",
            headers={"authorization": f"Bearer {bearer_token}", "cookie": "vtb-binding=sb_x.y"},
        )
        assert with_binding_cookie.status_code == 403

        with_valid_csrf = await client.post(
            "/mutate",
            headers={
                "authorization": f"Bearer {bearer_token}",
                "cookie": f"vtb_csrf={csrf_tok}",
                "x-csrf-token": csrf_tok,
            },
        )
        assert with_valid_csrf.status_code == 200

        mutate_spec = compile_handler_spec(app._handlers[make_handler_id("POST", "/mutate")])
        dup_cookie_req = Request.from_parts(
            "POST",
            "/mutate",
            b"{}",
            handler_id=make_handler_id("POST", "/mutate"),
            headers=[auth_header, ("cookie", "theme=dark"), ("cookie", "lang=en")],
        )
        with pytest.raises(PermissionDeniedError):
            await mutate_spec.invoker(dup_cookie_req)

        active_session_req = Request.from_parts(
            "POST",
            "/mutate",
            b"{}",
            handler_id=make_handler_id("POST", "/mutate"),
            headers=[auth_header],
        )
        active_session_req.state["session"] = Session({"draft": "1"}, session_id="sid-live")
        with pytest.raises(PermissionDeniedError):
            await mutate_spec.invoker(active_session_req)

        mixed_cookie_req = Request.from_parts(
            "POST",
            "/mutate",
            b"{}",
            handler_id=make_handler_id("POST", "/mutate"),
            headers=[auth_header, ("cookie", "vtb-binding=sb_1.2")],
        )
        with pytest.raises(PermissionDeniedError):
            await mutate_spec.invoker(mixed_cookie_req)


async def test_jwt_and_jwks_revocation_identity_and_authorization_resolvers() -> None:
    """JWTAuthGuard and JWKSVerifier enforce jti presence, revocation 401, store outage 503, and resolvers."""
    revocation_store = MemoryAccessTokenRevocationStore()
    guard = JWTAuthGuard(JWT_SECRET, revocation=revocation_store)
    assert guard.require_jti is True

    valid_tok = hs256_token({"sub": "alice", "jti": "jti-1"})
    no_jti_tok = hs256_token({"sub": "alice"})
    revoked_tok = hs256_token({"sub": "alice", "jti": "jti-revoked"})
    await revocation_store.revoke("jti-revoked", subject="alice")

    assert (await guard.verify_token_async(valid_tok)).sub == "alice"
    with pytest.raises(NotAuthorizedException):
        await guard.verify_token_async(no_jti_tok)
    with pytest.raises(NotAuthorizedException):
        await guard.verify_token_async(revoked_tok)

    class _UnavailableStore:
        async def is_access_token_revoked(self, jti: str, *, subject: str) -> Any:
            _ = (jti, subject)
            return RevocationUnavailable(retry_after=15)

    class _RaisingStore:
        async def is_access_token_revoked(self, jti: str, *, subject: str) -> Any:
            _ = (jti, subject)
            msg = "redis down"
            raise RuntimeError(msg)

    class _BadTypeStore:
        async def is_access_token_revoked(self, jti: str, *, subject: str) -> Any:
            _ = (jti, subject)
            return "not-a-bool"

    with pytest.raises(ServiceUnavailableException) as unavail_exc:
        await JWTAuthGuard(JWT_SECRET, revocation=_UnavailableStore()).verify_token_async(valid_tok)
    assert unavail_exc.value.status_code == 503
    assert unavail_exc.value.headers == {"Retry-After": "15"}

    with pytest.raises(ServiceUnavailableException):
        await JWTAuthGuard(JWT_SECRET, revocation=_RaisingStore()).verify_token_async(valid_tok)

    with pytest.raises(ServiceUnavailableException):
        await JWTAuthGuard(JWT_SECRET, revocation=_BadTypeStore()).verify_token_async(valid_tok)

    rsa_priv, rsa_jwk = rsa_key_pair("kid-rev")
    jwks_body = encode_json_bytes({"keys": [rsa_jwk]})
    now_ts = int(time.time())
    verifier = JWKSVerifier(
        JWKSConfig(jwks_url="https://idp.example.test/jwks", audience="svc"),
        async_client=StubRequester(lambda *_: HttpResponse(200, content=jwks_body)),
        revocation=revocation_store,
    )
    jwks_ok = pyjwt.encode(
        {"sub": "alice", "aud": "svc", "jti": "jti-jwks-ok", "exp": now_ts + 300},
        rsa_priv,
        algorithm="RS256",
        headers={"kid": "kid-rev"},
    )
    jwks_revoked = pyjwt.encode(
        {"sub": "alice", "aud": "svc", "jti": "jti-revoked", "exp": now_ts + 300},
        rsa_priv,
        algorithm="RS256",
        headers={"kid": "kid-rev"},
    )
    assert (await verifier.verify_token(jwks_ok)).sub == "alice"
    with pytest.raises(NotAuthorizedException):
        await verifier.verify_token(jwks_revoked)

    async def resolve_identity(principal: Principal[Any]) -> _DemoUser:
        return _DemoUser(id=principal.subject, email=f"{principal.subject}@example.com")

    async def resolve_authz(principal: Principal[Any]) -> AuthorizationSnapshot:
        return AuthorizationSnapshot(roles=frozenset({"admin"}), scopes=principal.scopes | frozenset({"billing:read"}))

    class AdminController(SecureController):
        path = "/admin"

        @get("/profile", guards=[requires_role("admin")])
        async def profile(
            self,
            user: CurrentUser[_DemoUser],
            authz: TypeDependency[AuthorizationSnapshot],
        ) -> dict[str, Any]:
            return {"id": user.id, "email": user.email, "roles": sorted(authz.roles)}

    class OpenController(PublicController):
        path = "/open"

        @get("/ping")
        async def ping(self) -> dict[str, str]:
            return {"pong": "ok"}

    app = Vertebra(
        route_handlers=[AdminController, OpenController],
        plugins=[
            SecurityPlugin(
                SecurityConfig(
                    revocation_store=revocation_store,
                    identity_resolver=resolve_identity,
                    authorization_resolver=resolve_authz,
                ),
                jwt_auth=JWTAuthGuard(JWT_SECRET),
            )
        ],
    )

    async with AsyncTestClient(app) as client:
        assert (await client.get("/open/ping")).status_code == 200
        assert (await client.get("/admin/profile")).status_code == 401
        assert (
            await client.get("/admin/profile", headers={"authorization": f"Bearer {no_jti_tok}"})
        ).status_code == 401
        assert (
            await client.get("/admin/profile", headers={"authorization": f"Bearer {revoked_tok}"})
        ).status_code == 401
        ok = await client.get("/admin/profile", headers={"authorization": f"Bearer {valid_tok}"})
        assert ok.status_code == 200
        assert ok.json() == {"id": "alice", "email": "alice@example.com", "roles": ["admin"]}


def test_vtb_routes_security_cli_table_json_and_excluded_guards_warning(monkeypatch: pytest.MonkeyPatch) -> None:
    """Vtb routes --security prints Path/Method/Policy/Auth/CSRF/Guards, --json, and excluded-with-guards warning."""
    csrf_cfg = CsrfConfig(secret=_CSRF_SECRET, secure=False, allow_insecure=True)
    header_mech = AuthenticationMechanism(
        name="api_key",
        authenticate=lambda _req: None,
        header_credential=True,
    )
    session_mech = SessionAuthMechanism(MemorySessionStore())

    @get("/public-csrf", auth=public(issue_csrf_cookie=True))
    def public_csrf() -> dict[str, bool]:
        return {"ok": True}

    @post("/items", auth=any_of("api_key", "session"))
    def create_item() -> dict[str, bool]:
        return {"ok": True}

    @get("/healthz")
    def healthz() -> dict[str, bool]:
        return {"ok": True}

    @get("/legacy-excluded", auth=exclude(), guards=[requires_role("admin")])
    def legacy_excluded() -> dict[str, bool]:
        return {"ok": True}

    @post("/token-refresh", auth=public(), opt={"csrf_required": True, "csrf_exempt_cookieless": True})
    def token_refresh() -> dict[str, bool]:
        return {"ok": True}

    demo_app = Vertebra(
        route_handlers=[public_csrf, create_item, healthz, legacy_excluded, token_refresh],
        plugins=[
            SecurityPlugin(
                SecurityConfig(
                    csrf=csrf_cfg,
                    csrf_exempt_header_credentials=True,
                    mechanisms=(header_mech, session_mech),
                    require_default=True,
                ),
            )
        ],
    )

    mod = types.ModuleType("_vtb_sec_cli_test_app")
    mod.__dict__["app"] = demo_app
    monkeypatch.setitem(sys.modules, "_vtb_sec_cli_test_app", mod)

    runner = CliRunner()
    table_result = runner.invoke(cli, ["routes", "--security", "--app", "_vtb_sec_cli_test_app:app"])
    assert table_result.exit_code == 0, table_result.output
    for heading in ("Path", "Method", "Policy", "Auth", "CSRF", "Guards"):
        assert heading in table_result.output
    assert "/public-csrf" in table_result.output
    assert "issue-cookie" in table_result.output
    assert "required (header-exempt)" in table_result.output
    assert "required (cookieless-exempt)" in table_result.output
    assert "1 inherited (still denied)" in table_result.output
    assert "Warning: 1 excluded route carries inherited guards" in table_result.output

    json_result = runner.invoke(cli, ["routes", "--security", "--app", "_vtb_sec_cli_test_app:app", "--json"])
    assert json_result.exit_code == 0, json_result.output
    payload = json.loads(json_result.output)
    assert payload["total"] == 5

    tree_err = runner.invoke(cli, ["routes", "--security", "--format", "tree", "--app", "_vtb_sec_cli_test_app:app"])
    assert tree_err.exit_code != 0
    assert "tree" in tree_err.output.lower()

    removed_res = runner.invoke(cli, ["security", "routes"])
    assert removed_res.exit_code != 0
    assert payload["excluded"] == 2
    assert payload["excluded_with_guards"] == 1
    by_path = {entry["path"]: entry for entry in payload["routes"]}
    assert by_path["/public-csrf"]["policy"] == "public"
    assert by_path["/public-csrf"]["csrf"] == "issue-cookie"
    assert by_path["/items"]["policy"] == "required"
    assert by_path["/items"]["csrf"] == "required (header-exempt)"
    assert by_path["/legacy-excluded"]["excluded_with_guards"] is True
    assert by_path["/token-refresh"]["policy"] == "public"
    assert by_path["/token-refresh"]["csrf"] == "required (cookieless-exempt)"

    env_result = runner.invoke(
        cli,
        ["routes", "--security", "--json"],
        obj=VertebraEnv(app_path="_vtb_sec_cli_test_app:app", app=demo_app, cwd=Path.cwd()),
    )
    assert env_result.exit_code == 0


async def test_auth_policy_enforces_required_without_sources_and_with_custom_provider() -> None:
    """Explicit required() and SecureController return 401 without auth sources and enforce custom context providers."""

    class ProtectedController(SecureController):
        path = "/ctrl"

        @get("/secret")
        def secret(self) -> dict[str, bool]:
            return {"ok": True}

    @get("/explicit", auth=required())
    def explicit_route() -> dict[str, bool]:
        return {"ok": True}

    bare_app = Vertebra(
        route_handlers=[ProtectedController, explicit_route],
        plugins=[SecurityPlugin()],
    )
    async with AsyncTestClient(bare_app) as client:
        assert (await client.get("/ctrl/secret")).status_code == 401
        assert (await client.get("/explicit")).status_code == 401

    sync_calls = 0

    def sync_provider(request: Request) -> SecurityContext:
        nonlocal sync_calls
        sync_calls += 1
        if request.headers.get("x-user") == "alice":
            return SecurityContext(principal=Principal(subject="alice"))
        return SecurityContext(principal=None)

    @get("/sync-req", auth=required())
    def sync_req(ctx: TypeDependency[SecurityContext]) -> dict[str, str | None]:
        return {"sub": ctx.principal.subject if ctx.principal is not None else None}

    sync_app = Vertebra(
        route_handlers=[sync_req],
        plugins=[SecurityPlugin(security_context_provider=sync_provider)],
    )
    async with AsyncTestClient(sync_app) as client:
        assert (await client.get("/sync-req")).status_code == 401
        assert sync_calls == 1
        ok_sync = await client.get("/sync-req", headers={"x-user": "alice"})
        assert ok_sync.status_code == 200
        assert ok_sync.json() == {"sub": "alice"}
        assert sync_calls == 2

    async_calls = 0

    async def async_provider(request: Request) -> SecurityContext:
        nonlocal async_calls
        async_calls += 1
        if request.headers.get("x-user") == "bob":
            return SecurityContext(principal=Principal(subject="bob"))
        return SecurityContext(principal=None)

    @get("/async-req", auth=required())
    async def async_req(ctx: TypeDependency[SecurityContext]) -> dict[str, str | None]:
        return {"sub": ctx.principal.subject if ctx.principal is not None else None}

    async_app = Vertebra(
        route_handlers=[async_req],
        plugins=[SecurityPlugin(security_context_provider=async_provider)],
    )
    async with AsyncTestClient(async_app) as client:
        assert (await client.get("/async-req")).status_code == 401
        assert async_calls == 1
        ok_async = await client.get("/async-req", headers={"x-user": "bob"})
        assert ok_async.status_code == 200
        assert ok_async.json() == {"sub": "bob"}
        assert async_calls == 2


async def test_security_plugin_before_session_plugin_resolves_cookies_for_csrf_exemption() -> None:
    """Registering SecurityPlugin before SessionPlugin still detects session, chunked, and binding cookies."""
    kv_store = MemoryStore()
    session_store = MemorySessionStore()
    binding_cfg = SessionBindingConfig(pepper=_PEPPER, cookie_name="vtb-binding", secure=False, allow_insecure=True)
    session_auth = SessionAuthMechanism(session_store, binding=binding_cfg)

    @post("/mutate", auth=any_of("bearer", "session"))
    async def mutate(principal: TypeDependency[Principal[Any] | None]) -> dict[str, str | None]:
        return {"subject": principal.subject if principal is not None else None}

    app = Vertebra(
        route_handlers=[mutate],
        plugins=[
            SecurityPlugin(
                SecurityConfig(
                    csrf=CsrfConfig(secret=_CSRF_SECRET, secure=False, allow_insecure=True),
                    csrf_exempt_header_credentials=True,
                    mechanisms=(session_auth,),
                ),
                jwt_auth=JWTAuthGuard(JWT_SECRET),
            ),
            StoresPlugin({"sessions": kv_store}),
            SessionPlugin(
                ServerSideSessionConfig(
                    secret="session-secret-key-32-bytes-long",
                    store="sessions",
                    cookie_name="custom_sess",
                    secure=False,
                )
            ),
        ],
    )

    bearer_token = hs256_token({"sub": "api-client"})
    async with AsyncTestClient(app) as client:
        ok = await client.post("/mutate", headers={"authorization": f"Bearer {bearer_token}"})
        assert ok.status_code == 200

        with_sess = await client.post(
            "/mutate",
            headers={"authorization": f"Bearer {bearer_token}", "cookie": "custom_sess=abc.def"},
        )
        assert with_sess.status_code == 403

        with_chunked = await client.post(
            "/mutate",
            headers={"authorization": f"Bearer {bearer_token}", "cookie": "custom_sess-0=chunk"},
        )
        assert with_chunked.status_code == 403

        with_binding = await client.post(
            "/mutate",
            headers={"authorization": f"Bearer {bearer_token}", "cookie": "vtb-binding=sb_x.y"},
        )
        assert with_binding.status_code == 403


async def test_memory_rate_limit_mixed_windows_sql_dialect_validation_and_sync_client_fallback() -> None:
    """MemoryRateLimitStore preserves active mixed-window buckets, SQLSpec rejects unknown dialects, and sync RL uses client IP."""
    now = [1000.0]
    store = MemoryRateLimitStore(max_keys=2, clock=lambda: now[0])
    assert (await store.hit("long-key", limit=1, window_seconds=3600.0)).allowed is True
    assert (await store.hit("short-key", limit=1, window_seconds=10.0)).allowed is True
    now[0] += 15.0
    assert (await store.hit("new-key", limit=1, window_seconds=60.0)).allowed is True
    assert (await store.hit("long-key", limit=1, window_seconds=3600.0)).allowed is False

    class _UnknownDialectConfig:
        dialect = "mysql"

    with pytest.raises(ImproperConfigurationError, match="Unsupported SQLSpec dialect"):
        SQLSpecRateLimitStore(_UnknownDialectConfig())

    for bad_window in (True, False, 0, -5, float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError, match="must be a finite positive number"):
            RateLimitConfig(window_seconds=bad_window)

    @get("/rl-sync")
    def rl_sync() -> dict[str, bool]:
        return {"ok": True}

    rl_app = Vertebra(
        route_handlers=[rl_sync],
        plugins=[
            SecurityPlugin(
                SecurityConfig(
                    rate_limit=RateLimitConfig(requests_per_window=1, window_seconds=60, key_header=None),
                    exclude_paths=(),
                )
            )
        ],
    )
    spec = compile_handler_spec(rl_app._handlers[make_handler_id("GET", "/rl-sync")])
    req_a = Request.from_parts("GET", "/rl-sync", b"", client=("198.51.100.1", 12345))
    req_b = Request.from_parts("GET", "/rl-sync", b"", client=("198.51.100.2", 12345))
    assert spec.invoker(req_a) == {"ok": True}
    assert spec.invoker(req_b) == {"ok": True}


def test_secret_redaction_in_csrf_config_and_presented_credential_repr() -> None:
    """CsrfConfig and PresentedCredential redact secret and credential values in repr()."""
    csrf_cfg = CsrfConfig(secret="super-secret-csrf-key-value-32-bytes")
    assert "secret=<redacted>" in repr(csrf_cfg)
    assert "super-secret-csrf-key-value-32-bytes" not in repr(csrf_cfg)

    cred = PresentedCredential(value="raw-api-key-secret", slot="x-api-key", mechanism="api_key")
    assert "value=<redacted>" in repr(cred)
    assert "raw-api-key-secret" not in repr(cred)


def test_precompiled_csp_template_nonce_interpolation_and_validation() -> None:
    """ContentSecurityPolicy precompiles static/nonce templates with exact output and nonce validation."""
    csp = ContentSecurityPolicy(
        directives={
            "default-src": ("'self'",),
            "script-src": ("'self'", "https://cdn.example"),
            "style-src": ("'self'",),
        },
        nonce_directives=("script-src", "style-src"),
    )
    expected = (
        "default-src 'self'; script-src 'self' https://cdn.example 'nonce-abc123'; style-src 'self' 'nonce-abc123'"
    )
    assert csp.serialize(nonce="abc123") == expected
    assert csp.serialize(nonce="xyz789") == expected.replace("abc123", "xyz789")

    static_csp = ContentSecurityPolicy(directives={"default-src": ("'none'",), "img-src": ("'self'",)})
    assert static_csp.serialize() == "default-src 'none'; img-src 'self'"
    assert static_csp.serialize(nonce="ignored") == "default-src 'none'; img-src 'self'"


@pytest.mark.parametrize(
    "bad_nonce",
    ["", None, "bad nonce", "bad'nonce", "bad;nonce", "bad\nnonce", "bad\x7fnonce"],
)
def test_precompiled_csp_template_rejects_invalid_nonce(bad_nonce: str | None) -> None:
    """ContentSecurityPolicy rejects empty, missing, and unsafe nonce values."""
    csp = ContentSecurityPolicy(
        directives={"default-src": ("'self'",), "script-src": ("'self'",)},
        nonce_directives=("script-src",),
    )
    with pytest.raises(ImproperConfigurationError):
        csp.serialize(nonce=bad_nonce)


def test_csp_template_cache_reentrant_eviction_and_id_reuse_guard() -> None:
    """_CSP_TEMPLATE_CACHE evicts re-entrantly under its lock and guards against id() reuse."""
    errors: list[BaseException] = []

    def _evict_under_lock() -> None:
        try:
            policy = ContentSecurityPolicy(directives={"default-src": ("'self'",)})
            obj_id = id(policy)
            with security_headers_mod._CSP_TEMPLATE_CACHE._lock:
                del policy
                gc.collect()
                assert (obj_id, "csp") not in security_headers_mod._CSP_TEMPLATE_CACHE
        except (AssertionError, LookupError, RuntimeError, TypeError, ValueError) as exc:
            errors.append(exc)

    thread = threading.Thread(target=_evict_under_lock, daemon=True)
    thread.start()
    thread.join(timeout=5.0)
    assert not thread.is_alive()
    assert errors == []

    live = ContentSecurityPolicy(directives={"default-src": ("'self'",)})
    other = ContentSecurityPolicy(directives={"default-src": ("'none'",)})
    live_key = (id(live), "csp")
    other_key = (id(other), "csp")
    live_entry = security_headers_mod._CSP_TEMPLATE_CACHE._entries[live_key]
    try:
        with security_headers_mod._CSP_TEMPLATE_CACHE._lock:
            security_headers_mod._CSP_TEMPLATE_CACHE._entries[live_key] = (weakref.ref(other), "default-src 'none'")
        assert live.serialize() == "default-src 'self'"
    finally:
        with security_headers_mod._CSP_TEMPLATE_CACHE._lock:
            security_headers_mod._CSP_TEMPLATE_CACHE._entries[live_key] = live_entry

    with security_headers_mod._CSP_TEMPLATE_CACHE._lock:
        security_headers_mod._CSP_TEMPLATE_CACHE._entries[other_key] = live_entry
    del other
    gc.collect()
    assert security_headers_mod._CSP_TEMPLATE_CACHE._entries.get(other_key) is live_entry
    with security_headers_mod._CSP_TEMPLATE_CACHE._lock:
        security_headers_mod._CSP_TEMPLATE_CACHE._entries.pop(other_key, None)
