"""End-to-end integration tests exercising all Spec 4 Security Platform pillars inside SyncTestClient and AsyncTestClient."""

from __future__ import annotations

import json
import re
import sys
import types
import uuid
from collections.abc import AsyncIterator, MutableMapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs, urlsplit

import msgspec
import pytest
from click.testing import CliRunner

from vertebra._vertebra import Request, Response
from vertebra.cli import cli
from vertebra.framework import NotAuthorizedException, Vertebra, get, post
from vertebra.framework.auth.accounts import (
    LifecycleAccepted,
    MemoryAccountStore,
    PurposeTokenCodec,
    RegistrationMode,
    RegistrationService,
    VerificationOutcome,
    VerificationStatus,
    VerificationTokenService,
)
from vertebra.framework.auth.api_keys import (
    APIKeyConfig,
    APIKeyService,
    MemoryAPIKeyStore,
    create_api_key_mechanism,
)
from vertebra.framework.auth.local import (
    LocalAccessToken,
    LocalAccessTokenIssuer,
    LocalAuthConfig,
    LocalAuthService,
    ScryptPasswordHasher,
)
from vertebra.framework.auth.mfa import (
    MemoryMFALoginChallengeStore,
    MemoryMFAStore,
    MFALoginService,
    MFARequired,
    MFAService,
    TOTPMethod,
    TOTPProvisioningGrant,
    totp_code,
)
from vertebra.framework.auth.oauth import OAuthIdentity, ProviderTokenSet
from vertebra.framework.auth.oauth_accounts import (
    MemoryOAuthAccountStore,
    OAuthAccountService,
    OAuthLinkProof,
    UnlinkStatus,
)
from vertebra.framework.di import NamedDependency, Provider, TypeDependency
from vertebra.framework.inertia import InertiaConfig, InertiaPlugin, InertiaResponse, inertia
from vertebra.framework.live import LiveState, LiveStateRoom
from vertebra.framework.params import JSONBody
from vertebra.framework.realtime_auth import LiveStateTicketMount, RealtimeSession, WebViewOriginPolicy
from vertebra.framework.security import (
    AESGCMSecretProtector,
    AssuranceTrait,
    Authenticated,
    AuthenticationEvidence,
    AuthenticationMechanism,
    AuthorizationSnapshot,
    ContentSecurityPolicy,
    CookieTokenResponse,
    CredentialRestrictions,
    CSPMode,
    CSPNonce,
    CsrfConfig,
    CurrentUser,
    InvalidCredentials,
    JWTAuthGuard,
    KeyRing,
    MemoryAccessTokenRevocationStore,
    MemoryRefreshTokenStore,
    MemorySecurityEpochStore,
    MemorySessionStore,
    MemoryStepUpStore,
    MemoryWebSocketConnectTokenStore,
    NoCredentials,
    Principal,
    PublicController,
    RefreshRotationOutcome,
    RefreshRotationResult,
    RefreshTokenService,
    ResourcePermission,
    RevocationUnavailable,
    SecretProtectorKey,
    SecureController,
    SecurityConfig,
    SecurityContext,
    SecurityHeadersConfig,
    SecurityPlugin,
    SessionAuthMechanism,
    SessionBindingConfig,
    StepUpService,
    TokenCookieConfig,
    TokenDelivery,
    TokenPair,
    TokenPairService,
    TokenRouteConfig,
    WebSocketConnectTokenIssuer,
    WebSocketSecurityConfig,
    any_of,
    extract_websocket_handshake,
    public,
    required,
    requires_assurance,
    requires_resource_permission,
    requires_scope,
    requires_tenant_role,
)
from vertebra.framework.security.operations import (
    REFRESH_ROTATE,
    FixedWindowOperationRateLimiter,
    OperationRateLimitGuard,
    RateLimitPolicy,
)
from vertebra.framework.sessions import ServerSideSessionConfig, Session, SessionPlugin
from vertebra.framework.stores import MemoryStore, StoresPlugin
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.utils.serializers import decode_json, encode_json_bytes

_JWT_SECRET_BYTES = b"vertebra-e2e-jwt-signing-secret-32b!"
_CSRF_SECRET = "vertebra-e2e-csrf-signing-secret-32b!"
_SESSION_SECRET = "vertebra-e2e-session-secret-key-32b!"
_BINDING_PEPPER = b"b" * 32
_API_KEY_PEPPER = b"a" * 32
_PURPOSE_PEPPER = b"p" * 32
_MFA_PEPPER = b"m" * 32
_STEP_UP_SECRET = b"s" * 32
_AES_KEY_V1 = b"k" * 32
_ISSUER = "https://auth.vertebra.test"
_AUDIENCE = "vertebra-e2e-api"


@dataclass(frozen=True)
class _DomainUser:
    """Hydrated domain user returned by a custom identity resolver."""

    id: str
    email: str
    tier: str


@dataclass
class _DbConnection:
    """Simulated request-scoped database connection tracking lifecycle events."""

    conn_id: str


@dataclass
class _AuditSession:
    """Simulated request-scoped audit session layered on top of a database connection."""

    session_id: str
    conn: _DbConnection
    checked_by_guard: bool = False


class _StepUpRequestBody(msgspec.Struct, frozen=True):
    """Request payload specifying the action purpose for a step-up grant."""

    purpose: str


class _RefreshRequestBody(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Optional JSON body carrying an explicit refresh token."""

    refresh_token: str | None = None


class _ToggleableRevocationStore:
    """Access-token revocation store wrapper supporting deterministic fail-closed outage simulation."""

    def __init__(self, inner: MemoryAccessTokenRevocationStore) -> None:
        """Wrap an in-memory revocation store with an outage toggle."""
        self._inner = inner
        self.outage = False
        self.retry_after = 30

    async def revoke(
        self,
        jti: str,
        *,
        subject: str,
        expires_at: datetime | None = None,
    ) -> None:
        """Delegate JTI revocation to the underlying in-memory store."""
        await self._inner.revoke(jti, subject=subject, expires_at=expires_at)

    async def is_access_token_revoked(self, jti: str, *, subject: str) -> bool | RevocationUnavailable:
        """Return RevocationUnavailable during outage mode, otherwise query the inner store."""
        if self.outage:
            return RevocationUnavailable(retry_after=self.retry_after)
        return await self._inner.is_access_token_revoked(jti, subject=subject)


def _extract_inertia_script_nonce(html_body: str) -> str:
    """Extract the nonce attribute from the Inertia bootstrap page script element."""
    match = re.search(r'<script[^>]*data-page="app"[^>]*nonce="([^"]+)"', html_body)
    assert match is not None, f"Missing nonce-bearing Inertia script tag in HTML: {html_body!r}"
    return match.group(1)


def _extract_inertia_page_props(html_body: str) -> dict[str, Any]:
    """Parse the JSON props payload embedded in the Inertia page script element."""
    match = re.search(r'<script[^>]*data-page="app"[^>]*>\s*(\{.*?\})\s*</script>', html_body, flags=re.DOTALL)
    assert match is not None, f"Missing Inertia page JSON payload in HTML: {html_body!r}"
    payload = json.loads(match.group(1))
    props = payload.get("props")
    assert isinstance(props, dict)
    return props


@pytest.mark.anyio
async def test_e2e_controllers_layered_auth_di_guards_authorization_and_step_up() -> None:
    """Exercise SecureController, PublicController, require_default, DI-in-Guards, authorization predicates, and StepUpService."""
    events: list[str] = []
    counters = {"db": 0, "audit": 0}
    step_up_store = MemoryStepUpStore()
    step_up_service = StepUpService(step_up_store, secret=_STEP_UP_SECRET, ttl=timedelta(minutes=5))
    token_issuer = LocalAccessTokenIssuer(
        KeyRing(_JWT_SECRET_BYTES),
        issuer=_ISSUER,
        audience=_AUDIENCE,
    )

    async def provide_db_conn() -> AsyncIterator[_DbConnection]:
        counters["db"] += 1
        conn = _DbConnection(conn_id=f"db-{counters['db']}")
        events.append(f"open:{conn.conn_id}")
        try:
            yield conn
        finally:
            events.append(f"close:{conn.conn_id}")

    async def provide_audit_session(
        db_conn: NamedDependency[_DbConnection],
    ) -> AsyncIterator[_AuditSession]:
        counters["audit"] += 1
        audit = _AuditSession(session_id=f"audit-{counters['audit']}", conn=db_conn)
        events.append(f"open:{audit.session_id}")
        try:
            yield audit
        finally:
            events.append(f"close:{audit.session_id}")

    async def authenticate_bearer_with_step_up(
        request: Request,
    ) -> Authenticated[Principal[Any]] | InvalidCredentials | NoCredentials:
        auth_header = request.headers.get("authorization")
        if not auth_header:
            return NoCredentials()
        scheme, sep, raw_token = auth_header.strip().partition(" ")
        if not sep or scheme.lower() != "bearer" or not raw_token:
            return InvalidCredentials()
        claims = token_issuer.verify_token(raw_token)
        if claims is None:
            return InvalidCredentials()
        subject = str(claims["sub"])
        principal = Principal(subject=subject, claims=dict(claims))
        step_up_token = request.headers.get("x-step-up-token")
        if step_up_token:
            grant = await step_up_service.verify(
                step_up_token,
                principal_id=subject,
                security_epoch=int(claims["se"]),
                purpose="delete-account",
                transport_binding=raw_token.encode("ascii"),
            )
            if grant is not None:
                traits = frozenset(AssuranceTrait(item) for item in grant.traits)
                evidence = AuthenticationEvidence(
                    mechanism="bearer",
                    slot="authorization",
                    authenticated_at=grant.authenticated_at,
                    expires_at=grant.expires_at,
                    methods=grant.methods,
                    traits=traits,
                    purpose=grant.purpose,
                )
                return Authenticated(principal=principal, evidence=evidence)
        evidence = AuthenticationEvidence(
            mechanism="bearer",
            slot="authorization",
            authenticated_at=datetime.now(UTC),
            methods=frozenset({"pwd"}),
            amr=("pwd",),
        )
        return Authenticated(principal=principal, evidence=evidence)

    bearer_mechanism = AuthenticationMechanism(
        name="bearer",
        authenticate=authenticate_bearer_with_step_up,
        header_credential=True,
        participates_by_default=True,
    )

    async def resolve_identity(principal: Principal[Any]) -> _DomainUser:
        return _DomainUser(
            id=principal.subject,
            email=f"{principal.subject}@acme.example",
            tier="enterprise",
        )

    async def resolve_authorization(principal: Principal[Any]) -> AuthorizationSnapshot:
        if principal.subject == "alice":
            return AuthorizationSnapshot(
                tenant_roles={"acme": frozenset({"admin"})},
                resources=(ResourcePermission(resource="orders", scopes=frozenset({"write"})),),
            )
        return AuthorizationSnapshot(
            tenant_roles={"acme": frozenset({"admin"})},
            resources=(ResourcePermission(resource="orders", scopes=frozenset({"read"})),),
        )

    async def audit_di_guard(
        request: Request,
        user: CurrentUser[_DomainUser],
        authz: TypeDependency[AuthorizationSnapshot],
        audit_session: NamedDependency[_AuditSession],
    ) -> bool:
        assert isinstance(user, _DomainUser)
        assert any(perm.resource == "orders" and "write" in perm.scopes for perm in authz.resources)
        audit_session.checked_by_guard = True
        events.append(f"guard:{user.id}:{audit_session.session_id}")
        mode = request.headers.get("x-audit-approve")
        if mode == "reauth":
            msg = "Re-authentication required by audit policy"
            raise NotAuthorizedException(msg)
        return mode == "yes"

    class OpenController(PublicController):
        path = "/public"

        @get("/status")
        async def status(self) -> dict[str, str]:
            return {"status": "open"}

    class ProtectedController(SecureController):
        path = "/api"

        @post(
            "/tenants/{tenant_id:str}/orders",
            guards=[
                requires_tenant_role("admin", tenant_parameter="tenant_id"),
                requires_resource_permission("orders", "write"),
                audit_di_guard,
            ],
        )
        async def create_order(
            self,
            tenant_id: str,
            user: CurrentUser[_DomainUser],
            audit_session: NamedDependency[_AuditSession],
        ) -> dict[str, Any]:
            events.append(f"handler:{user.id}:{audit_session.session_id}")
            return {
                "tenant": tenant_id,
                "user_id": user.id,
                "email": user.email,
                "audit_session_id": audit_session.session_id,
                "db_conn_id": audit_session.conn.conn_id,
                "guard_checked": audit_session.checked_by_guard,
            }

        @post("/auth/step-up")
        async def issue_step_up(
            self,
            request: Request,
            user: CurrentUser[_DomainUser],
            payload: JSONBody[_StepUpRequestBody],
        ) -> dict[str, str]:
            auth_header = request.headers.get("authorization") or ""
            raw_bearer = auth_header.split(" ", 1)[1]
            cred = await step_up_service.issue(
                principal_id=user.id,
                security_epoch=0,
                purpose=payload.purpose,
                transport_binding=raw_bearer.encode("ascii"),
                methods=frozenset({"totp"}),
                traits=frozenset({AssuranceTrait.USER_VERIFIED.value}),
            )
            return {"step_up_token": cred.token, "purpose": cred.purpose}

        @post(
            "/account/delete",
            guards=[
                requires_assurance(
                    traits=(AssuranceTrait.USER_VERIFIED,),
                    purpose="delete-account",
                )
            ],
        )
        async def delete_account(self, user: CurrentUser[_DomainUser]) -> dict[str, Any]:
            return {"deleted": True, "user_id": user.id}

    @get("/default-protected")
    async def default_protected(user: CurrentUser[_DomainUser]) -> dict[str, str]:
        return {"user_id": user.id}

    app = Vertebra(
        route_handlers=[OpenController, ProtectedController, default_protected],
        dependencies={
            "db_conn": Provider(provide_db_conn, scope="request"),
            "audit_session": Provider(provide_audit_session, scope="request"),
        },
        plugins=[
            SecurityPlugin(
                SecurityConfig(
                    require_default=True,
                    mechanisms=(bearer_mechanism,),
                    identity_resolver=resolve_identity,
                    authorization_resolver=resolve_authorization,
                )
            )
        ],
    )

    store = MemoryAccountStore()
    alice_state = store.add_account(identifier="alice@acme.example", password_hash="$scrypt$dummy", account_id="alice")
    bob_state = store.add_account(identifier="bob@acme.example", password_hash="$scrypt$dummy", account_id="bob")
    alice_issued = await token_issuer.issue(alice_state)
    bob_issued = await token_issuer.issue(bob_state)
    assert isinstance(alice_issued, LocalAccessToken)
    assert isinstance(bob_issued, LocalAccessToken)
    alice_headers = {"authorization": f"Bearer {alice_issued.access_token}"}
    bob_headers = {"authorization": f"Bearer {bob_issued.access_token}"}

    async with AsyncTestClient(app) as client:
        public_res = await client.get("/public/status")
        assert public_res.status_code == 200
        assert public_res.json() == {"status": "open"}

        assert (await client.get("/default-protected")).status_code == 401
        default_ok = await client.get("/default-protected", headers=alice_headers)
        assert default_ok.status_code == 200
        assert default_ok.json() == {"user_id": "alice"}

        events.clear()
        unauth_order = await client.post("/api/tenants/acme/orders")
        assert unauth_order.status_code == 401
        assert events == []

        wrong_tenant = await client.post(
            "/api/tenants/globex/orders",
            headers={**alice_headers, "x-audit-approve": "yes"},
        )
        assert wrong_tenant.status_code == 403
        assert events == []

        wrong_scope = await client.post(
            "/api/tenants/acme/orders",
            headers={**bob_headers, "x-audit-approve": "yes"},
        )
        assert wrong_scope.status_code == 403
        assert events == []

        events.clear()
        guard_denied = await client.post(
            "/api/tenants/acme/orders",
            headers={**alice_headers, "x-audit-approve": "no"},
        )
        assert guard_denied.status_code == 403
        assert events == [
            "open:db-1",
            "open:audit-1",
            "guard:alice:audit-1",
            "close:audit-1",
            "close:db-1",
        ]

        events.clear()
        guard_reauth = await client.post(
            "/api/tenants/acme/orders",
            headers={**alice_headers, "x-audit-approve": "reauth"},
        )
        assert guard_reauth.status_code == 401
        assert events == [
            "open:db-2",
            "open:audit-2",
            "guard:alice:audit-2",
            "close:audit-2",
            "close:db-2",
        ]

        events.clear()
        allowed = await client.post(
            "/api/tenants/acme/orders",
            headers={**alice_headers, "x-audit-approve": "yes"},
        )
        assert allowed.status_code == 200
        assert allowed.json() == {
            "tenant": "acme",
            "user_id": "alice",
            "email": "alice@acme.example",
            "audit_session_id": "audit-3",
            "db_conn_id": "db-3",
            "guard_checked": True,
        }
        assert events == [
            "open:db-3",
            "open:audit-3",
            "guard:alice:audit-3",
            "handler:alice:audit-3",
            "close:audit-3",
            "close:db-3",
        ]

        no_step_up = await client.post("/api/account/delete", headers=alice_headers)
        assert no_step_up.status_code == 403

        wrong_purpose_res = await client.post(
            "/api/auth/step-up",
            headers=alice_headers,
            json={"purpose": "export-data"},
        )
        assert wrong_purpose_res.status_code == 200
        wrong_purpose_token = wrong_purpose_res.json()["step_up_token"]
        assert (
            await client.post(
                "/api/account/delete",
                headers={**alice_headers, "x-step-up-token": wrong_purpose_token},
            )
        ).status_code == 403

        step_up_res = await client.post(
            "/api/auth/step-up",
            headers=alice_headers,
            json={"purpose": "delete-account"},
        )
        assert step_up_res.status_code == 200
        delete_token = step_up_res.json()["step_up_token"]

        delete_ok = await client.post(
            "/api/account/delete",
            headers={**alice_headers, "x-step-up-token": delete_token},
        )
        assert delete_ok.status_code == 200
        assert delete_ok.json() == {"deleted": True, "user_id": "alice"}

        replay_delete = await client.post(
            "/api/account/delete",
            headers={**alice_headers, "x-step-up-token": delete_token},
        )
        assert replay_delete.status_code == 403


@pytest.mark.anyio
async def test_e2e_policy_driven_csrf_browser_and_hybrid_api_flows() -> None:
    """Exercise public(issue_csrf_cookie=True), SessionAuthMechanism CSRF enforcement, and header-credential exemption."""
    kv_store = MemoryStore()
    session_store = MemorySessionStore()
    binding_cfg = SessionBindingConfig(
        pepper=_BINDING_PEPPER,
        cookie_name="vtb-binding",
        secure=False,
        allow_insecure=True,
    )
    session_auth = SessionAuthMechanism(session_store, binding=binding_cfg)

    api_key_store = MemoryAPIKeyStore()
    api_key_service = APIKeyService(APIKeyConfig(store=api_key_store, pepper=_API_KEY_PEPPER))
    api_key_mech = create_api_key_mechanism(api_key_service)
    issued_key = await api_key_service.issue(subject_id="svc-orders")

    @get("/auth/csrf", auth=public(issue_csrf_cookie=True))
    async def bootstrap_csrf() -> dict[str, bool]:
        return {"csrf_bootstrapped": True}

    @post("/auth/login", auth=public())
    async def login(request: Request) -> dict[str, str]:
        record, _cookie = await session_auth.establish(request, account_id="browser-user")
        return {"session_id": record.session_id}

    @post("/orders", auth=any_of("session", "api_key"))
    async def create_order(
        ctx: TypeDependency[SecurityContext],
        principal: TypeDependency[Principal[Any] | None],
    ) -> dict[str, Any]:
        return {
            "subject": principal.subject if principal is not None else None,
            "mechanism": ctx.evidence[0].mechanism if ctx.evidence else None,
        }

    app = Vertebra(
        route_handlers=[bootstrap_csrf, login, create_order],
        plugins=[
            StoresPlugin({"sessions": kv_store}),
            SessionPlugin(ServerSideSessionConfig(secret=_SESSION_SECRET, store="sessions", secure=False)),
            SecurityPlugin(
                SecurityConfig(
                    require_default=True,
                    csrf=CsrfConfig(secret=_CSRF_SECRET, secure=False, allow_insecure=True),
                    csrf_exempt_header_credentials=True,
                    session_cookie="session",
                    binding_cookie="vtb-binding",
                    mechanisms=(session_auth, api_key_mech),
                )
            ),
        ],
    )

    async with AsyncTestClient(app) as browser_client:
        csrf_res = await browser_client.get("/auth/csrf")
        assert csrf_res.status_code == 200
        set_cookies = csrf_res.get_headers("set-cookie")
        assert any(hdr.startswith("vtb_csrf=") for hdr in set_cookies)
        csrf_token = browser_client.cookies["vtb_csrf"]

        login_res = await browser_client.post("/auth/login")
        assert login_res.status_code == 200
        assert "session" in browser_client.cookies
        assert "vtb-binding" in browser_client.cookies
        session_cookie_val = browser_client.cookies["session"]
        binding_cookie_val = browser_client.cookies["vtb-binding"]

        missing_csrf = await browser_client.post("/orders")
        assert missing_csrf.status_code == 403

        invalid_csrf = await browser_client.post("/orders", headers={"x-csrf-token": "tampered.token"})
        assert invalid_csrf.status_code == 403

        valid_browser = await browser_client.post("/orders", headers={"x-csrf-token": csrf_token})
        assert valid_browser.status_code == 200
        assert valid_browser.json() == {"subject": "browser-user", "mechanism": "session"}

        browser_client.cookies.clear()

        api_only = await browser_client.post("/orders", headers={"x-api-key": issued_key.value})
        assert api_only.status_code == 200
        assert api_only.json() == {"subject": "svc-orders", "mechanism": "api_key"}

        mixed_session_cookie = await browser_client.post(
            "/orders",
            headers={
                "x-api-key": issued_key.value,
                "cookie": f"session={session_cookie_val}",
            },
        )
        assert mixed_session_cookie.status_code == 403

        mixed_both_cookies = await browser_client.post(
            "/orders",
            headers={
                "x-api-key": issued_key.value,
                "cookie": f"session={session_cookie_val}; vtb-binding={binding_cookie_val}",
            },
        )
        assert mixed_both_cookies.status_code == 403


def test_e2e_hardened_headers_csp_nonce_inertia_and_session_rotation() -> None:
    """Exercise SecurityHeadersConfig.hardened(), CSPNonce DI, Inertia HTML nonce, and session rotate_id() in SyncTestClient."""
    kv_store = MemoryStore()
    csp = ContentSecurityPolicy(
        directives={"default-src": ("'self'",), "script-src": ("'self'",)},
        mode=CSPMode.ENFORCE,
        nonce_directives=("script-src",),
    )
    headers_cfg = SecurityHeadersConfig.hardened(csp=csp)

    @post("/seed")
    async def seed_session(session: TypeDependency[Session]) -> dict[str, str]:
        session["cart"] = "item-42"
        return {"seeded": "yes"}

    @post("/login")
    async def login_and_render(
        session: TypeDependency[Session],
        csp_nonce: CSPNonce,
    ) -> InertiaResponse:
        session["user_id"] = "alice"
        session.rotate_id()
        return inertia("Dashboard", {"user": "alice", "di_nonce": csp_nonce})

    @get("/session-state")
    async def session_state(session: TypeDependency[Session]) -> dict[str, Any]:
        return {"user_id": session.get("user_id"), "cart": session.get("cart")}

    app = Vertebra(
        route_handlers=[seed_session, login_and_render, session_state],
        plugins=[
            StoresPlugin({"sessions": kv_store}),
            SessionPlugin(ServerSideSessionConfig(secret=_SESSION_SECRET, store="sessions", secure=False)),
            InertiaPlugin(
                InertiaConfig(
                    enabled=True,
                    root_template="<!doctype html><html><head></head><body><!--inertia--></body></html>",
                )
            ),
            SecurityPlugin(SecurityConfig(headers=headers_cfg)),
        ],
    )

    with SyncTestClient(app) as client:
        seed_res = client.post("/seed")
        assert seed_res.status_code == 200
        initial_cookie = client.cookies["session"]

        login_res = client.post("/login")
        assert login_res.status_code == 200
        set_cookie_headers = login_res.get_headers("set-cookie")
        assert any(hdr.startswith("session=") for hdr in set_cookie_headers)
        rotated_cookie = client.cookies["session"]
        assert rotated_cookie != initial_cookie

        assert login_res.headers["x-content-type-options"] == "nosniff"
        assert login_res.headers["x-frame-options"] == "DENY"
        assert login_res.headers["referrer-policy"] == "no-referrer"
        assert login_res.headers["strict-transport-security"] == "max-age=63072000; includeSubDomains"

        csp_header = login_res.headers["content-security-policy"]
        script_nonce = _extract_inertia_script_nonce(login_res.text)
        props = _extract_inertia_page_props(login_res.text)
        assert props["user"] == "alice"
        assert props["di_nonce"] == script_nonce
        assert f"'nonce-{script_nonce}'" in csp_header

        second_login = client.post("/login")
        assert second_login.status_code == 200
        second_nonce = _extract_inertia_script_nonce(second_login.text)
        assert second_nonce != script_nonce
        assert f"'nonce-{second_nonce}'" in second_login.headers["content-security-policy"]
        assert _extract_inertia_page_props(second_login.text)["di_nonce"] == second_nonce

        current_state = client.get("/session-state")
        assert current_state.status_code == 200
        assert current_state.json() == {"user_id": "alice", "cart": "item-42"}

        client.cookies.clear()
        stale_state = client.get("/session-state", cookies={"session": initial_cookie})
        assert stale_state.status_code == 200
        assert stale_state.json() == {"user_id": None, "cart": None}


def test_e2e_inertia_csp_nonce_populated_without_di_and_ignores_spoofed_header() -> None:
    """Inertia routes without CSPNonce DI get matching HTML and CSP header nonces and ignore X-CSP-Nonce."""
    csp = ContentSecurityPolicy(
        directives={"default-src": ("'self'",), "script-src": ("'self'",)},
        mode=CSPMode.ENFORCE,
        nonce_directives=("script-src",),
    )
    headers_cfg = SecurityHeadersConfig.hardened(csp=csp)

    @get("/dashboard")
    def dashboard() -> InertiaResponse:
        return inertia("Dashboard", {"ready": True})

    @get("/raw-inertia", opt={"security_headers": False})
    def raw_inertia() -> InertiaResponse:
        return inertia("Raw", {"ready": True})

    app = Vertebra(
        route_handlers=[dashboard, raw_inertia],
        plugins=[
            SecurityPlugin(SecurityConfig(headers=headers_cfg)),
            InertiaPlugin(
                InertiaConfig(
                    enabled=True,
                    root_template="<!doctype html><html><head></head><body><!--inertia--></body></html>",
                )
            ),
        ],
    )

    with SyncTestClient(app) as client:
        res = client.get("/dashboard", headers={"X-CSP-Nonce": "spoofed-client-nonce"})
        assert res.status_code == 200
        csp_header = res.headers["content-security-policy"]
        script_nonce = _extract_inertia_script_nonce(res.text)
        assert script_nonce != "spoofed-client-nonce"
        assert "spoofed-client-nonce" not in res.text
        assert f"'nonce-{script_nonce}'" in csp_header

        raw_res = client.get("/raw-inertia", headers={"X-CSP-Nonce": "spoofed-client-nonce"})
        assert raw_res.status_code == 200
        assert "spoofed-client-nonce" not in raw_res.text


@pytest.mark.anyio
async def test_e2e_local_auth_mfa_jwt_revocation_outage_and_api_key_restrictions() -> None:
    """Exercise register, email verification, local login, TOTP MFA, JWTAuthGuard revocation/503 outage, and scoped API keys."""
    account_store = MemoryAccountStore()
    hasher = ScryptPasswordHasher(n=1024, r=8, p=1)
    purpose_codec = PurposeTokenCodec(_PURPOSE_PEPPER)
    registration_service = RegistrationService(
        account_store,
        hasher,
        purpose_codec,
        mode=RegistrationMode.OPEN,
        require_verification=True,
    )
    verification_service = VerificationTokenService(account_store, account_store, purpose_codec)

    key_ring = KeyRing(_JWT_SECRET_BYTES)
    token_issuer = LocalAccessTokenIssuer(key_ring, issuer=_ISSUER, audience=_AUDIENCE)
    revocation_store = _ToggleableRevocationStore(MemoryAccessTokenRevocationStore())
    local_auth = LocalAuthService(
        LocalAuthConfig(issuer=_ISSUER, audience=_AUDIENCE),
        accounts=account_store,
        credentials=account_store,
        hasher=hasher,
        token_issuer=token_issuer,
        revocation_store=revocation_store,
        registration=registration_service,
        verification=verification_service,
    )

    protector = AESGCMSecretProtector(SecretProtectorKey(key_version="v1", key=_AES_KEY_V1))
    mfa_service = MFAService(MemoryMFAStore(), protector)
    mfa_login_service = MFALoginService(MemoryMFALoginChallengeStore(), mfa_service, pepper=_MFA_PEPPER)

    api_key_service = APIKeyService(APIKeyConfig(store=MemoryAPIKeyStore(), pepper=_API_KEY_PEPPER))
    api_key_mech = create_api_key_mechanism(api_key_service)
    jwt_guard = JWTAuthGuard(
        _JWT_SECRET_BYTES,
        issuer=_ISSUER,
        audience=_AUDIENCE,
        revocation=revocation_store,
    )

    async def resolve_authz(_principal: Principal[Any]) -> AuthorizationSnapshot:
        return AuthorizationSnapshot(scopes=frozenset({"orders:read", "orders:write", "billing:admin"}))

    @get("/orders", auth=any_of("bearer", "api_key"), guards=[requires_scope("orders:read")])
    async def list_orders(
        principal: TypeDependency[Principal[Any] | None],
        authz: TypeDependency[AuthorizationSnapshot],
    ) -> dict[str, Any]:
        return {
            "subject": principal.subject if principal is not None else None,
            "scopes": sorted(authz.scopes),
        }

    @post("/orders", auth=any_of("bearer", "api_key"), guards=[requires_scope("orders:write")])
    async def create_order(principal: TypeDependency[Principal[Any] | None]) -> dict[str, Any]:
        return {"created": True, "subject": principal.subject if principal is not None else None}

    app = Vertebra(
        route_handlers=[list_orders, create_order],
        plugins=[
            SecurityPlugin(
                SecurityConfig(
                    require_default=True,
                    mechanisms=(api_key_mech,),
                    revocation_store=revocation_store,
                    authorization_resolver=resolve_authz,
                ),
                jwt_auth=jwt_guard,
            )
        ],
    )

    password = "correct-horse-battery-staple-99"
    reg_outcome = await local_auth.register("Alice@Example.com", password, display_name="Alice")
    assert isinstance(reg_outcome, LifecycleAccepted)
    assert len(account_store.outbox) == 1
    verify_token = account_store.outbox[0].token

    unverified_login = await local_auth.authenticate_password("alice@example.com", password)
    assert isinstance(unverified_login, InvalidCredentials)

    verify_outcome = await verification_service.confirm(verify_token)
    assert isinstance(verify_outcome, VerificationOutcome)
    assert verify_outcome.status is VerificationStatus.CONSUMED

    auth_result = await local_auth.authenticate_password("alice@example.com", password)
    assert isinstance(auth_result, tuple)
    account, _pwd_evidence = auth_result

    now = datetime.now(UTC)
    enroll_time = now - timedelta(seconds=60)
    provisioning = await mfa_service.enroll_totp(account.account_id, account_name="alice@example.com", now=enroll_time)
    assert isinstance(provisioning, TOTPProvisioningGrant)
    parsed_uri = urlsplit(provisioning.provisioning_uri)
    totp_secret = parse_qs(parsed_uri.query)["secret"][0]
    enroll_code = totp_code(totp_secret, for_time=enroll_time)
    confirmed_method = await mfa_service.confirm_totp_enrollment(
        account.account_id,
        provisioning.enrollment_id,
        enroll_code,
        now=enroll_time,
    )
    assert isinstance(confirmed_method, TOTPMethod)

    challenge = await mfa_login_service.create_challenge(account, now=now)
    assert isinstance(challenge, MFARequired)
    login_code = totp_code(totp_secret, for_time=now)
    mfa_evidence = await mfa_login_service.complete_challenge(
        challenge.challenge,
        account_id=account.account_id,
        security_epoch=account.security_epoch,
        method="totp",
        code=login_code,
        now=now,
    )
    assert isinstance(mfa_evidence, AuthenticationEvidence)
    assert AssuranceTrait.USER_VERIFIED in mfa_evidence.traits

    issued_token = await token_issuer.issue(
        account,
        scopes=frozenset({"orders:read", "orders:write"}),
        evidence=mfa_evidence,
        now=now,
    )
    assert isinstance(issued_token, LocalAccessToken)
    bearer_headers = {"authorization": f"Bearer {issued_token.access_token}"}

    restricted_key = await api_key_service.issue(
        subject_id=account.account_id,
        restrictions=CredentialRestrictions(scopes=frozenset({"orders:read"})),
    )

    async with AsyncTestClient(app) as client:
        read_res = await client.get("/orders", headers=bearer_headers)
        assert read_res.status_code == 200
        assert read_res.json() == {
            "subject": account.account_id,
            "scopes": ["billing:admin", "orders:read", "orders:write"],
        }

        write_res = await client.post("/orders", headers=bearer_headers)
        assert write_res.status_code == 200
        assert write_res.json() == {"created": True, "subject": account.account_id}

        await local_auth.logout(
            account_id=account.account_id,
            access_token_jti=issued_token.jti,
            access_token_expires_at=issued_token.expires_at,
        )
        revoked_res = await client.get("/orders", headers=bearer_headers)
        assert revoked_res.status_code == 401

        fresh_token = await token_issuer.issue(
            account,
            scopes=frozenset({"orders:read", "orders:write"}),
            evidence=mfa_evidence,
            now=now,
        )
        assert isinstance(fresh_token, LocalAccessToken)
        fresh_headers = {"authorization": f"Bearer {fresh_token.access_token}"}
        assert (await client.get("/orders", headers=fresh_headers)).status_code == 200

        revocation_store.outage = True
        outage_res = await client.get("/orders", headers=fresh_headers)
        assert outage_res.status_code == 503
        assert outage_res.headers.get("retry-after") == "30"
        revocation_store.outage = False

        api_read = await client.get("/orders", headers={"x-api-key": restricted_key.value})
        assert api_read.status_code == 200
        assert api_read.json() == {
            "subject": account.account_id,
            "scopes": ["orders:read"],
        }

        api_write_denied = await client.post("/orders", headers={"x-api-key": restricted_key.value})
        assert api_write_denied.status_code == 403


@pytest.mark.anyio
async def test_e2e_oauth_account_linking_final_method_and_websocket_connect_tokens_native_origin() -> None:
    """Exercise OAuth linking with AESGCMSecretProtector, FINAL_METHOD unlink guard, and native-origin WS connect tokens."""
    protector = AESGCMSecretProtector(SecretProtectorKey(key_version="v1", key=_AES_KEY_V1))
    oauth_store = MemoryOAuthAccountStore(login_method_counts={"acc-multi": 1})
    epoch_store = MemorySecurityEpochStore({"acc-oauth-only": 0, "acc-multi": 0})
    oauth_service = OAuthAccountService(
        oauth_store,
        protector=protector,
        epoch_store=epoch_store,
    )

    github_identity = OAuthIdentity(
        issuer="https://github.com",
        subject="gh-user-77",
        email="alice@example.com",
        email_verified=True,
        display_name="Alice",
    )
    provider_tokens = ProviderTokenSet(
        access_token="gho_secret_access_token_value",
        refresh_token="ghr_secret_refresh_token_value",
        scope="read:user repo",
    )
    link_proof = OAuthLinkProof(account_id="acc-oauth-only", purpose="oauth-link", security_epoch=0)
    linked = await oauth_service.link(
        "acc-oauth-only",
        "github",
        github_identity,
        proof=link_proof,
        tokens=provider_tokens,
    )
    assert linked.account_id == "acc-oauth-only"
    assert linked.provider == "github"

    stored_vault = await oauth_store.get_tokens("acc-oauth-only", "github", "gh-user-77")
    assert stored_vault is not None
    assert stored_vault.protected.key_version == "v1"
    assert b"gho_secret_access_token_value" not in stored_vault.protected.ciphertext

    decrypted = await oauth_service.get_tokens("acc-oauth-only", "github", "gh-user-77")
    assert decrypted == provider_tokens

    unlink_proof = OAuthLinkProof(account_id="acc-oauth-only", purpose="oauth-unlink", security_epoch=0)
    blocked_unlink = await oauth_service.unlink(
        "acc-oauth-only",
        "github",
        "gh-user-77",
        proof=unlink_proof,
        require_remaining=True,
    )
    assert blocked_unlink.status is UnlinkStatus.FINAL_METHOD
    assert await oauth_service.resolve_provider_account("acc-oauth-only", "github", "gh-user-77") is not None

    second_identity = OAuthIdentity(issuer="https://github.com", subject="gh-user-88")
    await oauth_service.link(
        "acc-multi",
        "github",
        second_identity,
        proof=OAuthLinkProof(account_id="acc-multi", purpose="oauth-link", security_epoch=0),
    )
    allowed_unlink = await oauth_service.unlink(
        "acc-multi",
        "github",
        "gh-user-88",
        proof=OAuthLinkProof(account_id="acc-multi", purpose="oauth-unlink", security_epoch=0),
        require_remaining=True,
    )
    assert allowed_unlink.status is UnlinkStatus.UNLINKED

    origin_policy = WebViewOriginPolicy(
        browser_origins=("https://app.example.com",),
        allowed_native_origins=("myapp://app",),
    )
    assert "myapp://app" in origin_policy.origins
    assert "myapp://app" in origin_policy.cors().allow_origins

    ws_store = MemoryWebSocketConnectTokenStore()
    ws_config = WebSocketSecurityConfig(
        allowed_origins=origin_policy.browser_origins,
        allowed_native_origins=origin_policy.allowed_native_origins,
        connect_token_store=ws_store,
        current_security_epoch=epoch_store.current_epoch,
    )
    ws_issuer = WebSocketConnectTokenIssuer(ws_config)
    token_issuer = LocalAccessTokenIssuer(KeyRing(_JWT_SECRET_BYTES), issuer=_ISSUER, audience=_AUDIENCE)
    jwt_guard = JWTAuthGuard(_JWT_SECRET_BYTES, issuer=_ISSUER, audience=_AUDIENCE)

    @post("/ws/connect-token")
    async def mint_ws_token(principal: TypeDependency[Principal[Any] | None]) -> dict[str, str]:
        assert principal is not None
        current_epoch = await epoch_store.current_epoch(principal.subject)
        issued = await ws_issuer.issue(
            "live.feed",
            principal=principal,
            origin="myapp://app",
            security_epoch=current_epoch,
        )
        return {"connect_token": issued.token}

    @get("/ws/handshake", auth=public())
    async def simulate_ws_handshake(request: Request) -> dict[str, Any]:
        result = await extract_websocket_handshake(
            request.headers.items(),
            request.raw_query,
            ws_config,
            route_name="live.feed",
        )
        return {
            "authorized": result.authorized,
            "close_code": result.close_code,
            "subject_id": result.authorization.subject_id if result.authorization is not None else None,
            "origin": result.authorization.origin if result.authorization is not None else None,
        }

    app = Vertebra(
        route_handlers=[mint_ws_token, simulate_ws_handshake],
        plugins=[
            SecurityPlugin(
                SecurityConfig(require_default=True),
                jwt_auth=jwt_guard,
            )
        ],
    )

    accounts = MemoryAccountStore()
    oauth_user = accounts.add_account(
        identifier="oauth-only@example.com",
        password_hash="$scrypt$dummy",
        account_id="acc-oauth-only",
    )
    bearer_tok = await token_issuer.issue(oauth_user)
    assert isinstance(bearer_tok, LocalAccessToken)
    bearer_headers = {"authorization": f"Bearer {bearer_tok.access_token}"}

    async with AsyncTestClient(app) as client:
        mint_res = await client.post("/ws/connect-token", headers=bearer_headers)
        assert mint_res.status_code == 200
        connect_token = mint_res.json()["connect_token"]
        assert connect_token.startswith("wsct.")

        first_handshake = await client.get(
            "/ws/handshake",
            params={"connect_token": connect_token},
            headers={"origin": "myapp://app"},
        )
        assert first_handshake.status_code == 200
        assert first_handshake.json() == {
            "authorized": True,
            "close_code": None,
            "subject_id": "acc-oauth-only",
            "origin": "myapp://app",
        }

        replay_handshake = await client.get(
            "/ws/handshake",
            params={"connect_token": connect_token},
            headers={"origin": "myapp://app"},
        )
        assert replay_handshake.status_code == 200
        assert replay_handshake.json()["authorized"] is False
        assert replay_handshake.json()["close_code"] == 4401

        reusable_query_token = await client.get(
            "/ws/handshake",
            params={"access_token": bearer_tok.access_token},
            headers={"origin": "myapp://app"},
        )
        assert reusable_query_token.status_code == 200
        assert reusable_query_token.json()["authorized"] is False
        assert reusable_query_token.json()["close_code"] == 4401

        second_mint = await client.post("/ws/connect-token", headers=bearer_headers)
        assert second_mint.status_code == 200
        untrusted_origin = await client.get(
            "/ws/handshake",
            params={"connect_token": second_mint.json()["connect_token"]},
            headers={"origin": "https://evil.example"},
        )
        assert untrusted_origin.status_code == 200
        assert untrusted_origin.json()["authorized"] is False
        assert untrusted_origin.json()["close_code"] == 4403

    async def _auth_realtime(_headers: Any) -> RealtimeSession:
        return RealtimeSession(
            principal=Principal(subject="acc-oauth-only"),
            expires_at=datetime.now(UTC).timestamp() + 300.0,
            security_epoch=0,
        )

    async def _resolve_room(_ctx: SecurityContext, topic: str) -> LiveStateRoom:
        return LiveStateRoom(topic, LiveState(ready=True))

    mount = LiveStateTicketMount(
        audience=_AUDIENCE,
        origins=origin_policy,
        authenticate=_auth_realtime,
        resolve_room=_resolve_room,
        ws_security_config=ws_config,
    )
    sent: list[dict[str, Any]] = []
    body_payload = json.dumps({"topic": "feed:1"}).encode("utf-8")
    body_sent = False

    async def _receive() -> dict[str, Any]:
        nonlocal body_sent
        if body_sent:
            return {"type": "http.request", "body": b"", "more_body": False}
        body_sent = True
        return {"type": "http.request", "body": body_payload, "more_body": False}

    async def _send(message: MutableMapping[str, Any]) -> None:
        sent.append(dict(message))

    await mount(
        {
            "type": "http",
            "method": "POST",
            "scheme": "https",
            "path": "/ticket",
            "root_path": "",
            "headers": [
                (b"origin", b"myapp://app"),
                (b"authorization", f"Bearer {bearer_tok.access_token}".encode("ascii")),
                (b"content-type", b"application/json"),
            ],
        },
        _receive,
        _send,
    )
    assert sent[0]["status"] == 200
    assert "ticket" in json.loads(sent[1]["body"])


@pytest.mark.anyio
async def test_e2e_dual_cookie_bearer_jwt_csrf_refresh_replay_and_cli_routes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise dual cookie and Bearer JWT auth, CSRF separation, refresh replay containment, and vtb security routes."""
    token_issuer = LocalAccessTokenIssuer(KeyRing(_JWT_SECRET_BYTES), issuer=_ISSUER, audience=_AUDIENCE)
    refresh_store = MemoryRefreshTokenStore()
    epoch_store = MemorySecurityEpochStore()
    revocation_store = MemoryAccessTokenRevocationStore()
    refresh_service = RefreshTokenService(refresh_store, epoch_store=epoch_store)
    token_cookies = TokenCookieConfig(
        access_cookie_name="vtb_access",
        refresh_cookie_name="vtb_refresh",
        secure=False,
        allow_insecure=True,
    )
    token_pair_service = TokenPairService(
        token_issuer,
        refresh_service,
        cookie_config=token_cookies,
        revocation_store=revocation_store,
    )
    jwt_guard = JWTAuthGuard(_JWT_SECRET_BYTES, issuer=_ISSUER, audience=_AUDIENCE)
    csrf_cfg = CsrfConfig(secret=_CSRF_SECRET, secure=False, allow_insecure=True)

    @get("/auth/csrf", auth=public(issue_csrf_cookie=True))
    async def bootstrap_csrf() -> dict[str, bool]:
        return {"csrf_bootstrapped": True}

    @post("/auth/login", auth=public())
    async def login(request: Request) -> TokenPair:
        principal = Principal(subject="dual-auth-user", scopes=frozenset({"orders:write"}))
        issued = await token_pair_service.issue_pair(
            principal,
            request=request,
            set_cookies=True,
        )
        assert isinstance(issued, TokenPair)
        return issued

    @post("/auth/refresh", auth=public(), opt={"csrf_required": True})
    async def refresh(request: Request) -> TokenPair | Response:
        body_token: str | None = None
        raw_body = request.body
        if raw_body:
            parsed = decode_json(raw_body, type=_RefreshRequestBody)
            body_token = parsed.refresh_token
        raw_refresh = token_pair_service.extract_refresh_token(request, body_token=body_token)
        assert raw_refresh is not None
        result = await token_pair_service.refresh_pair(
            raw_refresh,
            request=request,
            set_cookies=True,
        )
        if isinstance(result, TokenPair):
            return result
        assert isinstance(result, RefreshRotationResult)
        return Response(
            status=401,
            body=encode_json_bytes(
                {
                    "outcome": result.outcome.value,
                    "family_revoked": result.family_revoked,
                    "epoch_bumped": result.epoch_bumped,
                }
            ),
            headers={"content-type": "application/json"},
        )

    @post("/auth/logout", auth=required())
    async def logout(
        request: Request,
        principal: TypeDependency[Principal[Any] | None],
    ) -> dict[str, Any]:
        assert principal is not None
        jti = principal.claims.get("jti")
        revoked_count = await token_pair_service.logout(
            subject=principal.subject,
            access_jti=str(jti) if jti else None,
            request=request,
            clear_cookies=True,
        )
        return {"logged_out": True, "revoked_count": revoked_count}

    @get("/api/me", auth=required())
    async def get_me(
        ctx: TypeDependency[SecurityContext],
        principal: TypeDependency[Principal[Any] | None],
    ) -> dict[str, Any]:
        assert principal is not None
        return {
            "subject": principal.subject,
            "mechanism": ctx.evidence[0].mechanism if ctx.evidence else None,
        }

    @post("/api/orders", auth=required())
    async def create_order(
        ctx: TypeDependency[SecurityContext],
        principal: TypeDependency[Principal[Any] | None],
    ) -> dict[str, Any]:
        assert principal is not None
        return {
            "created": True,
            "subject": principal.subject,
            "mechanism": ctx.evidence[0].mechanism if ctx.evidence else None,
        }

    app = Vertebra(
        route_handlers=[bootstrap_csrf, login, refresh, logout, get_me, create_order],
        plugins=[
            SecurityPlugin(
                SecurityConfig(
                    csrf=csrf_cfg,
                    csrf_exempt_header_credentials=True,
                    token_cookies=token_cookies,
                    revocation_store=revocation_store,
                    epoch_store=epoch_store,
                    require_default=True,
                ),
                jwt_auth=jwt_guard,
            )
        ],
    )

    async with AsyncTestClient(app) as browser_client, AsyncTestClient(app) as api_client:
        csrf_res = await browser_client.get("/auth/csrf")
        assert csrf_res.status_code == 200
        csrf_token = browser_client.cookies["vtb_csrf"]

        login_res = await browser_client.post("/auth/login")
        assert login_res.status_code == 200
        login_payload = login_res.json()
        initial_access = login_payload["access_token"]
        initial_refresh = login_payload["refresh_token"]
        family_id = login_payload["family_id"]
        assert initial_access
        assert initial_refresh
        assert family_id
        assert login_payload["token_type"] == "Bearer"

        login_set_cookies = login_res.get_headers("set-cookie")
        access_cookie_headers = [hdr for hdr in login_set_cookies if hdr.startswith("vtb_access=")]
        refresh_cookie_headers = [hdr for hdr in login_set_cookies if hdr.startswith("vtb_refresh=")]
        assert len(access_cookie_headers) == 1
        assert len(refresh_cookie_headers) == 1
        assert "HttpOnly" in access_cookie_headers[0]
        assert "HttpOnly" in refresh_cookie_headers[0]
        assert browser_client.cookies["vtb_access"] == initial_access
        assert browser_client.cookies["vtb_refresh"] == initial_refresh

        me_res = await browser_client.get("/api/me")
        assert me_res.status_code == 200
        assert me_res.json() == {"subject": "dual-auth-user", "mechanism": "jwt_cookie"}

        order_no_csrf = await browser_client.post("/api/orders")
        assert order_no_csrf.status_code == 403

        order_with_csrf = await browser_client.post("/api/orders", headers={"x-csrf-token": csrf_token})
        assert order_with_csrf.status_code == 200
        assert order_with_csrf.json() == {
            "created": True,
            "subject": "dual-auth-user",
            "mechanism": "jwt_cookie",
        }

        api_order = await api_client.post(
            "/api/orders",
            headers={"authorization": f"Bearer {initial_access}"},
        )
        assert api_order.status_code == 200
        assert api_order.json() == {
            "created": True,
            "subject": "dual-auth-user",
            "mechanism": "bearer",
        }

        refresh_no_csrf = await browser_client.post("/auth/refresh")
        assert refresh_no_csrf.status_code == 403

        logout_no_csrf = await browser_client.post("/auth/logout")
        assert logout_no_csrf.status_code == 403

        rotated_res = await browser_client.post("/auth/refresh", headers={"x-csrf-token": csrf_token})
        assert rotated_res.status_code == 200
        rotated_payload = rotated_res.json()
        rotated_access = rotated_payload["access_token"]
        rotated_refresh = rotated_payload["refresh_token"]
        assert rotated_access != initial_access
        assert rotated_refresh != initial_refresh
        assert rotated_payload["family_id"] == family_id
        assert browser_client.cookies["vtb_access"] == rotated_access
        assert browser_client.cookies["vtb_refresh"] == rotated_refresh

        replay_res = await browser_client.post(
            "/auth/refresh",
            headers={"x-csrf-token": csrf_token},
            json={"refresh_token": initial_refresh},
        )
        assert replay_res.status_code == 401
        assert replay_res.json() == {
            "outcome": RefreshRotationOutcome.REPLAY_DETECTED.value,
            "family_revoked": True,
            "epoch_bumped": True,
        }
        assert await epoch_store.current_epoch("dual-auth-user") == 1
        assert await refresh_store.is_family_revoked(family_id) is True

        replay_set_cookies = replay_res.get_headers("set-cookie")
        cleared_access = [hdr for hdr in replay_set_cookies if hdr.startswith("vtb_access=")]
        cleared_refresh = [hdr for hdr in replay_set_cookies if hdr.startswith("vtb_refresh=")]
        assert len(cleared_access) == 1
        assert len(cleared_refresh) == 1
        assert "Max-Age=0" in cleared_access[0]
        assert "Max-Age=0" in cleared_refresh[0]

        assert (
            await api_client.get("/api/me", headers={"authorization": f"Bearer {initial_access}"})
        ).status_code == 401
        assert (
            await api_client.get("/api/me", headers={"authorization": f"Bearer {rotated_access}"})
        ).status_code == 401
        assert (await api_client.get("/api/me", headers={"cookie": f"vtb_access={initial_access}"})).status_code == 401
        assert (await api_client.get("/api/me", headers={"cookie": f"vtb_access={rotated_access}"})).status_code == 401

        child_no_csrf = await api_client.post(
            "/auth/refresh",
            json={"refresh_token": rotated_refresh},
        )
        assert child_no_csrf.status_code == 403

        child_res = await browser_client.post(
            "/auth/refresh",
            headers={"x-csrf-token": csrf_token},
            json={"refresh_token": rotated_refresh},
        )
        assert child_res.status_code == 401
        assert child_res.json() == {
            "outcome": RefreshRotationOutcome.REVOKED.value,
            "family_revoked": True,
            "epoch_bumped": False,
        }

        fresh_login_res = await browser_client.post("/auth/login")
        assert fresh_login_res.status_code == 200
        fresh_access = fresh_login_res.json()["access_token"]
        assert (await api_client.get("/api/me", headers={"authorization": f"Bearer {fresh_access}"})).status_code == 200

        logout_with_csrf = await browser_client.post("/auth/logout", headers={"x-csrf-token": csrf_token})
        assert logout_with_csrf.status_code == 200
        assert logout_with_csrf.json()["logged_out"] is True
        logout_cookies = logout_with_csrf.get_headers("set-cookie")
        assert any(hdr.startswith("vtb_access=") and "Max-Age=0" in hdr for hdr in logout_cookies)
        assert any(hdr.startswith("vtb_refresh=") and "Max-Age=0" in hdr for hdr in logout_cookies)
        assert (await api_client.get("/api/me", headers={"authorization": f"Bearer {fresh_access}"})).status_code == 401

        api_login_res = await api_client.post("/auth/login")
        assert api_login_res.status_code == 200
        api_access = api_login_res.json()["access_token"]
        api_client.cookies.clear()
        api_logout = await api_client.post(
            "/auth/logout",
            headers={"authorization": f"Bearer {api_access}"},
        )
        assert api_logout.status_code == 200
        assert (await api_client.get("/api/me", headers={"authorization": f"Bearer {api_access}"})).status_code == 401

    mod = types.ModuleType("_vtb_dual_auth_e2e_app")
    mod.__dict__["app"] = app
    monkeypatch.setitem(sys.modules, "_vtb_dual_auth_e2e_app", mod)

    runner = CliRunner()
    table_result = runner.invoke(cli, ["security", "routes", "--app", "_vtb_dual_auth_e2e_app:app"])
    assert table_result.exit_code == 0, table_result.output
    for heading in ("Path", "Method", "Policy", "Auth", "Modes", "CSRF", "Guards"):
        assert heading in table_result.output
    assert "bearer (header), jwt_cookie (cookie)" in table_result.output

    json_result = runner.invoke(cli, ["security", "routes", "--app", "_vtb_dual_auth_e2e_app:app", "--json"])
    assert json_result.exit_code == 0, json_result.output
    payload = json.loads(json_result.output)
    by_path = {entry["path"]: entry for entry in payload["routes"]}
    assert by_path["/api/me"]["auth_modes"] == ["bearer", "jwt_cookie"]
    assert by_path["/api/me"]["transports"] == ["header", "cookie"]
    assert by_path["/api/orders"]["auth_modes"] == ["bearer", "jwt_cookie"]
    assert by_path["/api/orders"]["transports"] == ["header", "cookie"]
    assert by_path["/auth/csrf"]["auth_modes"] == []
    assert by_path["/auth/csrf"]["transports"] == []
    assert by_path["/auth/login"]["auth_modes"] == []
    assert by_path["/auth/login"]["transports"] == []
    assert by_path["/auth/refresh"]["auth_modes"] == []
    assert by_path["/auth/refresh"]["transports"] == []
    assert by_path["/auth/refresh"]["csrf"] == "required"
    assert by_path["/auth/logout"]["csrf"] == "required (header-exempt)"


def _is_cleared_cookie(headers: list[str], name: str) -> bool:
    """Return True when ``headers`` carry exactly one expired ``Set-Cookie`` for ``name``."""
    matching = [hdr for hdr in headers if hdr.startswith(f"{name}=")]
    return len(matching) == 1 and matching[0].startswith(f"{name}=;") and "Max-Age=0" in matching[0]


@pytest.mark.anyio
async def test_e2e_builtin_token_endpoints_browser_native_logout_and_cli(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Built-in refresh and logout endpoints serve cookie and Bearer clients, scope logout, and report in the CLI."""
    token_id_outage = {"active": False}

    def token_ids() -> str:
        if token_id_outage["active"]:
            msg = "token id generator offline"
            raise RuntimeError(msg)
        return uuid.uuid4().hex

    token_issuer = LocalAccessTokenIssuer(
        KeyRing(_JWT_SECRET_BYTES),
        issuer=_ISSUER,
        audience=_AUDIENCE,
        token_ids=token_ids,
    )
    refresh_store = MemoryRefreshTokenStore()
    epoch_store = MemorySecurityEpochStore()
    revocation_store = MemoryAccessTokenRevocationStore()
    token_cookies = TokenCookieConfig(
        access_cookie_name="vtb_access",
        refresh_cookie_name="vtb_refresh",
        secure=False,
        allow_insecure=True,
    )
    token_pair_service = TokenPairService(
        token_issuer,
        RefreshTokenService(refresh_store, epoch_store=epoch_store),
        cookie_config=token_cookies,
        revocation_store=revocation_store,
    )

    @get("/auth/csrf", auth=public(issue_csrf_cookie=True))
    async def bootstrap_csrf() -> dict[str, bool]:
        return {"csrf_bootstrapped": True}

    @post("/auth/login", auth=public())
    async def login(request: Request) -> TokenPair | CookieTokenResponse:
        subject = request.headers.get("x-subject") or "anonymous-user"
        delivery = TokenDelivery.BEARER if request.headers.get("x-client") == "native" else TokenDelivery.COOKIE
        issued = await token_pair_service.issue_pair(Principal(subject=subject))
        assert isinstance(issued, TokenPair)
        return token_pair_service.deliver(issued, delivery, request=request)

    @get("/api/me", auth=required())
    async def get_me(principal: TypeDependency[Principal[Any] | None]) -> dict[str, str]:
        assert principal is not None
        return {"subject": principal.subject}

    app = Vertebra(
        route_handlers=[bootstrap_csrf, login, get_me],
        plugins=[
            SecurityPlugin(
                SecurityConfig(
                    csrf=CsrfConfig(secret=_CSRF_SECRET, secure=False, allow_insecure=True),
                    token_cookies=token_cookies,
                    revocation_store=revocation_store,
                    epoch_store=epoch_store,
                    require_default=True,
                ),
                jwt_auth=JWTAuthGuard(_JWT_SECRET_BYTES, issuer=_ISSUER, audience=_AUDIENCE),
                token_pairs=token_pair_service,
                token_routes=TokenRouteConfig(),
            )
        ],
    )

    async with (
        AsyncTestClient(app) as browser,
        AsyncTestClient(app) as native,
        AsyncTestClient(app) as api,
    ):
        await browser.get("/auth/csrf")
        csrf_headers = {"x-csrf-token": browser.cookies["vtb_csrf"]}

        login_res = await browser.post("/auth/login", headers={"x-subject": "multi-device-user"})
        assert login_res.status_code == 200
        login_body = login_res.json()
        assert "access_token" not in login_body
        assert "refresh_token" not in login_body
        assert login_body["delivery"] == "cookie"
        first_access = browser.cookies["vtb_access"]
        first_refresh = browser.cookies["vtb_refresh"]
        assert first_access not in login_res.text
        assert first_refresh not in login_res.text

        assert (await browser.post("/auth/refresh")).status_code == 403

        rotated_res = await browser.post("/auth/refresh", headers=csrf_headers)
        assert rotated_res.status_code == 200
        rotated_body = rotated_res.json()
        assert rotated_body["delivery"] == "cookie"
        assert "access_token" not in rotated_body
        assert "refresh_token" not in rotated_body
        assert rotated_res.headers["cache-control"] == "no-store"
        assert rotated_res.headers["pragma"] == "no-cache"
        browser_access = browser.cookies["vtb_access"]
        browser_refresh = browser.cookies["vtb_refresh"]
        assert browser_access != first_access
        assert browser_refresh != first_refresh
        assert browser_access not in rotated_res.text
        assert browser_refresh not in rotated_res.text

        unknown_res = await browser.post(
            "/auth/refresh",
            headers=csrf_headers,
            json={"refresh_token": "vtb_rt_unknown-token-placeholder"},
        )
        assert unknown_res.status_code == 401
        assert unknown_res.json() == {"error": "invalid_grant", "outcome": "invalid"}
        assert unknown_res.get_headers("set-cookie") == []

        native_login = await native.post(
            "/auth/login", headers={"x-subject": "multi-device-user", "x-client": "native"}
        )
        assert native_login.status_code == 200
        assert native_login.get_headers("set-cookie") == []
        native_refresh_res = await native.post(
            "/auth/refresh",
            json={"refresh_token": native_login.json()["refresh_token"]},
        )
        assert native_refresh_res.status_code == 200
        assert native_refresh_res.get_headers("set-cookie") == []
        assert native_refresh_res.headers["cache-control"] == "no-store"
        native_pair = native_refresh_res.json()
        assert native_pair["token_type"] == "Bearer"
        assert native_pair["access_token"]
        assert native_pair["refresh_token"]

        missing_res = await native.post("/auth/refresh")
        assert missing_res.status_code == 400
        assert missing_res.json() == {"error": "invalid_request", "outcome": None}
        malformed_res = await native.post(
            "/auth/refresh",
            content=b"{not json",
            headers={"content-type": "application/json"},
        )
        assert malformed_res.status_code == 400
        assert malformed_res.headers["cache-control"] == "no-store"

        assert (await browser.post("/auth/logout")).status_code == 403
        logout_res = await browser.post("/auth/logout", headers=csrf_headers)
        assert logout_res.status_code == 204
        assert logout_res.headers["cache-control"] == "no-store"
        assert _is_cleared_cookie(logout_res.get_headers("set-cookie"), "vtb_access")
        assert _is_cleared_cookie(logout_res.get_headers("set-cookie"), "vtb_refresh")
        assert (await api.get("/api/me", headers={"authorization": f"Bearer {browser_access}"})).status_code == 401
        assert (await api.post("/auth/refresh", json={"refresh_token": browser_refresh})).status_code == 401

        native_me = await api.get("/api/me", headers={"authorization": f"Bearer {native_pair['access_token']}"})
        assert native_me.status_code == 200
        native_second = await native.post("/auth/refresh", json={"refresh_token": native_pair["refresh_token"]})
        assert native_second.status_code == 200

        forged_logout = await native.post("/auth/logout", headers={"authorization": "Bearer forged.token.value"})
        assert forged_logout.status_code == 204
        assert (await native.post("/auth/logout")).status_code == 204

        await browser.post("/auth/login", headers={"x-subject": "replay-user"})
        replay_source = browser.cookies["vtb_refresh"]
        assert (await browser.post("/auth/refresh", headers=csrf_headers)).status_code == 200
        replay_res = await browser.post(
            "/auth/refresh",
            headers=csrf_headers,
            json={"refresh_token": replay_source},
        )
        assert replay_res.status_code == 401
        assert replay_res.json() == {"error": "invalid_grant", "outcome": "replay_detected"}
        assert _is_cleared_cookie(replay_res.get_headers("set-cookie"), "vtb_access")
        assert _is_cleared_cookie(replay_res.get_headers("set-cookie"), "vtb_refresh")

        await browser.post("/auth/login", headers={"x-subject": "issuer-outage-user"})
        token_id_outage["active"] = True
        outage_res = await browser.post("/auth/refresh", headers=csrf_headers)
        token_id_outage["active"] = False
        assert outage_res.status_code == 503
        assert outage_res.json() == {"error": "temporarily_unavailable", "outcome": None}
        assert _is_cleared_cookie(outage_res.get_headers("set-cookie"), "vtb_access")
        assert _is_cleared_cookie(outage_res.get_headers("set-cookie"), "vtb_refresh")

    limiter = FixedWindowOperationRateLimiter(
        policies={REFRESH_ROTATE: RateLimitPolicy(limit=1, window=timedelta(minutes=5))},
    )
    limited_service = TokenPairService(
        LocalAccessTokenIssuer(KeyRing(_JWT_SECRET_BYTES), issuer=_ISSUER, audience=_AUDIENCE),
        RefreshTokenService(
            MemoryRefreshTokenStore(),
            rate_limits=OperationRateLimitGuard(limiter, pepper=_API_KEY_PEPPER),
        ),
    )
    limited_app = Vertebra(
        plugins=[
            SecurityPlugin(
                jwt_auth=JWTAuthGuard(_JWT_SECRET_BYTES, issuer=_ISSUER, audience=_AUDIENCE),
                token_pairs=limited_service,
                token_routes=TokenRouteConfig(),
            )
        ],
    )
    limited_pair = await limited_service.issue_pair(Principal(subject="rate-limited-user"))
    assert isinstance(limited_pair, TokenPair)
    async with AsyncTestClient(limited_app) as limited_client:
        first_limited = await limited_client.post("/auth/refresh", json={"refresh_token": limited_pair.refresh_token})
        assert first_limited.status_code == 200
        second_limited = await limited_client.post(
            "/auth/refresh",
            json={"refresh_token": first_limited.json()["refresh_token"]},
        )
        assert second_limited.status_code == 429
        assert second_limited.json() == {"error": "rate_limited", "outcome": "rate_limited"}
        assert int(second_limited.headers["retry-after"]) >= 1

    mod = types.ModuleType("_vtb_builtin_token_routes_app")
    mod.__dict__["app"] = app
    monkeypatch.setitem(sys.modules, "_vtb_builtin_token_routes_app", mod)
    json_result = CliRunner().invoke(
        cli, ["security", "routes", "--app", "_vtb_builtin_token_routes_app:app", "--json"]
    )
    assert json_result.exit_code == 0, json_result.output
    by_path = {entry["path"]: entry for entry in json.loads(json_result.output)["routes"]}
    for path in ("/auth/refresh", "/auth/logout"):
        assert by_path[path]["policy"] == "public"
        assert by_path[path]["csrf"] == "required (cookieless-exempt)"


class _ToggleableEpochStore:
    """SecurityEpochStore wrapper supporting deterministic fail-closed outage simulation."""

    def __init__(self, inner: MemorySecurityEpochStore) -> None:
        self._inner = inner
        self.outage = False

    async def current_epoch(self, subject: str) -> int:
        if self.outage:
            msg = "epoch store offline"
            raise RuntimeError(msg)
        return await self._inner.current_epoch(subject)

    async def bump_epoch(self, subject: str) -> int:
        if self.outage:
            msg = "epoch store offline"
            raise RuntimeError(msg)
        return await self._inner.bump_epoch(subject)


@pytest.mark.anyio
async def test_e2e_security_epoch_store_enforces_epoch_and_fails_closed_on_outage() -> None:
    """Built-in bearer and jwt_cookie paths enforce SecurityConfig.epoch_store and fail closed with 503 on outage."""
    token_issuer = LocalAccessTokenIssuer(KeyRing(_JWT_SECRET_BYTES), issuer=_ISSUER, audience=_AUDIENCE)
    epoch_store = _ToggleableEpochStore(MemorySecurityEpochStore())
    token_cookies = TokenCookieConfig(
        access_cookie_name="vtb_access",
        refresh_cookie_name="vtb_refresh",
        secure=False,
        allow_insecure=True,
    )
    jwt_guard = JWTAuthGuard(_JWT_SECRET_BYTES, issuer=_ISSUER, audience=_AUDIENCE)

    @get("/api/protected", auth=required())
    async def protected(principal: TypeDependency[Principal[Any] | None]) -> dict[str, str]:
        assert principal is not None
        return {"subject": principal.subject}

    app = Vertebra(
        route_handlers=[protected],
        plugins=[
            SecurityPlugin(
                SecurityConfig(
                    token_cookies=token_cookies,
                    epoch_store=epoch_store,
                    require_default=True,
                ),
                jwt_auth=jwt_guard,
            )
        ],
    )

    principal = Principal(subject="epoch-user")
    issued = await token_issuer.issue(principal, security_epoch=0)
    assert isinstance(issued, LocalAccessToken)

    async with AsyncTestClient(app) as client:
        assert (
            await client.get("/api/protected", headers={"authorization": f"Bearer {issued.access_token}"})
        ).status_code == 200
        assert (
            await client.get("/api/protected", headers={"cookie": f"vtb_access={issued.access_token}"})
        ).status_code == 200

        epoch_store.outage = True
        assert (
            await client.get("/api/protected", headers={"authorization": f"Bearer {issued.access_token}"})
        ).status_code == 503
        assert (
            await client.get("/api/protected", headers={"cookie": f"vtb_access={issued.access_token}"})
        ).status_code == 503
        epoch_store.outage = False

        await epoch_store.bump_epoch("epoch-user")
        assert (
            await client.get("/api/protected", headers={"authorization": f"Bearer {issued.access_token}"})
        ).status_code == 401
        assert (
            await client.get("/api/protected", headers={"cookie": f"vtb_access={issued.access_token}"})
        ).status_code == 401

        reissued = await token_issuer.issue(principal, security_epoch=1)
        assert isinstance(reissued, LocalAccessToken)
        assert (
            await client.get("/api/protected", headers={"authorization": f"Bearer {reissued.access_token}"})
        ).status_code == 200
        assert (
            await client.get("/api/protected", headers={"cookie": f"vtb_access={reissued.access_token}"})
        ).status_code == 200


@pytest.mark.parametrize(
    ("scenario", "expected_modes", "expected_transports", "expected_table_fragment"),
    [
        ("no_plugin", [], [], "/bare"),
        ("missing_plugin_state", ["bearer", "jwt_cookie"], [], "bearer, jwt_cookie"),
        (
            "custom_and_duplicate_transports",
            ["api_key", "bearer", "cookie_scheme", "mtls"],
            ["header", "cookie", "custom"],
            "api_key (header), bearer (header), cookie_scheme (cookie), mtls (custom)",
        ),
    ],
)
def test_vtb_security_routes_cli_modes_and_transports_edge_cases(
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
    expected_modes: list[str],
    expected_transports: list[str],
    expected_table_fragment: str,
) -> None:
    """vtb security routes handles missing SecurityPlugin, absent app.state plugin, and custom/deduped transports."""
    if scenario == "no_plugin":

        @get("/bare")
        def bare_route() -> dict[str, bool]:
            return {"ok": True}

        target_app = Vertebra(route_handlers=[bare_route])
        route_path = "/bare"
    elif scenario == "missing_plugin_state":
        jwt_guard = JWTAuthGuard(_JWT_SECRET_BYTES, issuer=_ISSUER, audience=_AUDIENCE)
        token_cookies = TokenCookieConfig(
            access_cookie_name="vtb_access",
            refresh_cookie_name="vtb_refresh",
            secure=False,
            allow_insecure=True,
        )

        @get("/protected", auth=required())
        def protected_route() -> dict[str, bool]:
            return {"ok": True}

        target_app = Vertebra(
            route_handlers=[protected_route],
            plugins=[
                SecurityPlugin(
                    SecurityConfig(token_cookies=token_cookies, require_default=True),
                    jwt_auth=jwt_guard,
                )
            ],
        )
        target_app.state.pop("security_plugin", None)
        route_path = "/protected"
    else:
        api_key_mech = AuthenticationMechanism(
            name="api_key",
            authenticate=lambda _req: None,
            header_credential=True,
        )
        bearer_mech = AuthenticationMechanism(
            name="bearer",
            authenticate=lambda _req: None,
            header_credential=True,
        )
        cookie_scheme_mech = AuthenticationMechanism(
            name="cookie_scheme",
            authenticate=lambda _req: None,
            security_scheme_in="cookie",
        )
        mtls_mech = AuthenticationMechanism(
            name="mtls",
            authenticate=lambda _req: None,
        )

        @get("/multi", auth=any_of("api_key", "bearer", "cookie_scheme", "mtls"))
        def multi_route() -> dict[str, bool]:
            return {"ok": True}

        target_app = Vertebra(
            route_handlers=[multi_route],
            plugins=[
                SecurityPlugin(
                    SecurityConfig(
                        mechanisms=(api_key_mech, bearer_mech, cookie_scheme_mech, mtls_mech),
                        require_default=True,
                    )
                )
            ],
        )
        route_path = "/multi"

    module_name = f"_vtb_sec_cli_edge_{scenario}"
    mod = types.ModuleType(module_name)
    mod.__dict__["app"] = target_app
    monkeypatch.setitem(sys.modules, module_name, mod)

    runner = CliRunner()
    table_result = runner.invoke(cli, ["security", "routes", "--app", f"{module_name}:app"])
    assert table_result.exit_code == 0, table_result.output
    assert expected_table_fragment in table_result.output
    if scenario == "no_plugin":
        bare_lines = [line for line in table_result.output.splitlines() if line.startswith("/bare")]
        assert len(bare_lines) == 1
        assert bare_lines[0].split() == ["/bare", "GET", "unknown", "no", "-", "-", "-"]
    if scenario == "missing_plugin_state":
        assert "bearer (header)" not in table_result.output
        assert "jwt_cookie (cookie)" not in table_result.output

    json_result = runner.invoke(cli, ["security", "routes", "--app", f"{module_name}:app", "--json"])
    assert json_result.exit_code == 0, json_result.output
    payload = json.loads(json_result.output)
    by_path = {entry["path"]: entry for entry in payload["routes"]}
    assert by_path[route_path]["auth_modes"] == expected_modes
    assert by_path[route_path]["transports"] == expected_transports
