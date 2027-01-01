"""Unit tests for Vertebra litestar-security integration."""

import base64
import hashlib
import hmac
import json
import subprocess
import sys
import time
from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock

import pytest
from litestar import Litestar, get, post
from litestar.config.app import AppConfig
from litestar.config.csrf import CSRFConfig
from litestar.connection import ASGIConnection
from litestar.datastructures import Address
from litestar.exceptions import ImproperlyConfiguredException, TooManyRequestsException
from litestar.handlers import BaseRouteHandler
from litestar.openapi.spec import SecurityScheme
from litestar.testing import TestClient
from litestar_mcp import LitestarMCP, MCPConfig
from litestar_security import (
    Authenticated,
    AuthenticationEvidence,
    AuthenticationMechanism,
    InvalidCredentials,
    NoCredentials,
    PresentedCredential,
    Principal,
    SecurityConfig,
    SecurityPlugin,
    public,
)

from vertebra.extensions.litestar.security import (
    BearerTokenSlot,
    IngressIdentityAuthenticator,
    IngressIdentityMechanism,
    IngressIdentityResolver,
    IngressIdentitySlot,
    JWTAuthenticationMechanism,
    JWTAuthenticator,
    JWTIdentityResolver,
    RateLimitGuard,
    configure_vertebra_exclusions,
    create_ingress_identity_mechanism,
    create_jwt_authentication_mechanism,
    exempt_vertebra_routes,
)
from vertebra.framework.security import JWKSConfig, JWKSVerifier
from vertebra.framework.security.principal import AuthenticatedPrincipal
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module

TEST_SECRET = b"test-secret-key-at-least-32-bytes-long-for-jwt"


def _create_jwt_token(payload: dict[str, Any], secret: bytes = TEST_SECRET) -> str:
    """Helper creating signed HS256 JWT tokens for testing."""
    header = {"alg": "HS256", "typ": "JWT"}

    def b64url(raw: bytes) -> str:
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")

    h_b64 = b64url(json.dumps(header).encode("utf-8"))
    p_b64 = b64url(json.dumps(payload).encode("utf-8"))
    signing_input = f"{h_b64}.{p_b64}".encode("ascii")
    sig = hmac.new(secret, signing_input, hashlib.sha256).digest()
    return f"{h_b64}.{p_b64}.{b64url(sig)}"


def test_bearer_token_slot_extraction() -> None:
    """Verify BearerTokenSlot extracts valid tokens and rejects malformed headers."""
    slot = BearerTokenSlot()

    conn_valid = MagicMock(spec=ASGIConnection)
    conn_valid.headers = {"authorization": "Bearer valid-token-123"}
    res_valid = slot.extract(conn_valid)
    assert res_valid.value == "valid-token-123"

    conn_missing = MagicMock(spec=ASGIConnection)
    conn_missing.headers = {}
    res_missing = slot.extract(conn_missing)
    assert type(res_missing).__name__ == "NoCredentials"

    conn_malformed = MagicMock(spec=ASGIConnection)
    conn_malformed.headers = {"authorization": "Basic xyz"}
    res_malformed = slot.extract(conn_malformed)
    assert type(res_malformed).__name__ == "InvalidCredentials"


async def test_jwt_authenticator_valid_token() -> None:
    """Verify JWTAuthenticator verifies valid JWT tokens and extracts claims."""
    authenticator = JWTAuthenticator(TEST_SECRET)
    token = _create_jwt_token(
        {
            "sub": "user-42",
            "name": "Jane Doe",
            "exp": int(time.time()) + 3600,
        }
    )

    conn = MagicMock(spec=ASGIConnection)
    outcome = await authenticator.authenticate(token, conn)
    assert type(outcome).__name__ == "Authenticated"
    assert outcome.claims["sub"] == "user-42"
    assert outcome.claims["name"] == "Jane Doe"


async def test_jwt_authenticator_expired_token() -> None:
    """Verify JWTAuthenticator rejects expired tokens with InvalidCredentials."""
    authenticator = JWTAuthenticator(TEST_SECRET, leeway_secs=0)
    token = _create_jwt_token(
        {
            "sub": "user-42",
            "exp": int(time.time()) - 3600,
        }
    )

    conn = MagicMock(spec=ASGIConnection)
    outcome = await authenticator.authenticate(token, conn)
    assert type(outcome).__name__ == "InvalidCredentials"


async def test_jwt_identity_resolver_principal() -> None:
    """Verify JWTIdentityResolver creates an authenticated Principal."""
    resolver = JWTIdentityResolver()
    claims = {"sub": "user-99", "name": "Agent"}
    principal = await resolver.resolve(claims)
    assert principal.id == "user-99"
    assert principal.display_name == "Agent"


def test_create_jwt_authentication_mechanism() -> None:
    """Verify factory helper initializes JWTAuthenticationMechanism."""
    mech = create_jwt_authentication_mechanism(TEST_SECRET)
    assert isinstance(mech, JWTAuthenticationMechanism)


def test_ingress_identity_slot_extraction() -> None:
    """Verify IngressIdentitySlot extracts mTLS and XFCC header values."""
    slot = IngressIdentitySlot()

    conn_xfcc = MagicMock(spec=ASGIConnection)
    conn_xfcc.headers = {"x-forwarded-client-cert": "By=spiffe://cluster/ns/svc;URI=spiffe://cluster/ns/client"}
    extracted = slot.extract(conn_xfcc)
    assert extracted.value["header"] == "x-forwarded-client-cert"
    assert "spiffe" in extracted.value["raw"]

    conn_empty = MagicMock(spec=ASGIConnection)
    conn_empty.headers = {}
    assert type(slot.extract(conn_empty)).__name__ == "NoCredentials"


async def test_ingress_identity_authenticator_trusted_prefixes() -> None:
    """Verify IngressIdentityAuthenticator enforces trusted SAN prefixes."""
    auth_trusted = IngressIdentityAuthenticator(
        trusted_san_prefixes=("spiffe://trusted.corp/",),
    )
    conn = MagicMock(spec=ASGIConnection)

    trusted_cred = {
        "header": "x-forwarded-client-cert",
        "raw": "URI=spiffe://trusted.corp/ns/app",
    }
    outcome_trusted = await auth_trusted.authenticate(trusted_cred, conn)
    assert type(outcome_trusted).__name__ == "Authenticated"

    untrusted_cred = {
        "header": "x-forwarded-client-cert",
        "raw": "URI=spiffe://attacker.corp/ns/app",
    }
    outcome_untrusted = await auth_trusted.authenticate(untrusted_cred, conn)
    assert type(outcome_untrusted).__name__ == "InvalidCredentials"


async def test_ingress_identity_resolver() -> None:
    """Verify IngressIdentityResolver maps claims to Principal."""
    resolver = IngressIdentityResolver()
    claims = {"uri": "spiffe://trusted.corp/app", "subject": "app-cert"}
    principal = await resolver.resolve(claims)
    assert principal.id == "spiffe://trusted.corp/app"


def test_create_ingress_identity_mechanism() -> None:
    """Verify factory creates IngressIdentityMechanism."""
    mech = create_ingress_identity_mechanism(trusted_san_prefixes=("spiffe://",))
    assert isinstance(mech, IngressIdentityMechanism)


def test_rate_limit_guard_admission_and_rejection() -> None:
    """Verify RateLimitGuard admits calls up to capacity and rejects excess calls."""
    guard = RateLimitGuard(capacity=2, refill_rate_per_sec=0.1)
    assert guard.capacity == 2
    assert guard.refill_rate_per_sec == 0.1
    conn = MagicMock(spec=ASGIConnection)
    conn.client = Address(host="127.0.0.1", port=0)
    handler = MagicMock(spec=BaseRouteHandler)

    guard(conn, handler)
    guard(conn, handler)

    with pytest.raises(TooManyRequestsException) as exc_info:
        guard(conn, handler)
    assert exc_info.value.status_code == 429


def test_exempt_vertebra_routes_opt_in() -> None:
    """Verify exempt_vertebra_routes marks handlers as excluded from authentication."""
    app_config = MagicMock(spec=AppConfig)
    handler = MagicMock(spec=BaseRouteHandler)
    handler.paths = ["/__vertebra/health"]
    handler.opt = {}
    app_config.route_handlers = [handler]
    exempt_vertebra_routes(app_config)
    assert handler.opt.get("exclude_from_auth") is True


def test_configure_vertebra_exclusions() -> None:
    """Verify configure_vertebra_exclusions does not warn on empty security configs."""
    cfg = MagicMock(spec=SecurityConfig)
    cfg.exclude = []
    configure_vertebra_exclusions(cfg)
    assert isinstance(cfg.exclude, list)


def test_missing_dependency_error_on_missing_security(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify MissingDependencyError with extra='security' when litestar_security is absent."""
    monkeypatch.setattr("vertebra.utils.module_loader.import_optional", lambda name: None)
    with pytest.raises(MissingDependencyError) as exc_info:
        ensure_module("litestar_security", package="litestar-security")
    assert exc_info.value.install_package == "litestar-security"


def test_rate_limit_guard_on_litestar_route() -> None:
    """RateLimitGuard delegates to neutral RateLimitGuard and enforces HTTP 429 on real Litestar routes."""
    guard = RateLimitGuard(capacity=2, refill_rate_per_sec=0.01, key_func=lambda _conn: "client-1")

    @get("/limited", guards=[guard], sync_to_thread=False)
    def limited_endpoint() -> dict[str, str]:
        return {"status": "ok"}

    app = Litestar(route_handlers=[limited_endpoint])
    with TestClient(app=app) as client:
        assert client.get("/limited").status_code == 200
        assert client.get("/limited").status_code == 200
        assert client.get("/limited").status_code == 429


@pytest.mark.parametrize(
    ("module_name", "check_target"),
    [
        ("vertebra.extensions.litestar.security", "ingress"),
        ("vertebra.extensions.litestar.security", "jwt"),
        ("vertebra.extensions.litestar.security", "ratelimit"),
    ],
)
def test_security_submodules_import_with_host_packages_blocked(module_name: str, check_target: str) -> None:
    """Security module imports cleanly when litestar and litestar_security are blocked in sys.modules."""
    script = (
        "import importlib, sys\n"
        "for mod in ('litestar', 'litestar.exceptions', 'litestar.openapi', 'litestar.openapi.spec', "
        "'litestar_security'):\n"
        "    sys.modules[mod] = None\n"
        f"imported = importlib.import_module({module_name!r})\n"
        "from vertebra.typing import MissingDependencyError\n"
        f"if {check_target!r} == 'ratelimit':\n"
        "    try:\n"
        "        imported.RateLimitGuard()\n"
        "    except MissingDependencyError:\n"
        "        pass\n"
        "    else:\n"
        "        raise AssertionError('Expected MissingDependencyError for RateLimitGuard')\n"
        f"elif {check_target!r} == 'jwt':\n"
        "    try:\n"
        "        imported.JWTAuthenticator('test-token-placeholder')\n"
        "    except MissingDependencyError:\n"
        "        pass\n"
        "    else:\n"
        "        raise AssertionError('Expected MissingDependencyError for JWTAuthenticator')\n"
        f"elif {check_target!r} == 'ingress':\n"
        "    try:\n"
        "        imported.create_ingress_identity_mechanism()\n"
        "    except MissingDependencyError:\n"
        "        pass\n"
        "    else:\n"
        "        raise AssertionError('Expected MissingDependencyError for create_ingress_identity_mechanism')\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


@pytest.mark.parametrize(
    ("authenticator_kwargs", "claims", "expected_outcome"),
    [
        pytest.param(
            {"issuer": "https://auth.example.test", "audience": "orders-api"},
            {"iss": "https://auth.example.test", "aud": "orders-api"},
            "Authenticated",
            id="expected-issuer-and-audience",
        ),
        pytest.param({"audience": "orders-api"}, {"aud": "billing-api"}, "InvalidCredentials", id="another-audience"),
        pytest.param(
            {"issuer": "https://auth.example.test"},
            {"iss": "https://evil.example.test"},
            "InvalidCredentials",
            id="another-issuer",
        ),
        pytest.param({}, {"aud": "billing-api"}, "InvalidCredentials", id="audience-carried-but-none-expected"),
    ],
)
async def test_jwt_authenticator_checks_issuer_and_audience(
    authenticator_kwargs: dict[str, Any], claims: dict[str, Any], expected_outcome: str
) -> None:
    """JWTAuthenticator passes issuer and audience to JWTAuthGuard and refuses tokens for another issuer or audience."""
    authenticator = JWTAuthenticator(TEST_SECRET, **authenticator_kwargs)
    token = _create_jwt_token({"sub": "user-42", "exp": int(time.time()) + 3600, **claims})
    outcome = await authenticator.authenticate(token, MagicMock(spec=ASGIConnection))
    assert type(outcome).__name__ == expected_outcome


@pytest.mark.parametrize(
    ("audience", "expected_outcome"),
    [
        pytest.param("orders-api", "Authenticated", id="expected"),
        pytest.param("billing-api", "InvalidCredentials", id="another"),
    ],
)
async def test_create_jwt_authentication_mechanism_passes_issuer_and_audience(
    audience: str, expected_outcome: str
) -> None:
    """The mechanism factory hands issuer and audience to the JWTAuthenticator it builds."""
    mech = create_jwt_authentication_mechanism(TEST_SECRET, issuer="https://auth.example.test", audience="orders-api")
    token = _create_jwt_token(
        {"sub": "user-42", "exp": int(time.time()) + 3600, "iss": "https://auth.example.test", "aud": audience}
    )
    outcome = await mech.authenticator.authenticate(token, MagicMock(spec=ASGIConnection))
    assert type(outcome).__name__ == expected_outcome


@pytest.mark.parametrize("authenticator_kwargs", [{"issuer": "https://auth.example.test"}, {"audience": "orders-api"}])
def test_jwt_authenticator_rejects_issuer_or_audience_with_jwks_verifier(authenticator_kwargs: dict[str, Any]) -> None:
    """JWTAuthenticator refuses issuer or audience beside a JWKS verifier, which checks its own JWKSConfig values."""
    verifier = JWKSVerifier(JWKSConfig(jwks_url="https://idp.example.test/.well-known/jwks.json"))
    with pytest.raises(ValueError, match="set them on JWKSConfig"):
        JWTAuthenticator(jwks_verifier=verifier, **authenticator_kwargs)


def test_configure_vertebra_exclusions_wraps_bare_string_and_anchors() -> None:
    """configure_vertebra_exclusions wraps bare string exclude instead of iterating characters."""
    cfg = MagicMock(spec=SecurityConfig)
    cfg.exclude = "^/health$"
    configure_vertebra_exclusions(cfg, has_vertebra_routes=True)
    assert cfg.exclude == ("^/health$", "^/__vertebra(?:/|$)")


async def test_jwt_authenticator_jwks_unavailable_and_exp_bounds() -> None:
    """JWKS fetch errors yield VerificationUnavailable, and invalid/overflow exp claims are rejected."""

    class _FailingJWKS:
        async def verify_token(self, _token: str) -> Any:
            raise RuntimeError("upstream secret stack detail")

    from typing import cast

    auth_jwks = JWTAuthenticator(jwks_verifier=cast("Any", _FailingJWKS()))
    outcome = await auth_jwks.authenticate("tok", MagicMock(spec=ASGIConnection))
    assert type(outcome).__name__ == "VerificationUnavailable"

    class _BadExpGuard:
        def __init__(self, exp_val: Any) -> None:
            self._exp_val = exp_val

        def verify_token(self, _token: str) -> AuthenticatedPrincipal:
            return AuthenticatedPrincipal(sub="u1", claims={"sub": "u1", "exp": self._exp_val})

    auth = JWTAuthenticator(TEST_SECRET)
    auth._guard = cast("Any", _BadExpGuard(True))
    assert type(await auth.authenticate("tok", MagicMock(spec=ASGIConnection))).__name__ == "InvalidCredentials"
    auth._guard = cast("Any", _BadExpGuard(float("inf")))
    assert type(await auth.authenticate("tok", MagicMock(spec=ASGIConnection))).__name__ == "InvalidCredentials"
    auth._guard = cast("Any", _BadExpGuard(10**20))
    assert type(await auth.authenticate("tok", MagicMock(spec=ASGIConnection))).__name__ == "InvalidCredentials"


async def test_ingress_identity_trusted_proxies_san_boundary_and_xfcc_parsing() -> None:
    """Ingress identity enforces CIDR allowlists, SAN prefix boundaries, and quote-aware multi-hop XFCC."""
    slot = IngressIdentitySlot(trusted_proxies=("10.0.0.0/8",))
    untrusted_conn = MagicMock(spec=ASGIConnection)
    untrusted_conn.client = Address(host="203.0.113.5", port=0)
    untrusted_conn.headers = {"x-forwarded-client-cert": "URI=spiffe://trusted.corp/ns/app"}
    assert type(slot.extract(untrusted_conn)).__name__ == "NoCredentials"

    trusted_conn = MagicMock(spec=ASGIConnection)
    trusted_conn.client = Address(host="10.1.2.3", port=0)
    trusted_conn.headers = {
        "x-forwarded-client-cert": (
            'URI=spiffe://spoofed.corp/ns/evil,Subject="CN=svc;O=Acme, Inc.";URI="spiffe://trusted.corp/ns/app"'
        )
    }
    extracted = slot.extract(trusted_conn)
    assert type(extracted).__name__ == "PresentedCredential"

    auth = IngressIdentityAuthenticator(
        trusted_san_prefixes=("spiffe://trusted.corp",),
        trusted_proxies=("10.0.0.0/8",),
    )
    ok = await auth.authenticate(extracted, trusted_conn)
    assert type(ok).__name__ == "Authenticated"
    assert ok.claims["uri"] == "spiffe://trusted.corp/ns/app"
    assert ok.claims["subject"] == "CN=svc;O=Acme, Inc."

    assert type(await auth.authenticate(extracted, untrusted_conn)).__name__ == "InvalidCredentials"

    lookalike = {"header": "x-forwarded-client-cert", "raw": "URI=spiffe://trusted.corp.evil.com/ns/app"}
    assert type(await auth.authenticate(lookalike, trusted_conn)).__name__ == "InvalidCredentials"


def test_jwt_mechanism_header_credential_defaults_and_overrides() -> None:
    """JWT mechanism defaults header_credential based on session/cookie mode and respects explicit overrides."""
    default_mech = create_jwt_authentication_mechanism(TEST_SECRET)
    assert default_mech.session_capable is False
    assert default_mech.header_credential is True

    cookie_mech = create_jwt_authentication_mechanism(
        TEST_SECRET,
        security_scheme=SecurityScheme(type="apiKey", name="jwt", security_scheme_in="cookie"),
    )
    assert cookie_mech.session_capable is False
    assert cookie_mech.header_credential is False

    session_mech = create_jwt_authentication_mechanism(TEST_SECRET, session_capable=True)
    assert session_mech.session_capable is True
    assert session_mech.header_credential is False

    explicit_false = create_jwt_authentication_mechanism(TEST_SECRET, header_credential=False)
    assert explicit_false.session_capable is False
    assert explicit_false.header_credential is False

    with pytest.raises(ImproperlyConfiguredException, match="header credentials"):
        create_jwt_authentication_mechanism(TEST_SECRET, session_capable=True, header_credential=True)


def test_ingress_mechanism_header_credential_defaults_and_overrides() -> None:
    """Ingress identity mechanism defaults header_credential to False and allows explicit service-mesh opt-in."""
    default_mech = create_ingress_identity_mechanism(trusted_san_prefixes=("spiffe://",))
    assert default_mech.session_capable is False
    assert default_mech.header_credential is False

    explicit_true = create_ingress_identity_mechanism(
        trusted_san_prefixes=("spiffe://",),
        header_credential=True,
    )
    assert explicit_true.session_capable is False
    assert explicit_true.header_credential is True

    session_mech = create_ingress_identity_mechanism(trusted_san_prefixes=("spiffe://",), session_capable=True)
    assert session_mech.session_capable is True
    assert session_mech.header_credential is False

    explicit_false = create_ingress_identity_mechanism(trusted_san_prefixes=("spiffe://",), header_credential=False)
    assert explicit_false.session_capable is False
    assert explicit_false.header_credential is False

    with pytest.raises(ImproperlyConfiguredException, match="header credentials"):
        create_ingress_identity_mechanism(
            trusted_san_prefixes=("spiffe://",),
            session_capable=True,
            header_credential=True,
        )


def test_csrf_exempt_header_credentials_with_jwt_and_litestar_mcp() -> None:
    """Header-only JWT POST requests bypass CSRF while cookie-bearing requests require CSRF, composing with LitestarMCP."""

    class _CookieSessionSlot:
        name = "cookie_session"

        def extract(self, connection: Any) -> Any:
            raw = connection.cookies.get("session_id")
            if not raw:
                return NoCredentials()
            return PresentedCredential(raw)

    class _CookieSessionAuthenticator:
        name = "cookie_session"
        slot = "cookie_session"
        participates_by_default = True

        async def authenticate(self, credential: Any, connection: Any) -> Any:
            _ = connection
            token = getattr(credential, "value", credential)
            if token != "valid-session":
                return InvalidCredentials("Invalid session cookie")
            evidence = AuthenticationEvidence(
                mechanism=self.name,
                slot=self.slot,
                authenticated_at=datetime.now(UTC),
            )
            return Authenticated(claims={"sub": "cookie-user"}, evidence=evidence)

    class _CookieSessionResolver:
        async def resolve(self, claims: dict[str, Any]) -> Any:
            return Principal(id=str(claims["sub"]), user=claims)

    session_mechanism = AuthenticationMechanism(
        authenticator=_CookieSessionAuthenticator(),
        resolver=_CookieSessionResolver(),
        scheme_name="SessionCookie",
        security_scheme=SecurityScheme(type="apiKey", name="session_id", security_scheme_in="cookie"),
        session_capable=True,
    )

    @get("/bootstrap", opt={"auth": public(issue_csrf_cookie=True)}, sync_to_thread=False)
    def bootstrap() -> dict[str, str]:
        return {"ok": "true"}

    @post("/items", sync_to_thread=False)
    def create_item() -> dict[str, str]:
        return {"created": "true"}

    @get("/ping", mcp_tool="ping", sync_to_thread=False)
    def ping() -> dict[str, str]:
        return {"pong": "true"}

    security_plugin = SecurityPlugin(
        SecurityConfig(
            slots=(BearerTokenSlot(), _CookieSessionSlot()),
            mechanisms=(create_jwt_authentication_mechanism(TEST_SECRET), session_mechanism),
            csrf_exempt_header_credentials=True,
        )
    )
    mcp_plugin = LitestarMCP(MCPConfig(name="VertebraSecurityTest", tasks=False))

    app = Litestar(
        route_handlers=[bootstrap, create_item, ping],
        csrf_config=CSRFConfig(secret="test-csrf-secret-value-at-least-32b"),
        plugins=[security_plugin, mcp_plugin],
    )

    jwt_token = _create_jwt_token({"sub": "api-client", "exp": int(time.time()) + 3600})
    bearer_headers = {"Authorization": f"Bearer {jwt_token}"}
    mcp_payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "test"}},
    }
    mcp_headers = {**bearer_headers, "Accept": "application/json, text/event-stream"}

    with TestClient(app=app) as client:
        header_only_post = client.post("/items", headers=bearer_headers)
        assert header_only_post.status_code == 201
        assert header_only_post.json() == {"created": "true"}

        header_only_mcp = client.post("/mcp", headers=mcp_headers, json=mcp_payload)
        assert header_only_mcp.status_code == 200
        assert header_only_mcp.json()["result"]["protocolVersion"] == "2025-11-25"

        boot = client.get("/bootstrap")
        assert boot.status_code == 200
        csrf_token = boot.cookies["csrftoken"]

        cookie_without_csrf_header = client.post(
            "/items",
            headers={**bearer_headers, "Cookie": f"csrftoken={csrf_token}"},
        )
        assert cookie_without_csrf_header.status_code == 403

        session_cookie_without_csrf = client.post(
            "/items",
            headers={"Cookie": f"session_id=valid-session; csrftoken={csrf_token}"},
        )
        assert session_cookie_without_csrf.status_code == 403

        cookie_with_csrf_header = client.post(
            "/items",
            headers={
                **bearer_headers,
                "Cookie": f"csrftoken={csrf_token}",
                "x-csrftoken": csrf_token,
            },
        )
        assert cookie_with_csrf_header.status_code == 201

        session_cookie_with_csrf = client.post(
            "/items",
            headers={
                "Cookie": f"session_id=valid-session; csrftoken={csrf_token}",
                "x-csrftoken": csrf_token,
            },
        )
        assert session_cookie_with_csrf.status_code == 201

        mcp_cookie_without_csrf = client.post(
            "/mcp",
            headers={**mcp_headers, "Cookie": f"csrftoken={csrf_token}"},
            json=mcp_payload,
        )
        assert mcp_cookie_without_csrf.status_code == 403

        mcp_cookie_with_csrf = client.post(
            "/mcp",
            headers={
                **mcp_headers,
                "Cookie": f"csrftoken={csrf_token}",
                "x-csrftoken": csrf_token,
            },
            json=mcp_payload,
        )
        assert mcp_cookie_with_csrf.status_code == 200
