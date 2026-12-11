"""Unit tests for SecurityPlugin composition, JWT/JWKS/IAP authentication, and guard wiring."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import jwt as pyjwt
import pytest
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from jwt.algorithms import ECAlgorithm

import vertebra.framework.security._config as security_config_mod
from tests.unit._wire import StubRequester
from tests.unit.framework.security._security_doubles import (
    _CSRF_SECRET,
    _JWT_CLAIMS,
    _JWT_FORGING_SECRET,
    _JWT_ISSUER,
    _JWT_SECRET,
    _hs256_token,
    _status_route,
)
from vertebra._vertebra import HttpResponse, Request
from vertebra.agent.core.context import CallerIdentity, LoweredHeaders
from vertebra.agent.core.identity import IAP_ISSUER, IdentityRequest
from vertebra.framework import NotAuthorizedException, TooManyRequestsException, get, post
from vertebra.framework._app import Vertebra, _make_handler_id
from vertebra.framework.auth.local import LocalAccessTokenIssuer
from vertebra.framework.di import DIContext, Provider, TypeDependency
from vertebra.framework.procedures import query
from vertebra.framework.security import (
    CsrfConfig,
    CsrfMiddleware,
    IapConfig,
    JWKSConfig,
    JWKSVerifier,
    JWTAuthGuard,
    KeyRing,
    MemoryAccessTokenRevocationStore,
    MemoryRefreshTokenStore,
    MemorySecurityEpochStore,
    NoCredentials,
    PermissionDeniedError,
    Principal,
    RateLimitConfig,
    RateLimitGuard,
    RefreshTokenService,
    RefreshTokenStore,
    RequestPathAudience,
    SecurityConfig,
    SecurityContext,
    SecurityPlugin,
    TokenCookieConfig,
    TokenPairService,
    TokenRouteConfig,
    public,
    required,
    requires_role,
)
from vertebra.framework.security.sessions import SET_COOKIES_STATE_KEY
from vertebra.server._handler_spec import compile_handler_spec
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import encode_json_bytes


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("enable_csrf", "enable_rate_limit"),
    [
        (True, True),
        (False, False),
        (True, False),
        (False, True),
    ],
)
async def test_security_plugin_guards_csrf_and_rate_limit(
    enable_csrf: bool,
    enable_rate_limit: bool,
) -> None:
    """Verify SecurityPlugin attaches guards, optional CSRF/rate-limit primitives, and security_context DI."""
    admin_guard = requires_role("admin")
    cfg = SecurityConfig(
        csrf=CsrfConfig(secret="test-token-placeholder") if enable_csrf else None,
        rate_limit=RateLimitConfig() if enable_rate_limit else None,
    )
    plugin = SecurityPlugin(cfg, guards=[admin_guard])
    app = Vertebra(plugins=[plugin])

    assert plugin in app.plugins.init
    assert app.plugins.get(SecurityPlugin) is plugin
    assert plugin.config is cfg
    assert app.state["security_config"] is cfg
    assert app.state["security_plugin"] is plugin
    assert admin_guard in app.guards
    assert "security_context" in app.dependencies
    assert app.dependencies["security_context"].scope == "request"

    async with DIContext(
        app.dependency_registry,
        "request",
        parent=app.dependency_context,
        allow_lazy_seeds=True,
    ) as req_ctx:
        resolved_ctx = await req_ctx.solve("security_context")
        resolved_ctx_again = await req_ctx.solve("security_context")
        assert isinstance(resolved_ctx, SecurityContext)
        assert resolved_ctx is resolved_ctx_again
        assert resolved_ctx.is_authenticated is False

    if enable_csrf:
        assert isinstance(plugin.csrf_middleware, CsrfMiddleware)
        assert app.state["csrf_middleware"] is plugin.csrf_middleware
    else:
        assert plugin.csrf_middleware is None
        assert "csrf_middleware" not in app.state

    if enable_rate_limit:
        assert isinstance(plugin.rate_limiter, RateLimitGuard)
        assert app.state["rate_limiter"] is plugin.rate_limiter
    else:
        assert plugin.rate_limiter is None
        assert "rate_limiter" not in app.state


@pytest.mark.anyio
async def test_security_plugin_custom_and_preserved_context_provider() -> None:
    """Verify SecurityPlugin supports custom security_context_provider and respects existing app dependencies."""
    custom_ctx = SecurityContext(principal=Principal(subject="svc-user", roles=frozenset({"admin"})))
    plugin_with_provider = SecurityPlugin(security_context_provider=lambda: custom_ctx)
    app = Vertebra(plugins=[plugin_with_provider])
    async with DIContext(
        app.dependency_registry,
        "request",
        parent=app.dependency_context,
        allow_lazy_seeds=True,
    ) as req_ctx:
        assert await req_ctx.solve("security_context") is custom_ctx

    override_ctx = SecurityContext(principal=Principal(subject="override-user"))
    preserved_app = Vertebra(
        dependencies={"security_context": Provider(lambda: override_ctx, key="security_context", scope="request")},
        plugins=[SecurityPlugin()],
    )
    async with DIContext(
        preserved_app.dependency_registry,
        "request",
        parent=preserved_app.dependency_context,
        allow_lazy_seeds=True,
    ) as req_ctx:
        assert await req_ctx.solve("security_context") is override_ctx


@pytest.mark.anyio
async def test_security_plugin_enforces_csrf_rate_limit_and_procedure_calls() -> None:
    """SecurityPlugin enforces CSRF and rate-limit guards on HTTP routes while letting non-HTTP procedures run."""
    cfg = SecurityConfig(
        csrf=CsrfConfig(secret="csrf-secret", exclude_paths=("/webhook",)),
        rate_limit=RateLimitConfig(requests_per_window=2, window_seconds=60),
    )
    plugin = SecurityPlugin(cfg)
    app = Vertebra(plugins=[plugin])

    @app.get("/token")
    def issue_token(csrf: TypeDependency[CsrfMiddleware]) -> dict[str, str]:
        return {"token": csrf.generate_token()}

    @app.post("/submit")
    def submit_form() -> dict[str, str]:
        return {"status": "submitted"}

    @app.post("/webhook")
    def webhook() -> dict[str, str]:
        return {"status": "webhook-ok"}

    @query()
    def internal_ping() -> str:
        return "pong"

    app.register(internal_ping)
    assert await app.call_procedure("internal_ping") == "pong"

    token_spec = compile_handler_spec(app._handlers[_make_handler_id("GET", "/token")])
    csrf_token = token_spec.invoker(Request.from_parts("GET", "/token", b""))["token"]

    submit_spec = compile_handler_spec(app._handlers[_make_handler_id("POST", "/submit")])
    with pytest.raises(PermissionDeniedError):
        submit_spec.invoker(Request.from_parts("POST", "/submit", b"{}", headers=[("x-forwarded-for", "10.0.0.10")]))

    ok_headers = [
        ("x-csrf-token", csrf_token),
        ("cookie", f"vtb_csrf={csrf_token}"),
        ("x-forwarded-for", "10.0.0.20"),
    ]
    assert submit_spec.invoker(Request.from_parts("POST", "/submit", b"{}", headers=ok_headers)) == {
        "status": "submitted"
    }
    assert submit_spec.invoker(Request.from_parts("POST", "/submit", b"{}", headers=ok_headers)) == {
        "status": "submitted"
    }

    with pytest.raises(TooManyRequestsException) as rl_exc:
        submit_spec.invoker(Request.from_parts("POST", "/submit", b"{}", headers=ok_headers))
    assert rl_exc.value.status_code == 429
    assert rl_exc.value.headers == {"Retry-After": "30"}

    webhook_spec = compile_handler_spec(app._handlers[_make_handler_id("POST", "/webhook")])
    assert webhook_spec.invoker(
        Request.from_parts("POST", "/webhook", b"{}", headers=[("x-forwarded-for", "10.0.0.30")])
    ) == {"status": "webhook-ok"}


@pytest.mark.parametrize(
    ("claims", "exp_delta", "signing_secret"),
    [
        pytest.param(_JWT_CLAIMS, -3600, _JWT_SECRET, id="expired"),
        pytest.param({**_JWT_CLAIMS, "nbf": 4_102_444_800}, 300, _JWT_SECRET, id="not-yet-valid"),
        pytest.param({**_JWT_CLAIMS, "iss": "https://evil.example.test"}, 300, _JWT_SECRET, id="wrong-issuer"),
        pytest.param({"sub": "alice", "aud": "orders-api"}, 300, _JWT_SECRET, id="missing-issuer"),
        pytest.param({**_JWT_CLAIMS, "aud": "other-api"}, 300, _JWT_SECRET, id="wrong-audience"),
        pytest.param(
            {**_JWT_CLAIMS, "aud": ["other-api", "third-api"]}, 300, _JWT_SECRET, id="audience-list-without-match"
        ),
        pytest.param({"sub": "alice", "iss": _JWT_ISSUER}, 300, _JWT_SECRET, id="missing-audience"),
        pytest.param({**_JWT_CLAIMS, "aud": {"orders-api": True}}, 300, _JWT_SECRET, id="audience-of-another-type"),
        pytest.param(_JWT_CLAIMS, 300, _JWT_FORGING_SECRET, id="forged-signature"),
    ],
)
def test_security_plugin_jwt_auth_rejects_invalid_token_with_bearer_challenge(
    claims: dict[str, Any], exp_delta: int, signing_secret: str
) -> None:
    """Expired, mis-issued, mis-addressed, and forged HMAC tokens get a 401 with a Bearer challenge."""
    cfg = SecurityConfig(jwt_issuer=_JWT_ISSUER, jwt_audience="orders-api")
    app = Vertebra(plugins=[SecurityPlugin(cfg, jwt_auth=JWTAuthGuard(secret=_JWT_SECRET))])

    @app.get("/whoami")
    def whoami(sec_ctx: TypeDependency[SecurityContext]) -> dict[str, bool]:
        return {"authenticated": sec_ctx.is_authenticated}

    token = _hs256_token(claims, signing_secret, exp_delta=exp_delta)
    spec = compile_handler_spec(app._handlers[_make_handler_id("GET", "/whoami")])
    with pytest.raises(NotAuthorizedException) as exc_info:
        spec.invoker(Request.from_parts("GET", "/whoami", b"", headers=[("authorization", f"Bearer {token}")]))
    assert exc_info.value.status_code == 401
    assert exc_info.value.headers == {"WWW-Authenticate": "Bearer"}


_ANONYMOUS_IDENTITY: dict[str, Any] = {"subject": None, "roles": [], "scopes": [], "tenant": None}


@pytest.mark.parametrize(
    ("path", "signing_secret", "expected"),
    [
        pytest.param(
            "/whoami",
            _JWT_SECRET,
            {"subject": "alice", "roles": ["admin"], "scopes": ["orders:read"], "tenant": "acme"},
            id="valid-token-maps-claims",
        ),
        pytest.param("/whoami", None, _ANONYMOUS_IDENTITY, id="no-token-is-anonymous"),
        pytest.param("/health", _JWT_FORGING_SECRET, _ANONYMOUS_IDENTITY, id="forged-token-on-excluded-path"),
    ],
)
def test_security_plugin_jwt_auth_maps_claims_and_downgrades_on_excluded_path(
    path: str, signing_secret: str | None, expected: dict[str, Any]
) -> None:
    """Verified claims populate Principal; a missing token or a bad token on an excluded path is anonymous."""
    cfg = SecurityConfig(jwt_issuer=_JWT_ISSUER, jwt_audience="orders-api", exclude_paths=("/health",))
    app = Vertebra(plugins=[SecurityPlugin(cfg, jwt_auth=JWTAuthGuard(secret=_JWT_SECRET))])

    @app.get(path)
    def whoami(principal: TypeDependency[Principal | None]) -> dict[str, Any]:
        return {
            "subject": principal.subject if principal is not None else None,
            "roles": sorted(principal.roles) if principal is not None else [],
            "scopes": sorted(principal.scopes) if principal is not None else [],
            "tenant": principal.tenant_id if principal is not None else None,
        }

    claims = {**_JWT_CLAIMS, "roles": ["admin"], "scope": "orders:read", "tenant_id": "acme"}
    headers = [("authorization", f"Bearer {_hs256_token(claims, signing_secret)}")] if signing_secret else []
    spec = compile_handler_spec(app._handlers[_make_handler_id("GET", path)])
    assert spec.invoker(Request.from_parts("GET", path, b"", headers=headers)) == expected


@pytest.mark.anyio
async def test_security_plugin_jwks_and_non_shadowing_user_principal_provider() -> None:
    """SecurityPlugin verifies async JWKS tokens and composes a user-registered Principal provider."""
    rsa_priv = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk_doc = json.loads(pyjwt.algorithms.RSAAlgorithm.to_jwk(rsa_priv.public_key()))
    jwk_doc["kid"] = "sec-rsa-1"
    jwk_doc["alg"] = "RS256"
    jwk_doc["use"] = "sig"

    requester = StubRequester(lambda *_: HttpResponse(200, content=encode_json_bytes({"keys": [jwk_doc]})))
    verifier = JWKSVerifier(
        JWKSConfig(
            jwks_url="https://idp.example.test/.well-known/jwks.json",
            issuer="https://idp.example.test",
            audience="app-api",
        ),
        async_client=requester,
    )
    jwks_app = Vertebra(plugins=[SecurityPlugin(jwks=verifier)])

    @jwks_app.get("/jwks-me")
    async def jwks_me(sec_ctx: TypeDependency[SecurityContext]) -> dict[str, str | None]:
        return {"sub": sec_ctx.principal.subject if sec_ctx.principal else None}

    tok = pyjwt.encode(
        {
            "sub": "jwks-user",
            "iss": "https://idp.example.test",
            "aud": "app-api",
            "exp": int(time.time()) + 300,
        },
        rsa_priv,
        algorithm="RS256",
        headers={"kid": "sec-rsa-1"},
    )
    jwks_spec = compile_handler_spec(jwks_app._handlers[_make_handler_id("GET", "/jwks-me")])
    jwks_payload = await jwks_spec.invoker(
        Request.from_parts("GET", "/jwks-me", b"", headers=[("authorization", f"Bearer {tok}")])
    )
    assert jwks_payload == {"sub": "jwks-user"}
    await jwks_app.shutdown()

    custom_principal = Principal(subject="custom-admin", roles=frozenset({"admin"}))
    composed_app = Vertebra(
        dependencies={Principal: Provider(lambda: custom_principal, key=Principal, kind="type", scope="request")},
        plugins=[SecurityPlugin()],
    )

    @composed_app.get("/admin-only", guards=[requires_role("admin")])
    def admin_only(sec_ctx: TypeDependency[SecurityContext]) -> dict[str, str]:
        assert sec_ctx.principal is custom_principal
        return {"subject": sec_ctx.principal.subject}

    admin_spec = compile_handler_spec(composed_app._handlers[_make_handler_id("GET", "/admin-only")])
    assert admin_spec.invoker(Request.from_parts("GET", "/admin-only", b"")) == {"subject": "custom-admin"}


def _subject_route(plugin: SecurityPlugin, path: str = "/whoami") -> Any:
    """Return the compiled spec of an async GET route reporting the request Principal subject."""
    app = Vertebra(plugins=[plugin])

    @app.get(path)
    async def whoami(principal: TypeDependency[Principal | None]) -> dict[str, str | None]:
        return {"subject": principal.subject if principal is not None else None}

    return compile_handler_spec(app._handlers[_make_handler_id("GET", path)])


@pytest.mark.parametrize(
    ("config_audience", "guard_audience", "token_claims"),
    [
        pytest.param("orders-api", None, {"aud": "orders-api"}, id="config-audience-applies-to-bare-guard"),
        pytest.param("config-api", "guard-api", {"aud": "guard-api"}, id="guard-audience-takes-precedence"),
        pytest.param(None, "guard-api", {"aud": "guard-api"}, id="guard-audience-only"),
        pytest.param(None, None, {}, id="no-audience-anywhere"),
    ],
)
@pytest.mark.anyio
async def test_security_plugin_jwt_auth_accepts_token_for_the_expected_audience(
    config_audience: str | None, guard_audience: str | None, token_claims: dict[str, Any]
) -> None:
    """SecurityConfig.jwt_audience is the expected audience unless the JWTAuthGuard carries its own."""
    plugin = SecurityPlugin(
        SecurityConfig(jwt_audience=config_audience),
        jwt_auth=JWTAuthGuard(_JWT_SECRET, audience=guard_audience),
    )
    token = _hs256_token({"sub": "alice", **token_claims})
    request = Request.from_parts("GET", "/whoami", b"", headers=[("authorization", f"Bearer {token}")])
    assert await _subject_route(plugin).invoker(request) == {"subject": "alice"}


@pytest.mark.parametrize(
    ("config_audience", "guard_audience", "token_claims"),
    [
        pytest.param("orders-api", None, {"aud": "billing-api"}, id="config-audience-mismatch"),
        pytest.param("orders-api", None, {}, id="config-audience-missing-from-token"),
        pytest.param("config-api", "guard-api", {"aud": "config-api"}, id="guard-audience-not-replaced-by-config"),
        pytest.param(None, None, {"aud": "billing-api"}, id="audience-carried-but-none-expected"),
    ],
)
@pytest.mark.anyio
async def test_security_plugin_jwt_auth_rejects_token_for_another_audience(
    config_audience: str | None, guard_audience: str | None, token_claims: dict[str, Any]
) -> None:
    """A token addressed to another audience, or to any audience when none is expected, gets a 401."""
    plugin = SecurityPlugin(
        SecurityConfig(jwt_audience=config_audience),
        jwt_auth=JWTAuthGuard(_JWT_SECRET, audience=guard_audience),
    )
    token = _hs256_token({"sub": "mallory", **token_claims})
    request = Request.from_parts("GET", "/whoami", b"", headers=[("authorization", f"Bearer {token}")])
    with pytest.raises(NotAuthorizedException) as exc_info:
        await _subject_route(plugin).invoker(request)
    assert exc_info.value.status_code == 401
    assert exc_info.value.headers == {"WWW-Authenticate": "Bearer"}


_JWKS_KEY_ID = "sec-ec-1"


def _es256_jwks_verifier(
    issuer: str | None = _JWT_ISSUER, audience: str | None = "orders-api"
) -> tuple[JWKSVerifier, ec.EllipticCurvePrivateKey]:
    """Return a JWKSVerifier answering from an in-process key set, with the matching ES256 private key."""
    private_key = ec.generate_private_key(ec.SECP256R1())
    jwk_doc = json.loads(pyjwt.algorithms.ECAlgorithm.to_jwk(private_key.public_key()))
    jwk_doc.update(kid=_JWKS_KEY_ID, alg="ES256", use="sig")
    requester = StubRequester(lambda *_: HttpResponse(200, content=encode_json_bytes({"keys": [jwk_doc]})))
    config = JWKSConfig(
        jwks_url="https://idp.example.test/.well-known/jwks.json",
        issuer=issuer,
        audience=audience,
    )
    return JWKSVerifier(config, async_client=requester), private_key


def _es256_token(claims: dict[str, Any], private_key: ec.EllipticCurvePrivateKey) -> str:
    """Return an unexpired ES256 token signed by private_key under the stub key id."""
    payload = {**claims, "exp": int(time.time()) + 300}
    return pyjwt.encode(payload, private_key, algorithm="ES256", headers={"kid": _JWKS_KEY_ID})


def _hmac_token_for_alice(_jwks_key: ec.EllipticCurvePrivateKey) -> str:
    return _hs256_token(_JWT_CLAIMS)


def _jwks_token_for_alice(jwks_key: ec.EllipticCurvePrivateKey) -> str:
    return _es256_token(_JWT_CLAIMS, jwks_key)


def _hmac_token_under_another_secret(_jwks_key: ec.EllipticCurvePrivateKey) -> str:
    return _hs256_token(_JWT_CLAIMS, _JWT_FORGING_SECRET)


def _jwks_token_under_another_key(_jwks_key: ec.EllipticCurvePrivateKey) -> str:
    return _es256_token(_JWT_CLAIMS, ec.generate_private_key(ec.SECP256R1()))


def _jwks_token_for_another_audience(jwks_key: ec.EllipticCurvePrivateKey) -> str:
    return _es256_token({**_JWT_CLAIMS, "aud": "billing-api"}, jwks_key)


def _jwks_and_hmac_plugin(
    exclude_paths: tuple[str, ...] = (), hmac_scheme: str = "Bearer"
) -> tuple[SecurityPlugin, ec.EllipticCurvePrivateKey]:
    """Return a SecurityPlugin verifying both JWKS and HMAC bearer tokens, with the JWKS private key."""
    verifier, jwks_key = _es256_jwks_verifier()
    config = SecurityConfig(jwt_issuer=_JWT_ISSUER, jwt_audience="orders-api", exclude_paths=exclude_paths)
    hmac_guard = JWTAuthGuard(_JWT_SECRET, scheme=hmac_scheme)
    return SecurityPlugin(config, jwks=verifier, jwt_auth=hmac_guard), jwks_key


@pytest.mark.parametrize(
    "build_token",
    [
        pytest.param(_hmac_token_for_alice, id="hs256-token-verified-by-hmac-guard"),
        pytest.param(_jwks_token_for_alice, id="es256-token-verified-by-jwks"),
    ],
)
@pytest.mark.anyio
async def test_security_plugin_jwks_with_hmac_guard_accepts_tokens_from_either_source(build_token: Any) -> None:
    """With jwks and jwt_auth both configured, a token the JWKS verifier rejects is tried against the HMAC guard."""
    plugin, jwks_key = _jwks_and_hmac_plugin()
    headers = [("authorization", f"Bearer {build_token(jwks_key)}")]
    request = Request.from_parts("GET", "/whoami", b"", headers=headers)
    assert await _subject_route(plugin).invoker(request) == {"subject": "alice"}


@pytest.mark.parametrize(
    "build_token",
    [
        pytest.param(_hmac_token_under_another_secret, id="hs256-token-under-another-secret"),
        pytest.param(_jwks_token_under_another_key, id="es256-token-under-another-key"),
        pytest.param(_jwks_token_for_another_audience, id="es256-token-for-another-audience"),
    ],
)
@pytest.mark.anyio
async def test_security_plugin_jwks_with_hmac_guard_rejects_token_neither_source_verifies(build_token: Any) -> None:
    """A bearer token rejected by both the JWKS verifier and the HMAC guard gets a 401 with a Bearer challenge."""
    plugin, jwks_key = _jwks_and_hmac_plugin()
    headers = [("authorization", f"Bearer {build_token(jwks_key)}")]
    request = Request.from_parts("GET", "/whoami", b"", headers=headers)
    with pytest.raises(NotAuthorizedException) as exc_info:
        await _subject_route(plugin).invoker(request)
    assert exc_info.value.status_code == 401
    assert exc_info.value.headers == {"WWW-Authenticate": "Bearer"}


@pytest.mark.anyio
async def test_security_plugin_jwks_rejection_stands_when_hmac_guard_reads_another_scheme() -> None:
    """A bearer token the JWKS verifier rejects stays a 401 when the HMAC guard only reads another scheme."""
    plugin, jwks_key = _jwks_and_hmac_plugin(hmac_scheme="Token")
    headers = [("authorization", f"Bearer {_jwks_token_for_another_audience(jwks_key)}")]
    request = Request.from_parts("GET", "/whoami", b"", headers=headers)
    with pytest.raises(NotAuthorizedException) as exc_info:
        await _subject_route(plugin).invoker(request)
    assert exc_info.value.status_code == 401
    assert exc_info.value.headers == {"WWW-Authenticate": "Bearer"}


@pytest.mark.anyio
async def test_security_plugin_jwks_with_hmac_guard_is_anonymous_for_bad_token_on_excluded_path() -> None:
    """On an excluded path a token neither source verifies downgrades the request to anonymous."""
    plugin, jwks_key = _jwks_and_hmac_plugin(exclude_paths=("/health",))
    headers = [("authorization", f"Bearer {_hmac_token_under_another_secret(jwks_key)}")]
    request = Request.from_parts("GET", "/health", b"", headers=headers)
    assert await _subject_route(plugin, "/health").invoker(request) == {"subject": None}


@pytest.mark.parametrize(
    "claims",
    [
        pytest.param(_JWT_CLAIMS, id="configured-issuer-and-audience"),
        pytest.param({**_JWT_CLAIMS, "aud": ["reports-api", "orders-api"]}, id="audience-list-with-match"),
    ],
)
@pytest.mark.anyio
async def test_security_plugin_applies_config_issuer_and_audience_to_caller_supplied_jwks_verifier(
    claims: dict[str, Any],
) -> None:
    """SecurityConfig issuer and audience admit matching tokens from a JWKS verifier that checks neither itself."""
    verifier, jwks_key = _es256_jwks_verifier(issuer=None, audience=None)
    plugin = SecurityPlugin(SecurityConfig(jwt_issuer=_JWT_ISSUER, jwt_audience="orders-api"), jwks=verifier)
    headers = [("authorization", f"Bearer {_es256_token(claims, jwks_key)}")]
    request = Request.from_parts("GET", "/whoami", b"", headers=headers)
    assert await _subject_route(plugin).invoker(request) == {"subject": "alice"}


@pytest.mark.parametrize(
    "claims",
    [
        pytest.param({**_JWT_CLAIMS, "aud": "billing-api"}, id="another-audience"),
        pytest.param({"sub": "alice", "iss": _JWT_ISSUER}, id="missing-audience"),
        pytest.param({**_JWT_CLAIMS, "iss": "https://evil.example.test"}, id="another-issuer"),
        pytest.param({"sub": "alice", "aud": "orders-api"}, id="missing-issuer"),
    ],
)
@pytest.mark.anyio
async def test_security_plugin_rejects_jwks_token_outside_config_issuer_and_audience(claims: dict[str, Any]) -> None:
    """A validly signed JWKS token for another issuer or audience than SecurityConfig names gets a 401."""
    verifier, jwks_key = _es256_jwks_verifier(issuer=None, audience=None)
    plugin = SecurityPlugin(SecurityConfig(jwt_issuer=_JWT_ISSUER, jwt_audience="orders-api"), jwks=verifier)
    headers = [("authorization", f"Bearer {_es256_token(claims, jwks_key)}")]
    request = Request.from_parts("GET", "/whoami", b"", headers=headers)
    with pytest.raises(NotAuthorizedException) as exc_info:
        await _subject_route(plugin).invoker(request)
    assert exc_info.value.status_code == 401
    assert exc_info.value.headers == {"WWW-Authenticate": "Bearer"}


@pytest.mark.parametrize(
    ("plugin_owned", "expected_closes"),
    [pytest.param(True, 1, id="built-from-jwks-config"), pytest.param(False, 0, id="caller-supplied-verifier")],
)
@pytest.mark.anyio
async def test_security_plugin_closes_only_the_jwks_verifier_it_built(
    plugin_owned: bool, expected_closes: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Shutdown closes a JWKSVerifier built from JWKSConfig and leaves a caller-supplied verifier open."""
    closed: list[JWKSVerifier] = []

    async def record_aclose(verifier: JWKSVerifier) -> None:
        closed.append(verifier)

    monkeypatch.setattr(JWKSVerifier, "aclose", record_aclose)
    jwks_config = JWKSConfig(jwks_url="https://idp.example.test/.well-known/jwks.json")
    plugin = SecurityPlugin(jwks=jwks_config if plugin_owned else JWKSVerifier(jwks_config))
    app = Vertebra(plugins=[plugin])
    await app.shutdown()
    assert closed == [plugin.jwks_verifier] * expected_closes


def _context_route(plugin: SecurityPlugin) -> Any:
    """Return the compiled spec of a GET route reporting the request SecurityContext."""
    app = Vertebra(plugins=[plugin])

    @app.get("/context")
    def read_context(sec_ctx: TypeDependency[SecurityContext]) -> dict[str, Any]:
        return {
            "subject": sec_ctx.principal.subject if sec_ctx.principal is not None else None,
            "client_ip": sec_ctx.client_ip,
            "headers": sec_ctx.headers,
        }

    return compile_handler_spec(app._handlers[_make_handler_id("GET", "/context")])


def test_security_plugin_without_auth_source_builds_context_without_reading_the_request() -> None:
    """With no authentication source the SecurityContext carries no request headers and no forwarded address."""
    headers = [("x-forwarded-for", "203.0.113.7"), ("authorization", "Bearer opaque")]
    request = Request.from_parts("GET", "/context", b"", headers=headers)
    assert _context_route(SecurityPlugin()).invoker(request) == {
        "subject": None,
        "client_ip": "127.0.0.1",
        "headers": {},
    }


@pytest.mark.parametrize(
    ("rate_limit", "forwarded", "expected_ip"),
    [
        pytest.param(None, ["198.51.100.9, 203.0.113.7"], "203.0.113.7", id="nearest-proxy-hop-by-default"),
        pytest.param(None, ["198.51.100.9", "203.0.113.7"], "203.0.113.7", id="hop-on-a-second-field-line"),
        pytest.param(
            RateLimitConfig(trusted_proxy_hops=2),
            ["198.51.100.9, 203.0.113.7, 10.0.0.1"],
            "203.0.113.7",
            id="rate-limit-trusted-hops",
        ),
        pytest.param(RateLimitConfig(trusted_proxy_hops=2), ["203.0.113.7"], "127.0.0.1", id="fewer-hops-than-trusted"),
        pytest.param(None, [], "127.0.0.1", id="header-absent"),
    ],
)
def test_security_plugin_with_auth_source_puts_headers_and_trusted_client_address_on_context(
    rate_limit: RateLimitConfig | None, forwarded: list[str], expected_ip: str
) -> None:
    """With an authentication source the SecurityContext holds lowercase headers and the trusted forwarded hop."""
    plugin = SecurityPlugin(SecurityConfig(rate_limit=rate_limit), jwt_auth=JWTAuthGuard(_JWT_SECRET))
    authorization = f"Bearer {_hs256_token({'sub': 'alice'})}"
    headers = [("Authorization", authorization), *(("X-Forwarded-For", value) for value in forwarded)]
    payload = _context_route(plugin).invoker(Request.from_parts("GET", "/context", b"", headers=headers))
    assert payload["subject"] == "alice"
    assert payload["client_ip"] == expected_ip
    assert payload["headers"]["authorization"] == authorization
    assert sorted(payload["headers"]) == (["authorization", "x-forwarded-for"] if forwarded else ["authorization"])


class _StubIapSource:
    """IAP identity source accepting exactly one assertion value and recording the threads that call it."""

    def __init__(self) -> None:
        self.resolve_threads: list[int] = []

    def resolve(self, request: Any) -> CallerIdentity | None:
        self.resolve_threads.append(threading.get_ident())
        if request.headers.get("x-goog-iap-jwt-assertion") != "good-assertion":
            return None
        return CallerIdentity(user_id="user-1", email="user@example.test", roles=("viewer",), auth_scheme="iap")


def _iap_route(plugin: SecurityPlugin) -> Any:
    """Return the compiled spec of a GET route reporting the IAP-derived Principal."""
    app = Vertebra(plugins=[plugin])

    @app.get("/iap-me")
    def iap_me(principal: TypeDependency[Principal | None]) -> dict[str, Any]:
        return {
            "subject": principal.subject if principal is not None else None,
            "email": principal.email if principal is not None else None,
            "roles": sorted(principal.roles) if principal is not None else [],
        }

    return compile_handler_spec(app._handlers[_make_handler_id("GET", "/iap-me")])


@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        pytest.param(
            [("x-goog-iap-jwt-assertion", "good-assertion")],
            {"subject": "user-1", "email": "user@example.test", "roles": ["viewer"]},
            id="valid-assertion",
        ),
        pytest.param([], {"subject": None, "email": None, "roles": []}, id="no-assertion-is-anonymous"),
    ],
)
def test_security_plugin_iap_source_populates_principal(
    headers: list[tuple[str, str]], expected: dict[str, Any]
) -> None:
    """A verified IAP assertion becomes the request Principal; a request without the header stays anonymous."""
    spec = _iap_route(SecurityPlugin(iap_source=_StubIapSource()))
    assert spec.invoker(Request.from_parts("GET", "/iap-me", b"", headers=headers)) == expected


def test_security_plugin_iap_rejects_invalid_assertion_and_configures_iap() -> None:
    """An unverifiable IAP assertion is a 401, and SecurityConfig.iap wires an IAP identity source."""
    spec = _iap_route(SecurityPlugin(iap_source=_StubIapSource()))
    forged = Request.from_parts("GET", "/iap-me", b"", headers=[("x-goog-iap-jwt-assertion", "forged")])
    with pytest.raises(NotAuthorizedException) as exc_info:
        spec.invoker(forged)
    assert exc_info.value.status_code == 401
    configured = SecurityPlugin(SecurityConfig(iap=IapConfig(audience="/projects/12345/global/backendServices/67890")))
    assert configured.iap_source is not None
    configured_spec = _iap_route(configured)
    with pytest.raises(NotAuthorizedException) as configured_exc:
        configured_spec.invoker(forged)
    assert configured_exc.value.status_code == 401


@pytest.mark.anyio
async def test_security_plugin_async_context_verifies_iap_assertion_on_a_worker_thread() -> None:
    """With a JWKS verifier configured, the IAP source runs on a worker thread instead of the event loop thread."""
    source = _StubIapSource()
    verifier, _ = _es256_jwks_verifier()
    spec = _subject_route(SecurityPlugin(jwks=verifier, iap_source=source))
    headers = [("x-goog-iap-jwt-assertion", "good-assertion")]
    assert await spec.invoker(Request.from_parts("GET", "/whoami", b"", headers=headers)) == {"subject": "user-1"}
    assert len(source.resolve_threads) == 1
    assert source.resolve_threads[0] != threading.get_ident()


def test_security_plugin_instance_on_two_apps_enforces_one_limiter_and_csrf_middleware() -> None:
    """A SecurityPlugin registered on two apps exposes and enforces the same RateLimitGuard and CsrfMiddleware on both."""
    plugin = SecurityPlugin(
        SecurityConfig(
            csrf=CsrfConfig(secret=_CSRF_SECRET),
            rate_limit=RateLimitConfig(requests_per_window=2, window_seconds=60),
        )
    )
    first_app = Vertebra(plugins=[plugin])
    second_app = Vertebra(plugins=[plugin])
    first_spec = _status_route(first_app, "POST", "/submit")
    second_spec = _status_route(second_app, "POST", "/submit")

    assert plugin.rate_limiter is not None
    assert plugin.csrf_middleware is not None
    assert first_app.state["rate_limiter"] is plugin.rate_limiter
    assert second_app.state["rate_limiter"] is plugin.rate_limiter
    assert first_app.state["csrf_middleware"] is plugin.csrf_middleware
    assert second_app.state["csrf_middleware"] is plugin.csrf_middleware

    token = plugin.csrf_middleware.generate_token()
    headers = [("x-csrf-token", token), ("cookie", f"vtb_csrf={token}"), ("x-forwarded-for", "203.0.113.7")]
    request = Request.from_parts("POST", "/submit", b"{}", headers=headers)
    assert first_spec.invoker(request) == {"status": "ok"}
    assert second_spec.invoker(request) == {"status": "ok"}
    with pytest.raises(TooManyRequestsException):
        first_spec.invoker(request)


def _ec_pair(kid: str = "ec-1") -> tuple[Any, dict[str, Any]]:
    private_key = ec.generate_private_key(ec.SECP256R1())
    jwk = json.loads(ECAlgorithm.to_jwk(private_key.public_key()))
    jwk.update(kid=kid, alg="ES256", use="sig")
    return private_key, jwk


@pytest.mark.anyio
async def test_multi_iap_and_no_credentials_fallthrough() -> None:
    """Multiple IAP mechanisms resolve by header and fall through on NoCredentials or empty optional subject."""
    ec_priv_a, ec_jwk_a = _ec_pair("iap-a")
    ec_priv_b, ec_jwk_b = _ec_pair("iap-b")
    now = int(time.time())
    hmac_secret = b"shared-hmac-secret-32-bytes-long"

    cfg = SecurityConfig(
        iap=(
            IapConfig(
                name="proxy-a",
                header_name="x-proxy-a-jwt",
                issuer="https://proxy-a.example.com",
                audience=RequestPathAudience("https://svc.example.com"),
                jwks={"keys": [ec_jwk_a]},
                subject_required=False,
            ),
            IapConfig(
                name="proxy-b",
                header_name="x-proxy-b-jwt",
                issuer=IAP_ISSUER,
                audience="/projects/12345/global/backendServices/67890",
                jwks={"keys": [ec_jwk_b]},
            ),
        )
    )
    plugin = SecurityPlugin(cfg, jwt_auth=JWTAuthGuard(hmac_secret, audience="svc"))

    empty_sub_token_a = pyjwt.encode(
        {"iss": "https://proxy-a.example.com", "aud": "https://svc.example.com/mcp", "iat": now, "exp": now + 120},
        ec_priv_a,
        algorithm="ES256",
        headers={"kid": "iap-a"},
    )
    valid_token_b = pyjwt.encode(
        {
            "iss": IAP_ISSUER,
            "aud": "/projects/12345/global/backendServices/67890",
            "sub": "user-from-b",
            "email": "b@example.com",
            "iat": now,
            "exp": now + 120,
        },
        ec_priv_b,
        algorithm="ES256",
        headers={"kid": "iap-b"},
    )
    bearer_tok = pyjwt.encode(
        {"sub": "bearer-user", "aud": "svc", "exp": now + 120},
        hmac_secret,
        algorithm="HS256",
    )

    principal_from_b = await plugin._resolve_principal_async(
        {"x-proxy-a-jwt": empty_sub_token_a, "x-proxy-b-jwt": valid_token_b},
        excluded=False,
        raw_path="/mcp?x=1",
    )
    assert principal_from_b is not None
    assert principal_from_b.subject == "user-from-b"

    principal_from_bearer = await plugin._resolve_principal_async(
        {"x-proxy-a-jwt": empty_sub_token_a, "authorization": f"Bearer {bearer_tok}"},
        excluded=False,
        raw_path="/mcp",
    )
    assert principal_from_bearer is not None
    assert principal_from_bearer.subject == "bearer-user"

    with pytest.raises(NotAuthorizedException):
        await plugin._resolve_principal_async(
            {"x-proxy-b-jwt": "not-a-valid-jwt", "authorization": f"Bearer {bearer_tok}"},
            excluded=False,
            raw_path="/mcp",
        )

    class _FallthroughSource:
        header_name = "x-custom-jwt"

        def resolve(self, _request: IdentityRequest) -> CallerIdentity | None:
            raise NoCredentials

    custom_plugin = SecurityPlugin(iap_source=_FallthroughSource(), jwt_auth=JWTAuthGuard(hmac_secret, audience="svc"))
    resolved = custom_plugin._resolve_principal_sync(
        {"x-custom-jwt": "empty", "authorization": f"Bearer {bearer_tok}"},
        excluded=False,
    )
    assert resolved is not None
    assert resolved.subject == "bearer-user"


def test_lowered_headers_duplicate_iap_rejected_by_plugin() -> None:
    """Duplicate IAP assertion headers carried on a native Request fail closed with 401."""
    ec_priv, ec_jwk = _ec_pair("dup-1")
    now = int(time.time())
    tok = pyjwt.encode(
        {"iss": IAP_ISSUER, "aud": "https://svc.example.com/mcp", "sub": "u", "iat": now, "exp": now + 60},
        ec_priv,
        algorithm="ES256",
        headers={"kid": "dup-1"},
    )
    plugin = SecurityPlugin(
        SecurityConfig(iap=IapConfig(audience="https://svc.example.com/mcp", jwks={"keys": [ec_jwk]}))
    )
    headers = LoweredHeaders.from_pairs(
        [("x-goog-iap-jwt-assertion", tok), ("x-goog-iap-jwt-assertion", tok)],
        lowered=True,
    )
    with pytest.raises(NotAuthorizedException):
        plugin._resolve_principal_sync(headers, excluded=False)


def test_security_plugin_precomputes_exclude_patterns_once() -> None:
    """SecurityPlugin enforces global and per-guard exclude patterns across normalized request paths."""
    cfg = SecurityConfig(
        exclude_paths=("/healthz", "/public/*"),
        csrf=CsrfConfig(secret="csrf-secret", exclude_paths=("/webhook/",)),
        rate_limit=RateLimitConfig(requests_per_window=1, window_seconds=60, exclude_paths=("/metrics",)),
    )
    plugin = SecurityPlugin(cfg, jwt_auth=JWTAuthGuard(b"shared-hmac-secret-32-bytes-long"))

    assert plugin.rate_limiter is not None
    assert cfg.rate_limit is not None
    assert plugin.csrf_middleware is not None
    rate_guard = plugin._make_rate_limit_guard(
        plugin.rate_limiter,
        cfg.rate_limit,
        plugin._rate_limit_exclude_patterns,
    )
    csrf_guard = plugin._make_csrf_guard(plugin.csrf_middleware, plugin._csrf_exclude_patterns)
    ctx_provider = plugin._make_sync_context_provider()

    public_req = Request.from_parts(
        "POST",
        "//public/docs/",
        b"",
        headers=[("authorization", "Bearer invalid-token"), ("x-forwarded-for", "10.0.0.1")],
    )
    assert rate_guard(public_req) is True
    assert rate_guard(public_req) is True
    assert csrf_guard(public_req) is True
    assert ctx_provider(public_req).principal is None

    metrics_req = Request.from_parts(
        "POST",
        "//metrics/.",
        b"",
        headers=[("authorization", "Bearer invalid-token"), ("x-forwarded-for", "10.0.0.2")],
    )
    assert rate_guard(metrics_req) is True
    assert rate_guard(metrics_req) is True
    with pytest.raises(PermissionDeniedError):
        csrf_guard(metrics_req)
    with pytest.raises(NotAuthorizedException):
        ctx_provider(metrics_req)

    webhook_req = Request.from_parts(
        "POST",
        "//webhook/",
        b"",
        headers=[("x-forwarded-for", "10.0.0.3")],
    )
    assert csrf_guard(webhook_req) is True
    assert rate_guard(webhook_req) is True
    with pytest.raises(TooManyRequestsException):
        rate_guard(webhook_req)

    traversal_req = Request.from_parts(
        "POST",
        "/public/../admin",
        b"",
        headers=[("authorization", "Bearer invalid-token"), ("x-forwarded-for", "10.0.0.4")],
    )
    assert rate_guard(traversal_req) is True
    with pytest.raises(TooManyRequestsException):
        rate_guard(traversal_req)
    with pytest.raises(PermissionDeniedError):
        csrf_guard(traversal_req)
    with pytest.raises(NotAuthorizedException):
        ctx_provider(traversal_req)


@pytest.mark.parametrize("bad_token_cookies", ["invalid", 123, {"access_cookie_name": "a"}])
def test_security_config_rejects_invalid_token_cookies(bad_token_cookies: Any) -> None:
    """SecurityConfig rejects non-TokenCookieConfig values with ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="token_cookies"):
        SecurityConfig(token_cookies=bad_token_cookies)


@pytest.mark.anyio
async def test_security_plugin_token_cookies_properties_di_and_lazy_config_imports() -> None:
    """SecurityPlugin exposes token_cookies/mechanisms properties, registers DI, and avoids eager store imports."""
    token_cookies = TokenCookieConfig(
        access_cookie_name="vtb_access",
        refresh_cookie_name="vtb_refresh",
        secure=False,
        allow_insecure=True,
    )
    plugin = SecurityPlugin(
        SecurityConfig(token_cookies=token_cookies),
        jwt_auth=JWTAuthGuard(_JWT_SECRET, issuer=_JWT_ISSUER, audience="orders-api"),
    )
    assert plugin.token_cookies is token_cookies
    assert isinstance(plugin.mechanisms, tuple)
    mech_map = {mech.name: mech for mech in plugin.mechanisms}
    assert tuple(mech_map) == ("bearer", "jwt_cookie")
    cookie_mech = mech_map["jwt_cookie"]
    assert cookie_mech.session_capable is True
    assert cookie_mech.header_credential is False
    assert cookie_mech.participates_by_default is True
    assert cookie_mech.security_scheme_name == "CookieJWTAuth"
    assert cookie_mech.security_scheme_in == "cookie"
    assert cookie_mech.security_scheme == {
        "type": "apiKey",
        "in": "cookie",
        "name": "vtb_access",
    }

    app = Vertebra(plugins=[plugin])
    assert app.state["token_cookies"] is token_cookies
    assert TokenCookieConfig in app.dependencies
    async with DIContext(
        app.dependency_registry,
        "request",
        parent=app.dependency_context,
        allow_lazy_seeds=True,
    ) as req_ctx:
        resolved = await req_ctx.solve(TokenCookieConfig)
        assert resolved is token_cookies

    source_root = str(Path(str(security_config_mod.__file__)).parents[3])
    probe_env = {**os.environ, "PYTHONPATH": os.pathsep.join(filter(None, (source_root, os.environ.get("PYTHONPATH"))))}
    probe = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, vertebra.framework.security._config; "
                "forbidden = ("
                "'vertebra.framework.security.refresh_tokens', "
                "'vertebra.framework.security._refresh_stores', "
                "'vertebra.framework.stores'"
                "); "
                "loaded = [m for m in forbidden if m in sys.modules]; "
                "assert not loaded, loaded; "
                "import vertebra.framework.security.plugin; "
                "forbidden = ("
                "'vertebra.framework.security.refresh_tokens', "
                "'vertebra.framework.security._refresh_stores', "
                "'vertebra.framework.security._token_endpoints'"
                "); "
                "loaded = [m for m in forbidden if m in sys.modules]; "
                "assert not loaded, loaded"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
        env=probe_env,
    )
    assert probe.returncode == 0, probe.stderr


_TOKEN_COOKIES = TokenCookieConfig(
    access_cookie_name="vtb_access",
    refresh_cookie_name="vtb_refresh",
    secure=False,
    allow_insecure=True,
)


def _token_pair_service(
    *,
    cookie_config: TokenCookieConfig | None = None,
    revocation_store: MemoryAccessTokenRevocationStore | None = None,
    epoch_store: MemorySecurityEpochStore | None = None,
) -> TokenPairService:
    issuer = LocalAccessTokenIssuer(KeyRing(_JWT_SECRET.encode()), issuer=_JWT_ISSUER, audience="orders-api")
    refresh_service = RefreshTokenService(MemoryRefreshTokenStore(), epoch_store=epoch_store)
    return TokenPairService(issuer, refresh_service, cookie_config=cookie_config, revocation_store=revocation_store)


@pytest.mark.anyio
async def test_security_plugin_token_pairs_registers_providers_without_routes() -> None:
    """token_pairs alone registers the service, refresh service, and store in DI and state on every app, without routes."""
    service = _token_pair_service()
    plugin = SecurityPlugin(jwt_auth=JWTAuthGuard(_JWT_SECRET), token_pairs=service)
    assert plugin.token_pairs is service

    for app in (Vertebra(plugins=[plugin]), Vertebra(plugins=[plugin])):
        assert app.state["token_pairs"] is service
        assert app.state["refresh_tokens"] is service.refresh_service
        assert app.state["refresh_token_store"] is service.refresh_service.store
        assert not [route for route in app.routes if route.path in {"/auth/refresh", "/auth/logout"}]
        async with DIContext(
            app.dependency_registry,
            "request",
            parent=app.dependency_context,
            allow_lazy_seeds=True,
        ) as req_ctx:
            assert await req_ctx.solve(TokenPairService) is service
            assert await req_ctx.solve(RefreshTokenService) is service.refresh_service
            assert await req_ctx.solve(RefreshTokenStore) is service.refresh_service.store

    assert SecurityPlugin().token_pairs is None


def _inconsistent_routes_without_pairs() -> SecurityPlugin:
    return SecurityPlugin(jwt_auth=JWTAuthGuard(_JWT_SECRET), token_routes=TokenRouteConfig())


def _inconsistent_cookie_config_without_security_cookies() -> SecurityPlugin:
    return SecurityPlugin(
        jwt_auth=JWTAuthGuard(_JWT_SECRET), token_pairs=_token_pair_service(cookie_config=_TOKEN_COOKIES)
    )


def _inconsistent_cookie_config_differs() -> SecurityPlugin:
    other_cookies = TokenCookieConfig(
        access_cookie_name="other_access",
        refresh_cookie_name="other_refresh",
        secure=False,
        allow_insecure=True,
    )
    return SecurityPlugin(
        SecurityConfig(token_cookies=other_cookies),
        jwt_auth=JWTAuthGuard(_JWT_SECRET),
        token_pairs=_token_pair_service(cookie_config=_TOKEN_COOKIES),
    )


def _inconsistent_cookie_routes_without_csrf() -> SecurityPlugin:
    return SecurityPlugin(
        SecurityConfig(token_cookies=_TOKEN_COOKIES),
        jwt_auth=JWTAuthGuard(_JWT_SECRET),
        token_pairs=_token_pair_service(cookie_config=_TOKEN_COOKIES),
        token_routes=TokenRouteConfig(),
    )


def _inconsistent_guard_store_differs() -> SecurityPlugin:
    return SecurityPlugin(
        jwt_auth=JWTAuthGuard(_JWT_SECRET, revocation=MemoryAccessTokenRevocationStore()),
        token_pairs=_token_pair_service(revocation_store=MemoryAccessTokenRevocationStore()),
    )


def _inconsistent_config_store_differs() -> SecurityPlugin:
    return SecurityPlugin(
        SecurityConfig(revocation_store=MemoryAccessTokenRevocationStore()),
        jwt_auth=JWTAuthGuard(_JWT_SECRET),
        token_pairs=_token_pair_service(revocation_store=MemoryAccessTokenRevocationStore()),
    )


def _inconsistent_verifier_without_store() -> SecurityPlugin:
    return SecurityPlugin(
        jwt_auth=JWTAuthGuard(_JWT_SECRET),
        token_pairs=_token_pair_service(revocation_store=MemoryAccessTokenRevocationStore()),
    )


def _inconsistent_epoch_store_without_config() -> SecurityPlugin:
    return SecurityPlugin(
        jwt_auth=JWTAuthGuard(_JWT_SECRET),
        token_pairs=_token_pair_service(epoch_store=MemorySecurityEpochStore()),
    )


def _inconsistent_epoch_store_differs() -> SecurityPlugin:
    return SecurityPlugin(
        SecurityConfig(epoch_store=MemorySecurityEpochStore()),
        jwt_auth=JWTAuthGuard(_JWT_SECRET),
        token_pairs=_token_pair_service(epoch_store=MemorySecurityEpochStore()),
    )


def _cookie_routes_plugin(cookies: TokenCookieConfig, routes: TokenRouteConfig | None = None) -> SecurityPlugin:
    return SecurityPlugin(
        SecurityConfig(token_cookies=cookies, csrf=CsrfConfig(secret=_CSRF_SECRET, secure=False, allow_insecure=True)),
        jwt_auth=JWTAuthGuard(_JWT_SECRET),
        token_pairs=_token_pair_service(cookie_config=cookies),
        token_routes=routes if routes is not None else TokenRouteConfig(),
    )


def _path_cookies(*, path: str = "/", refresh_path: str | None = None) -> TokenCookieConfig:
    return TokenCookieConfig(
        access_cookie_name="vtb_access",
        refresh_cookie_name="vtb_refresh",
        secure=False,
        allow_insecure=True,
        path=path,
        refresh_path=refresh_path,
    )


def _inconsistent_routes_with_security_cookies_but_bearer_service() -> SecurityPlugin:
    return SecurityPlugin(
        SecurityConfig(
            token_cookies=_TOKEN_COOKIES,
            csrf=CsrfConfig(secret=_CSRF_SECRET, secure=False, allow_insecure=True),
        ),
        jwt_auth=JWTAuthGuard(_JWT_SECRET),
        token_pairs=_token_pair_service(),
        token_routes=TokenRouteConfig(),
    )


def _inconsistent_refresh_cookie_scoped_to_refresh_path() -> SecurityPlugin:
    return _cookie_routes_plugin(_path_cookies(refresh_path="/auth/refresh"))


def _inconsistent_refresh_cookie_partial_segment() -> SecurityPlugin:
    return _cookie_routes_plugin(_path_cookies(refresh_path="/auth/ref"))


def _inconsistent_refresh_cookie_outside_custom_paths() -> SecurityPlugin:
    return _cookie_routes_plugin(
        _path_cookies(refresh_path="/auth"),
        TokenRouteConfig(refresh_path="/session/refresh", logout_path="/session/logout"),
    )


def _inconsistent_access_cookie_misses_logout() -> SecurityPlugin:
    return _cookie_routes_plugin(_path_cookies(path="/api", refresh_path="/auth"))


def _inconsistent_routes_without_verifier() -> SecurityPlugin:
    return SecurityPlugin(token_pairs=_token_pair_service(), token_routes=TokenRouteConfig())


@pytest.mark.parametrize(
    ("build", "match"),
    [
        pytest.param(
            _inconsistent_routes_without_pairs, "token_routes requires token_pairs", id="routes-without-pairs"
        ),
        pytest.param(
            _inconsistent_cookie_config_without_security_cookies,
            "cookie_config must equal SecurityConfig.token_cookies",
            id="cookie-config-without-security-cookies",
        ),
        pytest.param(
            _inconsistent_cookie_config_differs,
            "cookie_config must equal SecurityConfig.token_cookies",
            id="cookie-config-differs",
        ),
        pytest.param(_inconsistent_cookie_routes_without_csrf, "CsrfConfig", id="cookie-routes-without-csrf"),
        pytest.param(_inconsistent_guard_store_differs, "revocation store mismatch", id="guard-store-differs"),
        pytest.param(_inconsistent_config_store_differs, "revocation store mismatch", id="config-store-differs"),
        pytest.param(_inconsistent_verifier_without_store, "ignores logout revocations", id="verifier-without-store"),
        pytest.param(_inconsistent_epoch_store_without_config, "epoch store mismatch", id="epoch-store-without-config"),
        pytest.param(_inconsistent_epoch_store_differs, "epoch store mismatch", id="epoch-store-differs"),
        pytest.param(_inconsistent_routes_without_verifier, "access-token verifier", id="routes-without-verifier"),
        pytest.param(
            _inconsistent_routes_with_security_cookies_but_bearer_service,
            "cookie_config must equal SecurityConfig.token_cookies",
            id="routes-with-security-cookies-but-bearer-service",
        ),
        pytest.param(
            _inconsistent_refresh_cookie_scoped_to_refresh_path,
            "refresh cookie path '/auth/refresh' does not cover token_routes path '/auth/logout'",
            id="refresh-cookie-misses-logout",
        ),
        pytest.param(
            _inconsistent_refresh_cookie_partial_segment,
            "refresh cookie path '/auth/ref' does not cover token_routes path '/auth/refresh'",
            id="refresh-cookie-partial-segment",
        ),
        pytest.param(
            _inconsistent_refresh_cookie_outside_custom_paths,
            "refresh cookie path '/auth' does not cover token_routes path '/session/refresh'",
            id="refresh-cookie-outside-custom-paths",
        ),
        pytest.param(
            _inconsistent_access_cookie_misses_logout,
            "access cookie path '/api' does not cover token_routes logout path '/auth/logout'",
            id="access-cookie-misses-logout",
        ),
    ],
)
def test_security_plugin_token_pairs_rejects_inconsistent_config(
    build: Callable[[], SecurityPlugin], match: str
) -> None:
    """SecurityPlugin rejects token-pair wiring whose cookies or stores differ from what the verifiers read."""
    with pytest.raises(ImproperConfigurationError, match=match):
        build()


def test_security_plugin_token_pairs_accepts_store_held_by_guard() -> None:
    """A service revocation store that is the guard's own store passes when SecurityConfig has no store."""
    shared_store = MemoryAccessTokenRevocationStore()
    shared_epochs = MemorySecurityEpochStore()
    service = _token_pair_service(
        cookie_config=_TOKEN_COOKIES,
        revocation_store=shared_store,
        epoch_store=shared_epochs,
    )
    plugin = SecurityPlugin(
        SecurityConfig(
            token_cookies=_TOKEN_COOKIES,
            epoch_store=shared_epochs,
            csrf=CsrfConfig(secret=_CSRF_SECRET, secure=False, allow_insecure=True),
        ),
        jwt_auth=JWTAuthGuard(_JWT_SECRET, revocation=shared_store),
        token_pairs=service,
        token_routes=TokenRouteConfig(),
    )
    assert plugin.token_pairs is service


@pytest.mark.parametrize(
    ("cookies", "routes"),
    [
        pytest.param(_path_cookies(refresh_path="/auth"), TokenRouteConfig(), id="refresh-cookie-on-parent"),
        pytest.param(_path_cookies(refresh_path="/auth/"), TokenRouteConfig(), id="refresh-cookie-on-parent-slash"),
        pytest.param(
            _path_cookies(refresh_path="/auth/refresh"),
            TokenRouteConfig(logout_path=None),
            id="refresh-cookie-on-endpoint-without-logout",
        ),
        pytest.param(_path_cookies(path="/auth"), TokenRouteConfig(), id="both-cookies-on-parent"),
    ],
)
def test_security_plugin_token_routes_accept_cookie_paths_covering_endpoints(
    cookies: TokenCookieConfig, routes: TokenRouteConfig
) -> None:
    """Cookie paths that path-match every endpoint that reads them pass construction."""
    assert _cookie_routes_plugin(cookies, routes).token_pairs is not None


def test_security_plugin_token_routes_reject_occupied_path() -> None:
    """An application POST route at an endpoint path fails app construction and names the path."""

    @post("/auth/refresh", auth=public())
    def app_refresh() -> dict[str, bool]:
        return {"ok": True}

    plugin = SecurityPlugin(
        jwt_auth=JWTAuthGuard(_JWT_SECRET),
        token_pairs=_token_pair_service(),
        token_routes=TokenRouteConfig(),
    )
    with pytest.raises(ImproperConfigurationError, match="/auth/refresh"):
        Vertebra(route_handlers=[app_refresh], plugins=[plugin])


@pytest.mark.parametrize(
    ("method", "path", "mode", "expected_status", "expected_mechanism"),
    [
        ("GET", "/me", "cookie", 200, "jwt_cookie"),
        ("GET", "/me", "bearer", 200, "bearer"),
        ("POST", "/action", "cookie", 200, "jwt_cookie"),
        ("GET", "/cookie-only", "cookie", 200, "jwt_cookie"),
        ("GET", "/cookie-only", "bearer", 401, None),
        ("GET", "/bearer-only", "bearer", 200, "bearer"),
        ("GET", "/bearer-only", "cookie", 401, None),
        ("GET", "/me", "invalid_cookie", 401, None),
    ],
)
def test_cookie_jwt_sync_hmac_and_route_policies(
    method: str,
    path: str,
    mode: str,
    expected_status: int,
    expected_mechanism: str | None,
) -> None:
    """Sync HMAC JWTAuthGuard authenticates access cookies and enforces cookie-only and bearer-only route policies."""
    token_cookies = TokenCookieConfig(
        access_cookie_name="vtb_access",
        refresh_cookie_name="vtb_refresh",
        secure=False,
        allow_insecure=True,
    )
    plugin = SecurityPlugin(
        SecurityConfig(token_cookies=token_cookies),
        jwt_auth=JWTAuthGuard(_JWT_SECRET, issuer=_JWT_ISSUER, audience="orders-api"),
    )

    @get("/me", auth=required())
    def get_me(ctx: TypeDependency[SecurityContext]) -> dict[str, Any]:
        return {
            "sub": ctx.principal.subject if ctx.principal is not None else None,
            "mechanism": ctx.evidence[0].mechanism if ctx.evidence else None,
            "slot": ctx.evidence[0].slot if ctx.evidence else None,
        }

    @post("/action", auth=required())
    def post_action(ctx: TypeDependency[SecurityContext]) -> dict[str, Any]:
        return {
            "sub": ctx.principal.subject if ctx.principal is not None else None,
            "mechanism": ctx.evidence[0].mechanism if ctx.evidence else None,
        }

    @get("/cookie-only", auth=required("jwt_cookie"))
    def cookie_only(ctx: TypeDependency[SecurityContext]) -> dict[str, Any]:
        return {
            "sub": ctx.principal.subject if ctx.principal is not None else None,
            "mechanism": ctx.evidence[0].mechanism if ctx.evidence else None,
        }

    @get("/bearer-only", auth=required("bearer"))
    def bearer_only(ctx: TypeDependency[SecurityContext]) -> dict[str, Any]:
        return {
            "sub": ctx.principal.subject if ctx.principal is not None else None,
            "mechanism": ctx.evidence[0].mechanism if ctx.evidence else None,
        }

    app = Vertebra(route_handlers=[get_me, post_action, cookie_only, bearer_only], plugins=[plugin])
    valid_token = _hs256_token(_JWT_CLAIMS)
    forged_token = _hs256_token(_JWT_CLAIMS, secret=_JWT_FORGING_SECRET)

    headers: dict[str, str] = {}
    cookies: dict[str, str] = {}
    if mode == "cookie":
        cookies["vtb_access"] = valid_token
    elif mode == "bearer":
        headers["authorization"] = f"Bearer {valid_token}"
    elif mode == "invalid_cookie":
        cookies["vtb_access"] = forged_token

    with SyncTestClient(app) as client:
        response = client.request(method, path, headers=headers, cookies=cookies)
        assert response.status_code == expected_status
        if expected_status == 200:
            payload = response.json()
            assert payload["sub"] == "alice"
            assert payload["mechanism"] == expected_mechanism
            if path == "/me" and expected_mechanism == "jwt_cookie":
                assert payload["slot"] == "cookie"


@pytest.mark.anyio
async def test_cookie_jwt_async_revocation_and_jwks() -> None:
    """Async cookie JWT verification enforces HMAC JTI revocation and verifies asymmetric JWKSVerifier cookies."""
    token_cookies = TokenCookieConfig(
        access_cookie_name="vtb_access",
        refresh_cookie_name="vtb_refresh",
        secure=False,
        allow_insecure=True,
    )
    revocation_store = MemoryAccessTokenRevocationStore()
    await revocation_store.revoke(
        "jti-revoked",
        subject="alice",
        expires_at=datetime.now(UTC) + timedelta(seconds=300),
    )

    hmac_plugin = SecurityPlugin(
        SecurityConfig(token_cookies=token_cookies, revocation_store=revocation_store),
        jwt_auth=JWTAuthGuard(_JWT_SECRET, issuer=_JWT_ISSUER, audience="orders-api"),
    )

    @get("/me", auth=required())
    async def hmac_get_me(ctx: TypeDependency[SecurityContext]) -> dict[str, Any]:
        return {
            "sub": ctx.principal.subject if ctx.principal is not None else None,
            "mechanism": ctx.evidence[0].mechanism if ctx.evidence else None,
        }

    @post("/me", auth=required())
    async def hmac_post_me(ctx: TypeDependency[SecurityContext]) -> dict[str, Any]:
        return {
            "sub": ctx.principal.subject if ctx.principal is not None else None,
            "mechanism": ctx.evidence[0].mechanism if ctx.evidence else None,
        }

    hmac_app = Vertebra(route_handlers=[hmac_get_me, hmac_post_me], plugins=[hmac_plugin])
    active_token = _hs256_token({**_JWT_CLAIMS, "jti": "jti-active"})
    revoked_token = _hs256_token({**_JWT_CLAIMS, "jti": "jti-revoked"})

    async with AsyncTestClient(hmac_app) as client:
        res_ok = await client.get("/me", cookies={"vtb_access": active_token})
        assert res_ok.status_code == 200
        assert res_ok.json() == {"sub": "alice", "mechanism": "jwt_cookie"}

        res_post = await client.post("/me", cookies={"vtb_access": active_token})
        assert res_post.status_code == 200
        assert res_post.json() == {"sub": "alice", "mechanism": "jwt_cookie"}

        res_revoked = await client.get("/me", cookies={"vtb_access": revoked_token})
        assert res_revoked.status_code == 401

        res_bad = await client.get("/me", cookies={"vtb_access": "not-a-jwt"})
        assert res_bad.status_code == 401

    verifier, private_key = _es256_jwks_verifier()
    jwks_plugin = SecurityPlugin(SecurityConfig(token_cookies=token_cookies), jwks=verifier)

    @get("/jwks-me", auth=required())
    async def jwks_get_me(ctx: TypeDependency[SecurityContext]) -> dict[str, Any]:
        return {
            "sub": ctx.principal.subject if ctx.principal is not None else None,
            "mechanism": ctx.evidence[0].mechanism if ctx.evidence else None,
            "slot": ctx.evidence[0].slot if ctx.evidence else None,
        }

    @post("/jwks-me", auth=required())
    async def jwks_post_me(ctx: TypeDependency[SecurityContext]) -> dict[str, Any]:
        return {
            "sub": ctx.principal.subject if ctx.principal is not None else None,
            "mechanism": ctx.evidence[0].mechanism if ctx.evidence else None,
        }

    jwks_app = Vertebra(route_handlers=[jwks_get_me, jwks_post_me], plugins=[jwks_plugin])
    es256_valid = _es256_token(_JWT_CLAIMS, private_key)
    es256_other = _es256_token(_JWT_CLAIMS, ec.generate_private_key(ec.SECP256R1()))

    async with AsyncTestClient(jwks_app) as client:
        res_jwks_get = await client.get("/jwks-me", cookies={"vtb_access": es256_valid})
        assert res_jwks_get.status_code == 200
        assert res_jwks_get.json() == {"sub": "alice", "mechanism": "jwt_cookie", "slot": "cookie"}

        res_jwks_post = await client.post("/jwks-me", cookies={"vtb_access": es256_valid})
        assert res_jwks_post.status_code == 200
        assert res_jwks_post.json() == {"sub": "alice", "mechanism": "jwt_cookie"}

        res_jwks_invalid = await client.get("/jwks-me", cookies={"vtb_access": es256_other})
        assert res_jwks_invalid.status_code == 401

    failing_requester = StubRequester(lambda *_: HttpResponse(503, content=b"unavailable"))
    unavailable_verifier = JWKSVerifier(
        JWKSConfig(
            jwks_url="https://idp.example.test/.well-known/jwks.json",
            issuer=_JWT_ISSUER,
            audience="orders-api",
        ),
        async_client=failing_requester,
    )
    unavailable_plugin = SecurityPlugin(
        SecurityConfig(token_cookies=token_cookies),
        jwks=unavailable_verifier,
    )

    @get("/jwks-fail-closed", auth=required())
    async def jwks_fail_closed(ctx: TypeDependency[SecurityContext]) -> dict[str, Any]:
        return {"sub": ctx.principal.subject if ctx.principal is not None else None}

    unavailable_app = Vertebra(route_handlers=[jwks_fail_closed], plugins=[unavailable_plugin])
    async with AsyncTestClient(unavailable_app) as client:
        res_unavailable = await client.get("/jwks-fail-closed", cookies={"vtb_access": es256_valid})
        assert res_unavailable.status_code == 503


@pytest.mark.anyio
async def test_cookie_jwt_direct_security_context_resolution_without_route_plan() -> None:
    """Direct sync and async SecurityContext providers authenticate access cookies without a compiled route plan."""
    token_cookies = TokenCookieConfig(
        access_cookie_name="vtb_access",
        refresh_cookie_name="vtb_refresh",
        secure=False,
        allow_insecure=True,
    )
    hmac_token = _hs256_token(_JWT_CLAIMS)
    sync_plugin = SecurityPlugin(
        SecurityConfig(token_cookies=token_cookies),
        jwt_auth=JWTAuthGuard(_JWT_SECRET, issuer=_JWT_ISSUER, audience="orders-api"),
    )
    sync_provider = sync_plugin._make_sync_context_provider()
    sync_req = Request.from_parts(
        "GET",
        "/direct",
        b"",
        headers=[("cookie", f"vtb_access={hmac_token}")],
    )
    sync_ctx = sync_provider(sync_req)
    assert sync_ctx.is_authenticated is True
    assert sync_ctx.principal is not None
    assert sync_ctx.principal.subject == "alice"
    assert len(sync_ctx.evidence) == 1
    assert sync_ctx.evidence[0].mechanism == "jwt_cookie"
    assert sync_ctx.evidence[0].slot == "cookie"

    bad_sync_req = Request.from_parts(
        "GET",
        "/direct",
        b"",
        headers=[("cookie", "vtb_access=invalid-token")],
    )
    with pytest.raises(NotAuthorizedException):
        sync_provider(bad_sync_req)

    verifier, private_key = _es256_jwks_verifier()
    es256_token = _es256_token(_JWT_CLAIMS, private_key)
    async_plugin = SecurityPlugin(
        SecurityConfig(token_cookies=token_cookies),
        jwks=verifier,
    )
    async_provider = async_plugin._make_async_context_provider()
    async_req = Request.from_parts(
        "GET",
        "/direct",
        b"",
        headers=[("cookie", f"vtb_access={es256_token}")],
    )
    async_ctx = await async_provider(async_req)
    assert async_ctx.is_authenticated is True
    assert async_ctx.principal is not None
    assert async_ctx.principal.subject == "alice"
    assert len(async_ctx.evidence) == 1
    assert async_ctx.evidence[0].mechanism == "jwt_cookie"
    assert async_ctx.evidence[0].slot == "cookie"


@pytest.mark.parametrize(
    ("send_bearer", "send_access_cookie", "send_refresh_cookie", "send_valid_csrf", "expected_status"),
    [
        (False, True, False, False, 403),
        (False, True, False, True, 200),
        (True, False, False, False, 200),
        (True, True, False, False, 403),
        (True, False, True, False, 403),
    ],
)
def test_cookie_jwt_csrf_enforcement_and_bearer_exemption(
    send_bearer: bool,
    send_access_cookie: bool,
    send_refresh_cookie: bool,
    send_valid_csrf: bool,
    expected_status: int,
) -> None:
    """Cookie-bearing unsafe POST enforces CSRF while pure Bearer with zero security cookies stays exempt."""
    token_cookies = TokenCookieConfig(
        access_cookie_name="vtb_access",
        refresh_cookie_name="vtb_refresh",
        secure=False,
        allow_insecure=True,
    )
    csrf_cfg = CsrfConfig(secret="test-token-placeholder", secure=False, allow_insecure=True)
    plugin = SecurityPlugin(
        SecurityConfig(
            csrf=csrf_cfg,
            csrf_exempt_header_credentials=True,
            token_cookies=token_cookies,
        ),
        jwt_auth=JWTAuthGuard(_JWT_SECRET, issuer=_JWT_ISSUER, audience="orders-api"),
    )

    @post("/mutate", auth=required())
    def mutate(ctx: TypeDependency[SecurityContext]) -> dict[str, Any]:
        return {"sub": ctx.principal.subject if ctx.principal is not None else None}

    app = Vertebra(route_handlers=[mutate], plugins=[plugin])
    valid_token = _hs256_token(_JWT_CLAIMS)
    assert plugin.csrf_middleware is not None
    csrf_token = plugin.csrf_middleware.generate_token()

    headers: dict[str, str] = {}
    cookies: dict[str, str] = {}
    if send_bearer:
        headers["authorization"] = f"Bearer {valid_token}"
    if send_access_cookie:
        cookies["vtb_access"] = valid_token
    if send_refresh_cookie:
        cookies["vtb_refresh"] = "test-token-placeholder"
    if send_valid_csrf:
        cookies[csrf_cfg.cookie_name] = csrf_token
        headers[csrf_cfg.header_name] = csrf_token

    with SyncTestClient(app) as client:
        response = client.post("/mutate", headers=headers, cookies=cookies)
        assert response.status_code == expected_status
        if expected_status == 200:
            assert response.json() == {"sub": "alice"}


def test_token_cookies_standalone_flushes_set_cookies_state_key() -> None:
    """SET_COOKIES_STATE_KEY flushes to Set-Cookie headers when only token_cookies is configured."""
    token_cookies = TokenCookieConfig(
        access_cookie_name="vtb_access",
        refresh_cookie_name="vtb_refresh",
        secure=False,
        allow_insecure=True,
    )
    plugin = SecurityPlugin(SecurityConfig(token_cookies=token_cookies))
    assert plugin.csrf_middleware is None
    assert plugin.config.headers is None

    @post("/issue")
    def issue(request: Request) -> dict[str, str]:
        request.state[SET_COOKIES_STATE_KEY] = [
            token_cookies.build_access_cookie_header("test-token-placeholder", max_age=300),
            token_cookies.build_refresh_cookie_header("test-token-placeholder", max_age=3600),
        ]
        return {"status": "ok"}

    app = Vertebra(route_handlers=[issue], plugins=[plugin])
    with SyncTestClient(app) as client:
        response = client.post("/issue")
        assert response.status_code == 200
        set_cookies = response.get_headers("set-cookie")
        assert len(set_cookies) == 2
        assert any(hdr.startswith("vtb_access=test-token-placeholder;") for hdr in set_cookies)
        assert any(hdr.startswith("vtb_refresh=test-token-placeholder;") for hdr in set_cookies)
