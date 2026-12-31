"""Endpoint tests for the built-in refresh and logout routes served by ``SecurityPlugin(token_routes=...)``."""

import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import jwt as pyjwt
import pytest

from tests._support.http import cleared_cookie_names, rsa_key_pair
from tests.unit._wire import StubRequester
from vertebra._vertebra import HttpResponse, Request
from vertebra.framework import Vertebra, post
from vertebra.framework.auth.local import LocalAccessTokenIssuer
from vertebra.framework.exceptions import NotAuthorizedException, ServiceUnavailableException
from vertebra.framework.security import (
    CsrfConfig,
    InvalidCredentials,
    JWTAuthGuard,
    KeyRing,
    MemoryAccessTokenRevocationStore,
    MemoryRefreshTokenStore,
    MemorySecurityEpochStore,
    OidcInvokerGuard,
    PermissionDeniedError,
    Principal,
    PublicPolicy,
    RefreshTokenConfig,
    RefreshTokenService,
    SecurityConfig,
    SecurityPlugin,
    TokenCookieConfig,
    TokenPair,
    TokenPairService,
    TokenRouteConfig,
    VerificationUnavailable,
    public,
)
from vertebra.framework.security.operations import OperationRateLimitGuard, RateLimitAttempt, RateLimitDecision
from vertebra.testing import AsyncTestClient, TestResponse
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import encode_json_bytes

_SIGNING_SECRET = b"token-endpoint-test-signing-secret-32b"
_CSRF_SECRET = "token-endpoint-test-csrf-secret-32b"
_RATE_LIMIT_PEPPER = b"token-endpoint-test-rate-limit-pepper-32"
_ISSUER = "https://auth.example.test"
_AUDIENCE = "token-endpoint-tests"
_COOKIES = TokenCookieConfig(
    access_cookie_name="vtb_access",
    refresh_cookie_name="vtb_refresh",
    secure=False,
    allow_insecure=True,
)
_UNKNOWN_TOKEN = "vtb_rt_unknown-token-placeholder"


class _Clock:
    """Mutable UTC clock shared by the issuer and refresh services."""

    def __init__(self) -> None:
        self.now = datetime.now(UTC)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, delta: timedelta) -> None:
        self.now += delta


class _ClaimsFailureIssuer:
    """Access-token issuer delegating ``issue`` while returning a fixed failure from ``issue_claims``."""

    def __init__(self, inner: LocalAccessTokenIssuer, failure: InvalidCredentials | VerificationUnavailable) -> None:
        self._inner = inner
        self._failure = failure

    async def issue(self, *args: Any, **kwargs: Any) -> Any:
        return await self._inner.issue(*args, **kwargs)

    async def issue_claims(self, *args: Any, **kwargs: Any) -> InvalidCredentials | VerificationUnavailable:
        _ = (args, kwargs)
        return self._failure


class _DenyingRateLimiter:
    """Operation rate limiter denying every attempt with a known retry delay."""

    async def acquire(self, request: RateLimitAttempt) -> RateLimitDecision:
        _ = request
        return RateLimitDecision(allowed=False, retry_after=42)


class _OfflineRateLimiter:
    """Operation rate limiter whose backend always fails."""

    async def acquire(self, request: RateLimitAttempt) -> RateLimitDecision:
        _ = request
        msg = "rate limiter offline"
        raise RuntimeError(msg)


class _RevokeFailingStore(MemoryAccessTokenRevocationStore):
    """Revocation store that answers reads but fails every revocation write."""

    async def revoke(self, jti: str, *, subject: str, expires_at: datetime | None = None) -> None:
        _ = (jti, subject, expires_at)
        msg = "revocation store offline"
        raise RuntimeError(msg)


@dataclass
class _Harness:
    """Application and collaborators behind one set of built-in token endpoints."""

    app: Vertebra
    service: TokenPairService
    store: MemoryRefreshTokenStore
    epoch_store: MemorySecurityEpochStore
    revocation_store: MemoryAccessTokenRevocationStore
    clock: _Clock
    csrf_token: str

    async def issue(self, subject: str = "endpoint-user") -> TokenPair:
        pair = await self.service.issue_pair(Principal(subject=subject))
        assert isinstance(pair, TokenPair)
        return pair


def _harness(
    *,
    issuer_failure: InvalidCredentials | VerificationUnavailable | None = None,
    rate_limiter: _DenyingRateLimiter | _OfflineRateLimiter | None = None,
    revocation_store: MemoryAccessTokenRevocationStore | None = None,
) -> _Harness:
    clock = _Clock()
    issuer = LocalAccessTokenIssuer(KeyRing(_SIGNING_SECRET), issuer=_ISSUER, audience=_AUDIENCE, clock=clock)
    access_issuer: Any = issuer if issuer_failure is None else _ClaimsFailureIssuer(issuer, issuer_failure)
    store = MemoryRefreshTokenStore(clock=clock)
    epoch_store = MemorySecurityEpochStore()
    revocations = revocation_store if revocation_store is not None else MemoryAccessTokenRevocationStore()
    refresh_service = RefreshTokenService(
        store,
        RefreshTokenConfig(lifetime=timedelta(minutes=5)),
        epoch_store=epoch_store,
        rate_limits=(
            OperationRateLimitGuard(rate_limiter, pepper=_RATE_LIMIT_PEPPER) if rate_limiter is not None else None
        ),
        clock=clock,
    )
    service = TokenPairService(
        access_issuer,
        refresh_service,
        cookie_config=_COOKIES,
        revocation_store=revocations,
        clock=clock,
    )
    plugin = SecurityPlugin(
        SecurityConfig(
            csrf=CsrfConfig(secret=_CSRF_SECRET, secure=False, allow_insecure=True),
            token_cookies=_COOKIES,
            revocation_store=revocations,
            epoch_store=epoch_store,
        ),
        jwt_auth=JWTAuthGuard(_SIGNING_SECRET, issuer=_ISSUER, audience=_AUDIENCE),
        token_pairs=service,
        token_routes=TokenRouteConfig(),
    )
    app = Vertebra(plugins=[plugin])
    assert plugin.csrf_middleware is not None
    return _Harness(
        app=app,
        service=service,
        store=store,
        epoch_store=epoch_store,
        revocation_store=revocations,
        clock=clock,
        csrf_token=plugin.csrf_middleware.generate_token(),
    )


async def _post_refresh(client: AsyncTestClient, harness: _Harness, token: str, *, mode: str) -> TestResponse:
    if mode == "cookie":
        return await client.post(
            "/auth/refresh",
            headers={"x-csrf-token": harness.csrf_token},
            cookies={"vtb_refresh": token, "vtb_csrf": harness.csrf_token},
        )
    return await client.post("/auth/refresh", json={"refresh_token": token})


async def _expired_token(harness: _Harness) -> str:
    pair = await harness.issue()
    harness.clock.advance(timedelta(minutes=6))
    return pair.refresh_token


async def _revoked_token(harness: _Harness) -> str:
    pair = await harness.issue()
    await harness.service.refresh_service.revoke_family(pair.family_id)
    return pair.refresh_token


async def _epoch_mismatch_token(harness: _Harness) -> str:
    pair = await harness.issue()
    await harness.epoch_store.bump_epoch("endpoint-user")
    return pair.refresh_token


async def _replayed_token(harness: _Harness) -> str:
    pair = await harness.issue()
    assert isinstance(await harness.service.refresh_pair(pair.refresh_token), TokenPair)
    return pair.refresh_token


async def _issued_token(harness: _Harness) -> str:
    return (await harness.issue()).refresh_token


async def _unknown_token(harness: _Harness) -> str:
    _ = harness
    return _UNKNOWN_TOKEN


@dataclass(frozen=True)
class _OutcomeCase:
    """One refresh failure, how to provoke it, and the response it must produce."""

    prepare: Callable[[_Harness], Awaitable[str]]
    status: int
    error: str
    outcome: str | None
    clears_cookies: bool
    retry_after: str | None = None
    harness_kwargs: tuple[tuple[str, Any], ...] = ()


_OUTCOME_CASES = {
    "expired": _OutcomeCase(_expired_token, 401, "invalid_grant", "expired", clears_cookies=True),
    "revoked": _OutcomeCase(_revoked_token, 401, "invalid_grant", "revoked", clears_cookies=True),
    "epoch-mismatch": _OutcomeCase(_epoch_mismatch_token, 401, "invalid_grant", "epoch_mismatch", clears_cookies=True),
    "replay-detected": _OutcomeCase(_replayed_token, 401, "invalid_grant", "replay_detected", clears_cookies=True),
    "invalid-credentials": _OutcomeCase(
        _issued_token,
        401,
        "invalid_grant",
        None,
        clears_cookies=True,
        harness_kwargs=(("issuer_failure", InvalidCredentials()),),
    ),
    "verification-unavailable": _OutcomeCase(
        _issued_token,
        503,
        "temporarily_unavailable",
        None,
        clears_cookies=True,
        harness_kwargs=(("issuer_failure", VerificationUnavailable()),),
    ),
    "invalid": _OutcomeCase(_unknown_token, 401, "invalid_grant", "invalid", clears_cookies=False),
    "rate-limited": _OutcomeCase(
        _issued_token,
        429,
        "rate_limited",
        "rate_limited",
        clears_cookies=False,
        retry_after="42",
        harness_kwargs=(("rate_limiter", _DenyingRateLimiter()),),
    ),
    "unavailable": _OutcomeCase(
        _issued_token,
        503,
        "temporarily_unavailable",
        "unavailable",
        clears_cookies=False,
        harness_kwargs=(("rate_limiter", _OfflineRateLimiter()),),
    ),
}


@pytest.mark.parametrize("mode", ["cookie", "bearer"])
@pytest.mark.parametrize("case_id", list(_OUTCOME_CASES))
async def test_refresh_endpoint_maps_every_failure(case_id: str, mode: str) -> None:
    """Each refresh failure maps to its status, body, and Retry-After, and clears cookies only for cookie tokens."""
    case = _OUTCOME_CASES[case_id]
    harness = _harness(**dict(case.harness_kwargs))
    token = await case.prepare(harness)

    async with AsyncTestClient(harness.app) as client:
        response = await _post_refresh(client, harness, token, mode=mode)

    assert response.status_code == case.status
    assert response.json() == {"error": case.error, "outcome": case.outcome}
    assert response.headers["cache-control"] == "no-store"
    assert response.headers.get("retry-after") == case.retry_after
    expected_cleared = {"vtb_access", "vtb_refresh"} if case.clears_cookies and mode == "cookie" else set()
    assert cleared_cookie_names(response.get_headers("set-cookie")) == expected_cleared
    if not expected_cleared:
        assert response.get_headers("set-cookie") == []


async def test_refresh_endpoint_keeps_cookie_when_failing_token_came_from_body() -> None:
    """A failing body token never clears a valid refresh cookie from another family."""
    harness = _harness()
    body_pair = await harness.issue()
    cookie_pair = await harness.issue()
    await harness.service.refresh_service.revoke_family(body_pair.family_id)

    async with AsyncTestClient(harness.app) as client:
        response = await client.post(
            "/auth/refresh",
            headers={"x-csrf-token": harness.csrf_token},
            cookies={"vtb_refresh": cookie_pair.refresh_token, "vtb_csrf": harness.csrf_token},
            json={"refresh_token": body_pair.refresh_token},
        )

    assert response.status_code == 401
    assert response.json() == {"error": "invalid_grant", "outcome": "revoked"}
    assert response.get_headers("set-cookie") == []
    assert isinstance(await harness.service.refresh_pair(cookie_pair.refresh_token), TokenPair)


async def test_logout_endpoint_returns_503_without_cookies_when_revocation_store_fails() -> None:
    """A failing access-token revocation write answers 503 and leaves the browser cookies in place."""
    harness = _harness(revocation_store=_RevokeFailingStore())
    pair = await harness.issue()

    async with AsyncTestClient(harness.app) as client:
        response = await client.post(
            "/auth/logout",
            headers={"x-csrf-token": harness.csrf_token},
            cookies={
                "vtb_access": pair.access_token,
                "vtb_refresh": pair.refresh_token,
                "vtb_csrf": harness.csrf_token,
            },
        )

    assert response.status_code == 503
    assert response.json() == {"error": "temporarily_unavailable", "outcome": None}
    assert response.headers["cache-control"] == "no-store"
    assert response.get_headers("set-cookie") == []


async def test_logout_endpoint_ignores_refresh_token_of_another_subject() -> None:
    """Logging out with A's access token and B's refresh token revokes A's access token and leaves B's family active."""
    harness = _harness()
    owner = await harness.issue("user-a")
    other = await harness.issue("user-b")

    async with AsyncTestClient(harness.app) as client:
        response = await client.post(
            "/auth/logout",
            headers={"authorization": f"Bearer {owner.access_token}"},
            json={"refresh_token": other.refresh_token},
        )

    assert response.status_code == 204
    assert response.get_headers("set-cookie") == []
    assert await harness.store.is_family_revoked(other.family_id) is False
    assert await harness.revocation_store.is_access_token_revoked(owner.jti, subject="user-a") is True
    assert isinstance(await harness.service.refresh_pair(other.refresh_token), TokenPair)


def test_builtin_routes_are_public_tagged_and_hidden_from_schema() -> None:
    """The built-in endpoints are public POST routes tagged auth and excluded from the OpenAPI schema by default."""
    routes = {
        route.name: (route.method, route.path, type(route.auth), route.include_in_schema, route.tags)
        for route in _harness().app.routes
        if route.name in {"security.token_refresh", "security.token_logout"}
    }

    assert routes == {
        "security.token_refresh": ("POST", "/auth/refresh", PublicPolicy, False, ("auth",)),
        "security.token_logout": ("POST", "/auth/logout", PublicPolicy, False, ("auth",)),
    }


def test_app_without_token_pairs_registers_no_token_routes_or_state() -> None:
    """A SecurityPlugin without token_pairs adds no built-in token routes and no token-pair state."""
    app = Vertebra(plugins=[SecurityPlugin(jwt_auth=JWTAuthGuard(_SIGNING_SECRET))])

    assert not [route for route in app.routes if route.name in {"security.token_refresh", "security.token_logout"}]
    assert "token_pairs" not in app.state
    assert "refresh_tokens" not in app.state


def test_app_route_at_builtin_endpoint_path_fails_app_construction() -> None:
    """An application POST route at a built-in endpoint path fails app construction and names the path."""

    @post("/auth/refresh", auth=public())
    def app_refresh() -> dict[str, bool]:
        return {"ok": True}

    plugin = SecurityPlugin(
        jwt_auth=JWTAuthGuard(_SIGNING_SECRET),
        token_pairs=TokenPairService(
            LocalAccessTokenIssuer(KeyRing(_SIGNING_SECRET), issuer=_ISSUER, audience=_AUDIENCE),
            RefreshTokenService(MemoryRefreshTokenStore()),
        ),
        token_routes=TokenRouteConfig(),
    )
    with pytest.raises(ImproperConfigurationError, match="/auth/refresh"):
        Vertebra(route_handlers=[app_refresh], plugins=[plugin])


@pytest.mark.parametrize("path", ["/auth/refresh", "/auth/logout", "/auth/logout/"])
@pytest.mark.parametrize(
    ("method", "message"),
    [("POST", "Handler already registered"), ("ANY", "token_routes")],
    ids=["post", "any"],
)
def test_route_registered_after_construction_cannot_replace_builtin_endpoint(
    path: str, method: str, message: str
) -> None:
    """Registering an application POST or ANY route at a built-in endpoint path after construction raises."""
    app = _harness().app

    with pytest.raises(ImproperConfigurationError, match=message):

        @app.route(path, http_method=method)
        def replacement() -> dict[str, bool]:
            return {"ok": True}


@pytest.mark.parametrize(
    ("scenario", "expected_status"),
    [
        ("valid", 200),
        ("missing_header", 401),
        ("wrong_issuer", 401),
        ("wrong_audience", 401),
        ("wrong_email", 403),
        ("case_mismatch_email", 403),
        ("unverified_email", 403),
        ("jwks_down", 503),
    ],
)
async def test_oidc_invoker_guard(scenario: str, expected_status: int) -> None:
    """OidcInvokerGuard returns 401, 403, or 503 according to token, issuer, email, and JWKS state."""
    priv, jwk = rsa_key_pair("oidc-1")
    now = int(time.time())
    if scenario == "jwks_down":
        client = StubRequester(lambda *_: HttpResponse(503))
    else:
        client = StubRequester(lambda *_: HttpResponse(200, content=encode_json_bytes({"keys": [jwk]})))

    guard = OidcInvokerGuard(
        audience="https://worker.example.com/push",
        emails={"invoker@project.iam.gserviceaccount.com"},
        async_client=client,
    )
    claims: dict[str, Any] = {
        "iss": "https://accounts.google.com",
        "aud": "https://worker.example.com/push",
        "sub": "111222333",
        "email": "invoker@project.iam.gserviceaccount.com",
        "email_verified": True,
        "iat": now,
        "exp": now + 120,
    }
    if scenario == "wrong_issuer":
        claims["iss"] = "https://other-issuer.example.com"
    elif scenario == "wrong_audience":
        claims["aud"] = "https://wrong.example.com"
    elif scenario == "wrong_email":
        claims["email"] = "attacker@project.iam.gserviceaccount.com"
    elif scenario == "case_mismatch_email":
        claims["email"] = "Invoker@project.iam.gserviceaccount.com"
    elif scenario == "unverified_email":
        claims["email_verified"] = False

    token = pyjwt.encode(claims, priv, algorithm="RS256", headers={"kid": "oidc-1"})
    headers = [] if scenario == "missing_header" else [("authorization", f"Bearer {token}")]
    request = Request.from_parts("POST", "/push", b"", headers=headers)

    if expected_status == 200:
        assert await guard(request) is True
        principal = await guard.verify_request(request)
        assert principal.email == "invoker@project.iam.gserviceaccount.com"
    elif expected_status == 401:
        with pytest.raises(NotAuthorizedException):
            await guard(request)
    elif expected_status == 403:
        with pytest.raises(PermissionDeniedError):
            await guard(request)
    else:
        with pytest.raises(ServiceUnavailableException):
            await guard(request)
