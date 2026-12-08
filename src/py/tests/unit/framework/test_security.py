"""Unit tests for shared validation helpers, security primitives, multi-IAP, OIDC guard, and store locking."""

from __future__ import annotations

import asyncio
import json
import pickle
import threading
import time
from collections.abc import MutableMapping
from typing import Any

import jwt as pyjwt
import msgspec
import pytest
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from jwt.algorithms import ECAlgorithm, RSAAlgorithm

from tests.unit._wire import StubRequester, SyncStubRequester
from vertebra._vertebra import HttpResponse, Request
from vertebra.agent.core.context import CallerIdentity, LoweredHeaders
from vertebra.agent.core.identity import IAP_ISSUER, IdentityRequest
from vertebra.framework import security as security_mod
from vertebra.framework._exceptions import (
    NotAuthorizedException,
    ServiceUnavailableException,
    TooManyRequestsException,
)
from vertebra.framework.security import (
    CsrfConfig,
    CsrfMiddleware,
    IapConfig,
    JWKSConfig,
    JWKSUnavailableError,
    JWKSVerifier,
    JWTAuthGuard,
    MCPSurfaceMiddleware,
    NoCredentials,
    OidcInvokerGuard,
    PermissionDeniedError,
    RateLimitConfig,
    RateLimitGuard,
    RequestPathAudience,
    SecurityConfig,
    SecurityPlugin,
)
from vertebra.framework.security import _surface as security_surface_mod
from vertebra.framework.stores import MemoryStore
from vertebra.utils.serializers import encode_json, encode_json_bytes
from vertebra.utils.validation import (
    FrozenDict,
    contains_control_or_whitespace,
    validate_https_url,
    validate_strict_audiences,
)


def _rsa_pair(kid: str = "rsa-1") -> tuple[Any, dict[str, Any]]:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = json.loads(RSAAlgorithm.to_jwk(private_key.public_key()))
    jwk.update(kid=kid, alg="RS256", use="sig")
    return private_key, jwk


def _ec_pair(kid: str = "ec-1") -> tuple[Any, dict[str, Any]]:
    private_key = ec.generate_private_key(ec.SECP256R1())
    jwk = json.loads(ECAlgorithm.to_jwk(private_key.public_key()))
    jwk.update(kid=kid, alg="ES256", use="sig")
    return private_key, jwk


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("https://example.com", False),
        ("abc-123_./:", False),
        ("has space", True),
        ("has\ttab", True),
        ("has\rreturn", True),
        ("has\nnewline", True),
        ("has\x00nul", True),
        ("has\x7fdel", True),
        ("has\u00a0nbsp", True),
    ],
)
def test_contains_control_or_whitespace(value: str, expected: bool) -> None:
    """Detect ASCII control characters and Unicode whitespace reliably."""
    assert contains_control_or_whitespace(value) is expected


@pytest.mark.parametrize(
    ("url", "origin_only", "allow_loopback_http", "valid"),
    [
        ("https://idp.example.com/jwks.json", False, False, True),
        ("https://idp.example.com", True, False, True),
        ("https://idp.example.com:8443", True, False, True),
        ("https://192.0.2.10:8443", True, False, True),
        ("https://[::1]:8443", True, False, True),
        ("https://[2001:db8::1]", True, False, True),
        ("https://[2001:db8::1]:8443", True, False, True),
        ("https://idp.example.com/", True, False, False),
        ("https://idp.example.com/path", True, False, False),
        ("https://Api.Example.com/jwks.json", False, False, False),
        ("https://API.EXAMPLE.COM", True, False, False),
        ("https://[2001:DB8::1]:8443", True, False, False),
        ("https://[2001:DB8::1]/jwks.json", False, False, False),
        ("https://api.example.com:", True, False, False),
        ("https://api.example.com:/jwks.json", False, False, False),
        ("https://[::1]:", True, False, False),
        ("https://api.example.com:0443", True, False, False),
        ("https://api.example.com:0443/jwks.json", False, False, False),
        ("https://[::1]:08443", True, False, False),
        ("https://api.example.com:+443", True, False, False),
        ("http://127.0.0.1:8080/jwks", False, False, False),
        ("http://127.0.0.1:8080/jwks", False, True, True),
        ("http://localhost:9000/jwks", False, True, True),
        ("http://LocalHost:9000/jwks", False, True, False),
        ("http://[::1]:9000/jwks", False, True, True),
        ("http://example.com/jwks", False, True, False),
        ("https://user:pass@example.com/jwks", False, False, False),
        ("https://example.com:0/jwks", False, False, False),
        ("https://example.com/jwks?a=1", False, False, False),
        ("https://example.com/jwks#frag", False, False, False),
        ("https://example.com/jwks\r\n", False, False, False),
        ("https://exämple.com/jwks", False, False, False),
        ("", False, False, False),
    ],
)
def test_validate_https_url(url: str, origin_only: bool, allow_loopback_http: bool, valid: bool) -> None:
    """Validate strict HTTPS URLs, origin-only rules, and explicit loopback HTTP opt-in."""
    if valid:
        assert validate_https_url(url, origin_only=origin_only, allow_loopback_http=allow_loopback_http) == url
    else:
        with pytest.raises(ValueError):
            validate_https_url(url, origin_only=origin_only, allow_loopback_http=allow_loopback_http)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("api", ("api",)),
        (["api", "billing", "api"], ("api", "billing")),
        (("https://svc.example.com/mcp",), ("https://svc.example.com/mcp",)),
    ],
)
def test_validate_strict_audiences_valid(raw: str | list[str] | tuple[str, ...], expected: tuple[str, ...]) -> None:
    """Deduplicate and preserve order for valid audience inputs."""
    assert validate_strict_audiences(raw) == expected


@pytest.mark.parametrize("raw", ["", "   ", "bad space", "bad\nline", [], ["ok", ""], b"bytes"])
def test_validate_strict_audiences_invalid(raw: Any) -> None:
    """Reject empty, non-sequence, or whitespace/control-containing audiences."""
    with pytest.raises(ValueError):
        validate_strict_audiences(raw)


def test_frozen_dict_prevents_mutation_and_serializes_directly() -> None:
    """FrozenDict encodes natively with msgspec/json, preserves subclass copy/fromkeys, and unpickles immutable."""

    class _SubFrozenDict[K, V](FrozenDict[K, V]):
        pass

    empty: FrozenDict[str, int] = FrozenDict()
    frozen: FrozenDict[str, int] = FrozenDict({"a": 1, "b": 2})

    assert isinstance(empty, dict)
    assert isinstance(frozen, dict)
    assert empty == {}
    assert frozen["a"] == 1
    assert msgspec.json.encode(empty) == b"{}"
    assert msgspec.json.encode(frozen) == b'{"a":1,"b":2}'
    assert encode_json(frozen) == '{"a":1,"b":2}'
    assert json.loads(json.dumps(empty)) == {}
    assert json.loads(json.dumps(frozen)) == {"a": 1, "b": 2}
    assert isinstance(empty.copy(), FrozenDict)
    assert isinstance(frozen.copy(), FrozenDict)
    assert frozen.copy() == frozen
    assert FrozenDict.from_mapping(None) == {}
    assert FrozenDict.from_mapping(empty) is empty
    assert FrozenDict.from_mapping(frozen) is frozen

    unpickled = pickle.loads(pickle.dumps(frozen))
    assert isinstance(unpickled, FrozenDict)
    assert unpickled == frozen
    with pytest.raises(TypeError):
        unpickled["c"] = 3

    sub = _SubFrozenDict({"a": 1})
    sub_copy = sub.copy()
    assert type(sub_copy) is _SubFrozenDict
    assert sub_copy == sub
    with pytest.raises(TypeError):
        sub_copy["b"] = 2

    from_keys_default = FrozenDict.fromkeys(("x", "y"))
    assert type(from_keys_default) is FrozenDict
    assert from_keys_default == {"x": None, "y": None}
    with pytest.raises(TypeError):
        from_keys_default["z"] = 1

    from_keys_valued = FrozenDict.fromkeys(("x", "y"), 42)
    assert type(from_keys_valued) is FrozenDict
    assert from_keys_valued == {"x": 42, "y": 42}
    with pytest.raises(TypeError):
        from_keys_valued["x"] = 0

    sub_from_keys = _SubFrozenDict.fromkeys(("x",), 7)
    assert type(sub_from_keys) is _SubFrozenDict
    assert sub_from_keys == {"x": 7}
    with pytest.raises(TypeError):
        sub_from_keys["y"] = 8


@pytest.mark.parametrize(
    "initial",
    [
        pytest.param({}, id="empty"),
        pytest.param({"a": 1, "b": 2}, id="populated"),
    ],
)
def test_frozen_dict_rejects_mutations(initial: dict[str, int]) -> None:
    """FrozenDict raises TypeError on all item, attribute, and re-initialization mutations."""
    instance: FrozenDict[str, int] = FrozenDict(initial)
    target: Any = instance
    with pytest.raises(TypeError):
        instance["c"] = 3
    with pytest.raises(TypeError):
        del instance["a"]
    with pytest.raises(TypeError):
        instance.clear()
    with pytest.raises(TypeError):
        instance.pop("a")
    with pytest.raises(TypeError):
        instance.popitem()
    with pytest.raises(TypeError):
        instance.setdefault("c", 3)
    with pytest.raises(TypeError):
        instance.update({"c": 3})
    with pytest.raises(TypeError):
        instance |= {"c": 3}
    with pytest.raises(TypeError):
        target.__init__({"z": 9})
    with pytest.raises(TypeError):
        target.extra = 1
    with pytest.raises(TypeError):
        target._initialized = False
    with pytest.raises(TypeError):
        del target._initialized
    with pytest.raises(TypeError):
        del target.extra


@pytest.mark.parametrize(
    ("url", "allow_loopback", "should_pass"),
    [
        ("https://idp.example.com/jwks", False, True),
        ("http://127.0.0.1:8000/jwks", False, False),
        ("http://127.0.0.1:8000/jwks", True, True),
        ("http://idp.example.com/jwks", True, False),
    ],
)
def test_jwks_verifier_validates_jwks_url(url: str, allow_loopback: bool, should_pass: bool) -> None:
    """JWKSVerifier requires HTTPS unless allow_loopback_http is explicitly enabled for loopback."""
    cfg = JWKSConfig(jwks_url=url, allow_loopback_http=allow_loopback)
    if should_pass:
        verifier = JWKSVerifier(cfg)
        verifier.close()
    else:
        with pytest.raises(ValueError, match="jwks_url"):
            JWKSVerifier(cfg)


@pytest.mark.anyio
async def test_jwks_verifier_size_lifetime_subject_and_503() -> None:
    """Enforce max_jwks_bytes, max_token_bytes, max_lifetime_seconds, subject_required, and 503 mapping."""
    priv, jwk = _rsa_pair("kid-lim")
    now = int(time.time())
    jwks_body = encode_json_bytes({"keys": [jwk]})

    oversized_client = StubRequester(lambda *_: HttpResponse(200, content=b" " * 64 + jwks_body))
    small_jwks_verifier = JWKSVerifier(
        JWKSConfig(jwks_url="https://idp.example.com/jwks", max_jwks_bytes=32, audience="api"),
        async_client=oversized_client,
    )
    tok = pyjwt.encode({"sub": "u1", "aud": "api", "iat": now, "exp": now + 60}, priv, "RS256", {"kid": "kid-lim"})
    with pytest.raises(ValueError, match="exceeded 32 bytes"):
        await small_jwks_verifier.verify_token(tok)

    small_tok_verifier = JWKSVerifier(
        JWKSConfig(jwks_url="https://idp.example.com/jwks", max_token_bytes=16, audience="api"),
        async_client=StubRequester(lambda *_: HttpResponse(200, content=jwks_body)),
    )
    with pytest.raises(ValueError, match="exceeds maximum size"):
        await small_tok_verifier.verify_token(tok)

    lifetime_verifier = JWKSVerifier(
        JWKSConfig(jwks_url="https://idp.example.com/jwks", audience="api", max_lifetime_seconds=300),
        async_client=StubRequester(lambda *_: HttpResponse(200, content=jwks_body)),
    )
    assert (await lifetime_verifier.verify_token(tok)).sub == "u1"
    long_tok = pyjwt.encode(
        {"sub": "u1", "aud": "api", "iat": now, "exp": now + 900}, priv, "RS256", {"kid": "kid-lim"}
    )
    with pytest.raises(ValueError, match="lifetime"):
        await lifetime_verifier.verify_token(long_tok)
    no_iat_tok = pyjwt.encode({"sub": "u1", "aud": "api", "exp": now + 60}, priv, "RS256", {"kid": "kid-lim"})
    with pytest.raises(ValueError, match="JWT verification failed"):
        await lifetime_verifier.verify_token(no_iat_tok)

    no_sub_tok = pyjwt.encode({"aud": "api", "iat": now, "exp": now + 60}, priv, "RS256", {"kid": "kid-lim"})
    with pytest.raises(ValueError, match="subject"):
        await lifetime_verifier.verify_token(no_sub_tok)

    optional_sub_verifier = JWKSVerifier(
        JWKSConfig(jwks_url="https://idp.example.com/jwks", audience="api", subject_required=False),
        async_client=StubRequester(lambda *_: HttpResponse(200, content=jwks_body)),
    )
    assert (await optional_sub_verifier.verify_token(no_sub_tok)).sub == ""

    down_verifier = JWKSVerifier(
        JWKSConfig(jwks_url="https://idp.example.com/jwks", audience="api"),
        async_client=StubRequester(lambda *_: HttpResponse(503)),
    )
    with pytest.raises(JWKSUnavailableError) as exc_info:
        await down_verifier.verify_token(tok)
    assert isinstance(exc_info.value, ServiceUnavailableException)
    assert isinstance(exc_info.value, RuntimeError)
    assert exc_info.value.status_code == 503

    plugin = SecurityPlugin(jwks=down_verifier)
    with pytest.raises(ServiceUnavailableException) as plugin_exc:
        await plugin._resolve_principal_async({"authorization": f"Bearer {tok}"}, excluded=False)
    assert plugin_exc.value.status_code == 503


@pytest.mark.parametrize(
    ("raw_path", "expected"),
    [
        ("/mcp", ("https://a.example.com/mcp", "https://b.example.com:8443/mcp")),
        (b"/mcp/tools?cursor=abc", ("https://a.example.com/mcp/tools", "https://b.example.com:8443/mcp/tools")),
    ],
)
def test_request_path_audience_valid(raw_path: str | bytes, expected: tuple[str, ...]) -> None:
    """RequestPathAudience joins strict HTTPS origins to raw_path, stripping query parameters."""
    resolver = RequestPathAudience(["https://a.example.com", "https://b.example.com:8443"])
    assert resolver(raw_path) == expected
    req = IdentityRequest(
        headers={"host": "spoofed.example.com"},
        raw_path=raw_path if isinstance(raw_path, str) else raw_path.decode("ascii"),
    )
    assert resolver(req) == expected


@pytest.mark.parametrize("bad_path", [None, "", "relative/path", "/mcp#frag", "/mcp bad", b"/mcp/\xff", "/mcp\r\n"])
def test_request_path_audience_rejects_invalid_paths(bad_path: Any) -> None:
    """RequestPathAudience rejects missing, relative, non-ASCII, whitespace, or fragment paths."""
    resolver = RequestPathAudience("https://a.example.com")
    with pytest.raises(ValueError):
        resolver.resolve(bad_path)


def test_request_path_audience_rejects_origin_with_path() -> None:
    """RequestPathAudience requires strict origin-only HTTPS URLs."""
    with pytest.raises(ValueError, match="strict origin"):
        RequestPathAudience("https://a.example.com/prefix")


def test_security_config_rejects_duplicate_iap_names_or_headers() -> None:
    """Multi-IAP configuration enforces distinct mechanism names and header names."""
    first = IapConfig(name="edge", header_name="x-edge-jwt", audience="https://svc.example.com/mcp")
    dup_name = IapConfig(name="edge", header_name="x-other-jwt", audience="https://svc.example.com/mcp")
    dup_header = IapConfig(name="other", header_name="X-Edge-Jwt", audience="https://svc.example.com/mcp")
    with pytest.raises(ValueError, match="Duplicate IapConfig.name"):
        SecurityConfig(iap=(first, dup_name))
    with pytest.raises(ValueError, match="Duplicate IapConfig.header_name"):
        SecurityConfig(iap=(first, dup_header))
    with pytest.raises(ValueError, match="at least one"):
        SecurityConfig(iap=())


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


@pytest.mark.anyio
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
    priv, jwk = _rsa_pair("oidc-1")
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


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("scope_type", "path", "include_oauth", "allowed"),
    [
        ("http", "/mcp", False, True),
        ("http", "/mcp/sse", False, True),
        ("http", "/healthz", False, True),
        ("http", "/readyz", False, True),
        ("http", "/livez", False, True),
        ("http", "/mcp-other", False, False),
        ("http", "/mcp/../admin", False, False),
        ("http", "/.well-known/oauth-protected-resource/mcp", False, False),
        ("http", "/.well-known/oauth-protected-resource/mcp", True, True),
        ("websocket", "/admin/ws", False, False),
        ("websocket", "/mcp/ws", False, True),
    ],
)
async def test_mcp_surface_middleware(scope_type: str, path: str, include_oauth: bool, allowed: bool) -> None:
    """MCPSurfaceMiddleware forwards allowed paths, returns 404 for HTTP, and closes WebSockets with 1008."""
    forwarded: list[str] = []
    sent: list[MutableMapping[str, Any]] = []

    async def inner(scope: Any, _receive: Any, _send: Any) -> None:
        forwarded.append(str(scope.get("path")))

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b""}

    async def send(msg: MutableMapping[str, Any]) -> None:
        sent.append(msg)

    middleware = MCPSurfaceMiddleware(inner, include_oauth_metadata=include_oauth)
    scope: dict[str, Any] = {"type": scope_type, "path": path, "raw_path": path.encode("ascii")}
    await middleware(scope, receive, send)

    if allowed:
        assert forwarded == [path]
        assert sent == []
    elif scope_type == "http":
        assert forwarded == []
        assert sent[0]["status"] == 404
    else:
        assert forwarded == []
        assert sent == [{"type": "websocket.close", "code": 1008}]


def test_rate_limit_guard_capacity_and_refill_rate() -> None:
    """RateLimitGuard accepts positional or keyword capacity and refill_rate and delegates to native Rust."""
    guard = RateLimitGuard(2, 0.5)
    assert guard.capacity == 2
    assert guard.refill_rate == 0.5
    assert guard.max_keys == 65536
    assert not hasattr(guard, "_state")
    assert not hasattr(guard, "_lock")
    assert guard.remaining("client-1") == 2
    assert guard.reset_after("client-1") == 0.0
    assert guard.allow("client-1") is True
    assert guard.remaining("client-1") == 1
    assert guard.allow("client-1") is True
    assert guard.allow("client-1") is False
    assert guard.remaining("client-1") == 0
    wait_one = guard.reset_after("client-1")
    wait_two = guard.reset_after("client-1", tokens=2)
    assert 0.0 < wait_one <= 2.0
    assert wait_two > wait_one


def test_rate_limit_guard_refills_and_caps_at_capacity() -> None:
    """RateLimitGuard refills tokens over time in native Rust without exceeding capacity."""
    guard = RateLimitGuard(capacity=2, refill_rate=50.0)
    assert guard.allow("client-1") is True
    assert guard.allow("client-1") is True
    assert guard.allow("client-1") is False
    assert guard.remaining("client-1") == 0
    time.sleep(0.06)
    assert guard.remaining("client-1") == 2
    assert guard.reset_after("client-1") == 0.0
    assert [guard.allow("client-1") for _ in range(3)] == [True, True, False]


def test_rate_limit_guard_evicts_oldest_key_at_max_keys() -> None:
    """RateLimitGuard forwards max_keys to native Rust so keys beyond max_keys evict the oldest bucket."""
    guard = RateLimitGuard(capacity=1, refill_rate=0.0, max_keys=2)
    assert guard.max_keys == 2
    assert guard.allow("client-a") is True
    assert guard.remaining("client-a") == 0
    assert guard.reset_after("client-a") == float("inf")
    assert guard.allow("client-b") is True
    assert guard.remaining("client-b") == 0
    assert guard.allow("client-c") is True
    assert guard.remaining("client-c") == 0
    assert guard.remaining("client-a") == 1
    assert guard.allow("client-a") is True


@pytest.mark.parametrize("field_name", ["requests_per_window", "window_seconds", "trusted_proxy_hops", "max_keys"])
def test_rate_limit_config_rejects_values_below_one(field_name: str) -> None:
    """RateLimitConfig.__post_init__ rejects non-positive limits, windows, hop counts, and key bounds."""
    kwargs: dict[str, Any] = {field_name: 0}
    with pytest.raises(ValueError, match=rf"RateLimitConfig\.{field_name} must be at least 1"):
        RateLimitConfig(**kwargs)


def test_rate_limit_guard_rejects_non_positive_max_keys() -> None:
    """RateLimitGuard rejects max_keys values below one."""
    with pytest.raises(ValueError, match=r"RateLimitGuard\.max_keys must be at least 1"):
        RateLimitGuard(capacity=2, refill_rate=1.0, max_keys=0)


def test_csrf_middleware_case_insensitive_header_and_binding() -> None:
    """CsrfMiddleware matches headers case-insensitively and enforces optional session/principal binding."""
    csrf = CsrfMiddleware(CsrfConfig(secret="super-secret-csrf-key"))
    bound_token = csrf.generate_token(binding="session-42")
    assert csrf.verify_request("POST", {"X-Csrf-Token": bound_token}, {"vtb_csrf": bound_token}, binding="session-42")
    assert not csrf.verify_request(
        "POST", {"X-Csrf-Token": bound_token}, {"vtb_csrf": bound_token}, binding="session-99"
    )
    assert not csrf.verify_request("POST", {"X-Csrf-Token": bound_token}, {"vtb_csrf": bound_token})

    unbound_token = csrf.generate_token()
    assert csrf.verify_request("POST", {"X-CSRF-TOKEN": unbound_token}, {"vtb_csrf": unbound_token})
    assert not csrf.verify_request(
        "POST", {"X-CSRF-TOKEN": unbound_token}, {"vtb_csrf": unbound_token}, binding="session-42"
    )


@pytest.mark.parametrize(
    ("path", "patterns", "expected"),
    [
        ("/healthz", ("/healthz",), True),
        ("//healthz/", ("/healthz",), True),
        ("/healthz/.", ("/healthz",), True),
        ("/public/docs", ("/public/*",), True),
        ("/public//docs", ("/public/*",), True),
        ("/public/../admin", ("/public/*",), False),
        ("/public/sub/../../admin", ("/public/*",), False),
        ("/a/b/../../healthz", ("/healthz",), True),
        ("/public", ("/public/*",), False),
    ],
)
def test_security_plugin_is_excluded_path_normalization(
    path: str,
    patterns: tuple[str, ...],
    expected: bool,
) -> None:
    """Normalized exclude-path matching collapses redundant slashes and dot segments."""
    compiled = security_surface_mod._normalize_exclude_patterns(patterns)
    assert security_surface_mod._matches_excluded_path(path, compiled) is expected


def test_base_key_value_store_l1_cache_thread_safety() -> None:
    """Concurrent L1 mutations and invalidations on MemoryStore succeed without RuntimeError."""
    store = MemoryStore(max_l1_entries=64)
    errors: list[BaseException] = []
    barrier = threading.Barrier(4)

    def worker(worker_id: int) -> None:
        loop = asyncio.new_event_loop()
        try:
            barrier.wait()
            for step in range(80):
                key = f"k-{worker_id}-{step % 20}"
                loop.run_until_complete(store.set(key, f"v-{step}".encode(), expires_in=10))
                loop.run_until_complete(store.get(key))
                if step % 5 == 0:
                    store._on_driver_invalidate([f"vertebra:{key}"])
                if step % 13 == 0:
                    loop.run_until_complete(store.delete(key))
        except BaseException as exc:
            errors.append(exc)
        finally:
            loop.close()

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    assert len(store._l1_cache) <= 64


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


@pytest.mark.anyio
async def test_jwt_and_jwks_verify_inputs_and_sync_async_paths() -> None:
    """JWTAuthGuard and JWKSVerifier reject non-str inputs and verify valid tokens on sync and async paths."""
    hmac_secret = b"shared-hmac-secret-32-bytes-long"
    now = int(time.time())
    hmac_guard = JWTAuthGuard(hmac_secret, audience="svc")
    hmac_token = pyjwt.encode({"sub": "u-hmac", "aud": "svc", "exp": now + 120}, hmac_secret, algorithm="HS256")

    bad_header: Any = b"Bearer x"
    bad_token: Any = None
    assert hmac_guard.verify_header(bad_header) is None
    assert hmac_guard.verify_header(None) is None
    with pytest.raises(ValueError, match="non-empty string"):
        hmac_guard.verify_token(bad_token)
    with pytest.raises(ValueError, match="non-empty string"):
        hmac_guard.verify_token("   ")
    assert hmac_guard.verify_token(hmac_token).sub == "u-hmac"
    hmac_principal = hmac_guard.verify_header(f"Bearer {hmac_token}")
    assert hmac_principal is not None
    assert hmac_principal.sub == "u-hmac"

    priv, jwk = _rsa_pair("kid-dual")
    jwks_body = encode_json_bytes({"keys": [jwk]})
    verifier = JWKSVerifier(
        JWKSConfig(jwks_url="https://idp.example.com/jwks", audience="svc"),
        async_client=StubRequester(lambda *_: HttpResponse(200, content=jwks_body)),
        sync_client=SyncStubRequester(lambda *_: HttpResponse(200, content=jwks_body)),
    )
    jwks_token = pyjwt.encode(
        {"sub": "u-jwks", "aud": "svc", "iat": now, "exp": now + 120},
        priv,
        algorithm="RS256",
        headers={"kid": "kid-dual"},
    )

    assert await verifier.verify_header(bad_header) is None
    assert await verifier.verify_header(None) is None
    with pytest.raises(ValueError, match="non-empty string"):
        await verifier.verify_token(bad_token)
    with pytest.raises(ValueError, match="non-empty string"):
        verifier.verify_token_sync(bad_token)

    assert verifier.verify_token_sync(jwks_token).sub == "u-jwks"
    jwks_principal = await verifier.verify_header(f"Bearer {jwks_token}")
    assert jwks_principal is not None
    assert jwks_principal.sub == "u-jwks"


@pytest.mark.anyio
async def test_jwks_verifier_caches_keys_and_refetches_unknown_kid_once() -> None:
    """Cached JWKS keys verify without refetching, and an unknown kid refetches once."""
    priv_a, jwk_a = _rsa_pair("kid-a")
    priv_b, jwk_b = _rsa_pair("kid-b")
    now = int(time.time())
    clock_now = [1000.0]
    fetches = 0

    def serve(*_args: Any) -> HttpResponse:
        nonlocal fetches
        fetches += 1
        keys = [jwk_a] if fetches == 1 else [jwk_a, jwk_b]
        return HttpResponse(200, content=encode_json_bytes({"keys": keys}))

    verifier = JWKSVerifier(
        JWKSConfig(jwks_url="https://idp.example.com/jwks", audience="svc", min_refresh_interval_seconds=10.0),
        async_client=StubRequester(serve),
        sync_client=SyncStubRequester(serve),
        clock=lambda: clock_now[0],
    )
    tok_a = pyjwt.encode(
        {"sub": "alice", "aud": "svc", "iat": now, "exp": now + 120},
        priv_a,
        algorithm="RS256",
        headers={"kid": "kid-a"},
    )
    tok_b = pyjwt.encode(
        {"sub": "bob", "aud": "svc", "iat": now, "exp": now + 120},
        priv_b,
        algorithm="RS256",
        headers={"kid": "kid-b"},
    )
    tok_missing = pyjwt.encode(
        {"sub": "ghost", "aud": "svc", "iat": now, "exp": now + 120},
        priv_b,
        algorithm="RS256",
        headers={"kid": "kid-missing"},
    )

    assert (await verifier.verify_token(tok_a)).sub == "alice"
    assert fetches == 1

    assert (await verifier.verify_token(tok_a)).sub == "alice"
    assert verifier.verify_token_sync(tok_a).sub == "alice"
    assert fetches == 1

    clock_now[0] += 15.0
    assert (await verifier.verify_token(tok_b)).sub == "bob"
    assert fetches == 2

    with pytest.raises(ValueError, match="Unrecognized JWKS key id"):
        verifier.verify_token_sync(tok_missing)
    assert fetches == 2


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


_EXPECTED_SECURITY_EXPORTS: tuple[str, ...] = (
    "AuthenticatedPrincipal",
    "CsrfConfig",
    "CsrfMiddleware",
    "Guard",
    "IapConfig",
    "JWTAuthGuard",
    "JWKSConfig",
    "JWKSUnavailableError",
    "JWKSVerifier",
    "MCPSurfaceMiddleware",
    "NoCredentials",
    "OidcInvokerGuard",
    "PermissionDeniedError",
    "Principal",
    "RateLimitConfig",
    "RateLimitGuard",
    "RequestPathAudience",
    "SecurityConfig",
    "SecurityContext",
    "SecurityPlugin",
    "collect_guard_security_keys",
    "requires_capability",
    "requires_role",
    "requires_scope",
    "requires_tenant",
)


@pytest.mark.parametrize("name", _EXPECTED_SECURITY_EXPORTS)
def test_security_package_exports_public_surface(name: str) -> None:
    """Every public security symbol imports directly from the vertebra.framework.security package."""
    assert security_mod.__all__ == _EXPECTED_SECURITY_EXPORTS
    assert getattr(security_mod, name) is not None
    assert not hasattr(security_mod, "_normalize_request_path")
    assert not hasattr(security_mod, "_principal_from_claims")
    assert not hasattr(security_mod, "_extract_bearer_token")
