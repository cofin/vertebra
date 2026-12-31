"""Unit tests for JWTAuthGuard and JWKSVerifier token validation, caching, and error mapping."""

import asyncio
import time
from typing import Any

import jwt as pyjwt
import pytest
from cryptography.hazmat.primitives.asymmetric import ec, rsa

from tests._support.http import JWT_ISSUER, JWT_SECRET, hs256_token, rsa_key_pair
from tests.unit._wire import StubRequester, SyncStubRequester, WireResponse, WireServer
from vertebra._vertebra import HttpResponse
from vertebra.framework.exceptions import NotAuthorizedException, ServiceUnavailableException
from vertebra.framework.security import (
    AuthenticatedPrincipal,
    JWKSConfig,
    JWKSUnavailableError,
    JWKSVerifier,
    JWTAuthGuard,
    MemoryAccessTokenRevocationStore,
    SecurityPlugin,
)
from vertebra.framework.security import jwt as jwt_mod
from vertebra.framework.security.plugin import mechanisms
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import encode_json_bytes


@pytest.mark.parametrize(
    ("guard_kwargs", "call_kwargs", "claims"),
    [
        pytest.param({}, {}, {"sub": "alice"}, id="no-audience-expected-or-carried"),
        pytest.param({"audience": "orders-api"}, {}, {"sub": "alice", "aud": "orders-api"}, id="configured-audience"),
        pytest.param(
            {"audience": ("orders-api", "billing-api")},
            {},
            {"sub": "alice", "aud": ["reports-api", "billing-api"]},
            id="audience-list-with-one-match",
        ),
        pytest.param({}, {"audience": "orders-api"}, {"sub": "alice", "aud": "orders-api"}, id="per-call-audience"),
        pytest.param(
            {"audience": "orders-api"},
            {"audience": "billing-api"},
            {"sub": "alice", "aud": "billing-api"},
            id="per-call-audience-replaces-configured",
        ),
        pytest.param({"issuer": JWT_ISSUER}, {}, {"sub": "alice", "iss": JWT_ISSUER}, id="configured-issuer"),
        pytest.param({}, {"issuer": JWT_ISSUER}, {"sub": "alice", "iss": JWT_ISSUER}, id="per-call-issuer"),
    ],
)
def test_jwt_auth_guard_accepts_token_with_expected_issuer_and_audience(
    guard_kwargs: dict[str, Any], call_kwargs: dict[str, Any], claims: dict[str, Any]
) -> None:
    """JWTAuthGuard accepts tokens matching its configured issuer and audience or the per-call ones."""
    guard = JWTAuthGuard(JWT_SECRET, **guard_kwargs)
    assert (guard.issuer, guard.audience) == (guard_kwargs.get("issuer"), guard_kwargs.get("audience"))
    principal = guard.verify_header(f"Bearer {hs256_token(claims)}", **call_kwargs)
    assert principal is not None
    assert principal.sub == "alice"
    assert guard.verify_token(hs256_token(claims), **call_kwargs).sub == "alice"


@pytest.mark.parametrize(
    ("guard_kwargs", "call_kwargs", "claims", "message"),
    [
        pytest.param(
            {}, {}, {"sub": "mallory", "aud": "billing-api"}, "Invalid JWT audience", id="audience-not-expected"
        ),
        pytest.param({}, {}, {"sub": "mallory", "aud": 5}, "Invalid JWT audience", id="numeric-audience-not-expected"),
        pytest.param(
            {}, {}, {"sub": "mallory", "aud": []}, "Invalid JWT audience", id="empty-audience-list-not-expected"
        ),
        pytest.param(
            {"audience": "orders-api"}, {}, {"sub": "mallory"}, "Invalid JWT audience", id="configured-audience-missing"
        ),
        pytest.param(
            {"audience": "orders-api"},
            {},
            {"sub": "mallory", "aud": {"orders-api": True}},
            "Invalid JWT audience",
            id="audience-of-another-type",
        ),
        pytest.param(
            {},
            {"audience": "orders-api"},
            {"sub": "mallory", "aud": "billing-api"},
            "Invalid JWT audience",
            id="per-call-audience-mismatch",
        ),
        pytest.param(
            {"audience": "orders-api"},
            {"audience": "billing-api"},
            {"sub": "mallory", "aud": "orders-api"},
            "Invalid JWT audience",
            id="configured-audience-replaced-per-call",
        ),
        pytest.param(
            {"issuer": JWT_ISSUER},
            {},
            {"sub": "mallory", "iss": "https://evil.example.test"},
            "Invalid JWT issuer",
            id="configured-issuer-mismatch",
        ),
        pytest.param(
            {}, {"issuer": JWT_ISSUER}, {"sub": "mallory"}, "Invalid JWT issuer", id="per-call-issuer-missing"
        ),
    ],
)
def test_jwt_auth_guard_rejects_token_with_other_issuer_or_audience(
    guard_kwargs: dict[str, Any], call_kwargs: dict[str, Any], claims: dict[str, Any], message: str
) -> None:
    """JWTAuthGuard rejects a token carrying an audience it does not expect, or lacking the expected claims."""
    guard = JWTAuthGuard(JWT_SECRET, **guard_kwargs)
    with pytest.raises(ValueError, match=message):
        guard.verify_header(f"Bearer {hs256_token(claims)}", **call_kwargs)
    with pytest.raises(ValueError, match=message):
        guard.verify_token(hs256_token(claims), **call_kwargs)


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


async def test_jwks_verifier_size_lifetime_subject_and_503() -> None:
    """Enforce max_jwks_bytes, max_token_bytes, max_lifetime_seconds, subject_required, and 503 mapping."""
    priv, jwk = rsa_key_pair("kid-lim")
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
        await mechanisms.resolve_principal_async(plugin, {"authorization": f"Bearer {tok}"}, excluded=False)
    assert plugin_exc.value.status_code == 503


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

    priv, jwk = rsa_key_pair("kid-dual")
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


async def test_jwks_verifier_caches_keys_and_refetches_unknown_kid_once() -> None:
    """Cached JWKS keys verify without refetching, and an unknown kid refetches once."""
    priv_a, jwk_a = rsa_key_pair("kid-a")
    priv_b, jwk_b = rsa_key_pair("kid-b")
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


def test_revocation_enabled_jwt_and_jwks_fail_closed_on_sync_verification() -> None:
    """Sync verification fails closed with ImproperConfigurationError when a revocation store is configured."""
    revocation = MemoryAccessTokenRevocationStore()
    guard = JWTAuthGuard(JWT_SECRET, revocation=revocation)
    token = hs256_token({"sub": "alice", "jti": "jti-sync-1"})

    with pytest.raises(ImproperConfigurationError, match="verify_token_async"):
        guard.verify_token(token)
    with pytest.raises(ImproperConfigurationError, match="verify_header_async"):
        guard.verify_header(f"Bearer {token}")
    with pytest.raises(ImproperConfigurationError, match="verify_header_async"):
        guard.verify_header(None)

    priv, jwk = rsa_key_pair("kid-sync-rev")
    jwks_body = encode_json_bytes({"keys": [jwk]})
    verifier = JWKSVerifier(
        JWKSConfig(jwks_url="https://idp.example.com/jwks", audience="svc"),
        sync_client=SyncStubRequester(lambda *_: HttpResponse(200, content=jwks_body)),
        revocation=revocation,
    )
    now = int(time.time())
    jwks_token = pyjwt.encode(
        {"sub": "alice", "aud": "svc", "jti": "jti-jwks-1", "iat": now, "exp": now + 120},
        priv,
        algorithm="RS256",
        headers={"kid": "kid-sync-rev"},
    )
    with pytest.raises(ImproperConfigurationError, match="verify_token"):
        verifier.verify_token_sync(jwks_token)


def test_hmac_require_jti_degrades_to_none_on_excluded_routes() -> None:
    """A missing jti yields an anonymous principal only on excluded routes."""
    plugin = SecurityPlugin(jwt_auth=JWTAuthGuard(JWT_SECRET, require_jti=True))
    token_without_jti = hs256_token({"sub": "alice"})
    assert mechanisms.resolve_hmac_principal(plugin, f"Bearer {token_without_jti}", excluded=True) is None
    with pytest.raises(NotAuthorizedException, match="jti"):
        mechanisms.resolve_hmac_principal(plugin, f"Bearer {token_without_jti}", excluded=False)


def test_jwks_verifier_o1_kid_lookup_and_multi_loop_safety() -> None:
    """JWKSVerifier indexes 20 keys by kid and verifies safely across sequential asyncio.run() loops."""
    pairs = [rsa_key_pair(f"kid-{idx:02d}") for idx in range(20)]
    jwks_body = encode_json_bytes({"keys": [jwk for _priv, jwk in pairs]})
    fetch_count = 0

    async def fake_fetch(*_args: Any, **_kwargs: Any) -> HttpResponse:
        nonlocal fetch_count
        fetch_count += 1
        return HttpResponse(200, content=jwks_body)

    verifier = JWKSVerifier(
        JWKSConfig(jwks_url="https://idp.example.com/jwks", audience="svc"),
        async_client=StubRequester(fake_fetch),
    )
    now = int(time.time())
    target_priv, _target_jwk = pairs[17]
    token_17 = pyjwt.encode(
        {"sub": "alice-17", "aud": "svc", "iat": now, "exp": now + 120},
        target_priv,
        algorithm="RS256",
        headers={"kid": "kid-17"},
    )
    token_no_kid = pyjwt.encode(
        {"sub": "no-kid", "aud": "svc", "iat": now, "exp": now + 120},
        target_priv,
        algorithm="RS256",
    )

    first = asyncio.run(verifier.verify_token(token_17))
    second = asyncio.run(verifier.verify_token(token_17))
    assert first.sub == "alice-17"
    assert second.sub == "alice-17"
    assert fetch_count == 1
    snapshot = verifier._jwks_snapshot
    assert snapshot is not None
    keys_by_kid, single_key, _fetched_at = snapshot
    assert len(keys_by_kid) == 20
    assert single_key is None
    assert verifier._lookup_key("kid-17") is keys_by_kid["kid-17"]
    assert verifier._lookup_key(None) is None

    with pytest.raises(ValueError, match="Unrecognized JWKS key id"):
        asyncio.run(verifier.verify_token(token_no_kid))

    single_priv, single_jwk = pairs[0]
    single_body = encode_json_bytes({"keys": [single_jwk]})
    single_verifier = JWKSVerifier(
        JWKSConfig(jwks_url="https://idp.example.com/single", audience="svc"),
        async_client=StubRequester(lambda *_, **__: HttpResponse(200, content=single_body)),
    )
    single_no_kid = pyjwt.encode(
        {"sub": "single-user", "aud": "svc", "iat": now, "exp": now + 120},
        single_priv,
        algorithm="RS256",
    )
    single_principal = asyncio.run(single_verifier.verify_token(single_no_kid))
    assert single_principal.sub == "single-user"
    single_snapshot = single_verifier._jwks_snapshot
    assert single_snapshot is not None
    assert single_snapshot[1] is not None
    assert single_verifier._lookup_key(None) is single_snapshot[1]


async def test_jwks_verifier_caches_keys_and_coalesces_kid_rotation() -> None:
    """JWKSVerifier caches keys, handles Basic/None headers, and coalesces concurrent ES256 kid rotation fetches."""
    rsa_priv_1, rsa_jwk_1 = rsa_key_pair("kid-1")
    ec_priv_2 = ec.generate_private_key(ec.SECP256R1())
    ec_jwk_2 = pyjwt.algorithms.ECAlgorithm.to_jwk(ec_priv_2.public_key(), as_dict=True)
    ec_jwk_2["kid"] = "kid-2"
    ec_jwk_2["use"] = "sig"
    ec_jwk_2["alg"] = "ES256"

    active_keys: list[dict[str, Any]] = [rsa_jwk_1]
    fetch_count = 0
    now_value = 1000.0

    def handler(*_: Any) -> HttpResponse:
        nonlocal fetch_count
        fetch_count += 1
        return HttpResponse(200, content=encode_json_bytes({"keys": active_keys}))

    verifier = JWKSVerifier(
        JWKSConfig(
            jwks_url="https://idp.example.com/.well-known/jwks.json",
            issuer="https://idp.example.com",
            audience="vertebra-api",
            cache_ttl_seconds=300.0,
            min_refresh_interval_seconds=5.0,
        ),
        async_client=StubRequester(handler),
        clock=lambda: now_value,
    )
    try:
        future_exp = int(time.time()) + 300
        tok1 = pyjwt.encode(
            {
                "sub": "user-1",
                "iss": "https://idp.example.com",
                "aud": "vertebra-api",
                "exp": future_exp,
                "scope": "read write",
            },
            rsa_priv_1,
            algorithm="RS256",
            headers={"kid": "kid-1"},
        )
        p1 = await verifier.verify_token(tok1)
        p2 = await verifier.verify_header(f"Bearer {tok1}")
        assert isinstance(p1, AuthenticatedPrincipal)
        assert p1.sub == "user-1"
        assert p1.scopes == ("read", "write")
        assert p1.is_authenticated is True
        assert p1.display_name == "user-1"
        assert p2 == p1
        assert fetch_count == 1
        assert await verifier.verify_header(None) is None
        assert await verifier.verify_header("Basic test-token-placeholder") is None

        active_keys = [rsa_jwk_1, ec_jwk_2]
        now_value += 10.0
        tok2 = pyjwt.encode(
            {
                "sub": "user-2",
                "iss": "https://idp.example.com",
                "aud": "vertebra-api",
                "exp": future_exp,
                "scopes": ["admin"],
            },
            ec_priv_2,
            algorithm="ES256",
            headers={"kid": "kid-2"},
        )
        results = await asyncio.gather(*(verifier.verify_token(tok2) for _ in range(5)))
        assert fetch_count == 2
        assert all(item.sub == "user-2" and item.scopes == ("admin",) for item in results)
    finally:
        await verifier.aclose()


@pytest.mark.parametrize(
    ("alg", "key_kind"),
    [
        ("ES384", "p384"),
        ("ES512", "p521"),
        ("RS384", "rsa"),
        ("RS512", "rsa"),
        ("PS384", "rsa"),
        ("PS512", "rsa"),
    ],
)
def test_jwks_default_algorithms_accept_stronger_asymmetric_tokens(alg: str, key_kind: str) -> None:
    """Default JWKSConfig accepts P-384/P-521 ECDSA and SHA-384/512 RSA/RSA-PSS tokens."""
    if key_kind == "p384":
        priv_key: Any = ec.generate_private_key(ec.SECP384R1())
        jwk = pyjwt.algorithms.ECAlgorithm.to_jwk(priv_key.public_key(), as_dict=True)
    elif key_kind == "p521":
        priv_key = ec.generate_private_key(ec.SECP521R1())
        jwk = pyjwt.algorithms.ECAlgorithm.to_jwk(priv_key.public_key(), as_dict=True)
    else:
        priv_key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
        jwk = pyjwt.algorithms.RSAAlgorithm.to_jwk(priv_key.public_key(), as_dict=True)
    jwk["kid"] = f"kid-{alg}"
    jwk["use"] = "sig"
    jwk["alg"] = alg

    verifier = JWKSVerifier(
        JWKSConfig(
            jwks_url="https://idp.example.com/jwks.json",
            issuer="https://idp.example.com",
            audience="api-svc",
        ),
        sync_client=SyncStubRequester(lambda *_: HttpResponse(200, content=encode_json_bytes({"keys": [jwk]}))),
    )
    try:
        token = pyjwt.encode(
            {"sub": "user-pq", "iss": "https://idp.example.com", "aud": "api-svc", "exp": int(time.time()) + 60},
            priv_key,
            algorithm=alg,
            headers={"kid": jwk["kid"]},
        )
        assert verifier.verify_token_sync(token).sub == "user-pq"
    finally:
        verifier.close()


@pytest.mark.parametrize(
    "case",
    ["unknown-kid", "tampered-sig", "wrong-iss", "wrong-aud", "expired", "premature", "alg-none"],
)
def test_jwks_verifier_rejects_invalid_tokens_and_sync_fetch_errors(case: str) -> None:
    """JWKSVerifier rejects unknown kids, tampered signatures, wrong claims, expired/premature tokens, and alg=none."""
    rsa_priv, rsa_jwk = rsa_key_pair("kid-main")
    other_priv, _ = rsa_key_pair("kid-other")
    verifier = JWKSVerifier(
        JWKSConfig(
            jwks_url="https://idp.example.com/jwks.json",
            issuer="https://idp.example.com",
            audience="api-svc",
        ),
        sync_client=SyncStubRequester(lambda *_: HttpResponse(200, content=encode_json_bytes({"keys": [rsa_jwk]}))),
    )
    try:
        now = int(time.time())
        if case == "unknown-kid":
            token = pyjwt.encode(
                {"sub": "u", "iss": "https://idp.example.com", "aud": "api-svc", "exp": now + 60},
                rsa_priv,
                algorithm="RS256",
                headers={"kid": "missing-kid"},
            )
        elif case == "tampered-sig":
            token = pyjwt.encode(
                {"sub": "u", "iss": "https://idp.example.com", "aud": "api-svc", "exp": now + 60},
                other_priv,
                algorithm="RS256",
                headers={"kid": "kid-main"},
            )
        elif case == "wrong-iss":
            token = pyjwt.encode(
                {"sub": "u", "iss": "https://evil.example.com", "aud": "api-svc", "exp": now + 60},
                rsa_priv,
                algorithm="RS256",
                headers={"kid": "kid-main"},
            )
        elif case == "wrong-aud":
            token = pyjwt.encode(
                {"sub": "u", "iss": "https://idp.example.com", "aud": "wrong-aud", "exp": now + 60},
                rsa_priv,
                algorithm="RS256",
                headers={"kid": "kid-main"},
            )
        elif case == "expired":
            token = pyjwt.encode(
                {"sub": "u", "iss": "https://idp.example.com", "aud": "api-svc", "exp": now - 60},
                rsa_priv,
                algorithm="RS256",
                headers={"kid": "kid-main"},
            )
        elif case == "premature":
            token = pyjwt.encode(
                {"sub": "u", "iss": "https://idp.example.com", "aud": "api-svc", "exp": now + 600, "nbf": now + 300},
                rsa_priv,
                algorithm="RS256",
                headers={"kid": "kid-main"},
            )
        else:
            token = pyjwt.encode(
                {"sub": "u", "iss": "https://idp.example.com", "aud": "api-svc", "exp": now + 60},
                "",
                algorithm="none",
                headers={"kid": "kid-main"},
            )

        with pytest.raises(ValueError):
            verifier.verify_token_sync(token)
    finally:
        verifier.close()


@pytest.mark.parametrize(
    ("config_audience", "call_audience", "token_audience", "accepted"),
    [
        pytest.param(None, None, None, True, id="no-audience-anywhere"),
        pytest.param(None, None, "api-svc", False, id="unexpected-audience-claim"),
        pytest.param(None, "api-svc", "api-svc", True, id="per-call-audience-matches"),
        pytest.param(None, "api-svc", "other-svc", False, id="per-call-audience-differs"),
        pytest.param("api-svc", None, "api-svc", True, id="configured-audience-matches"),
        pytest.param("api-svc", None, None, False, id="configured-audience-missing-from-token"),
        pytest.param("api-svc", "billing-svc", "billing-svc", True, id="per-call-audience-replaces-configured"),
        pytest.param("api-svc", "billing-svc", "api-svc", False, id="configured-audience-not-used-with-per-call"),
    ],
)
def test_jwks_verifier_checks_audience_against_configured_or_per_call_value(
    config_audience: str | None, call_audience: str | None, token_audience: str | None, accepted: bool
) -> None:
    """A token's aud claim must match the expected audience and is refused when no audience is expected."""
    rsa_priv, rsa_jwk = rsa_key_pair("kid-main")
    verifier = JWKSVerifier(
        JWKSConfig(jwks_url="https://idp.example.com/jwks.json", audience=config_audience),
        sync_client=SyncStubRequester(lambda *_: HttpResponse(200, content=encode_json_bytes({"keys": [rsa_jwk]}))),
    )
    claims: dict[str, Any] = {"sub": "u", "exp": int(time.time()) + 60}
    if token_audience is not None:
        claims["aud"] = token_audience
    token = pyjwt.encode(claims, rsa_priv, algorithm="RS256", headers={"kid": "kid-main"})
    try:
        if accepted:
            assert verifier.verify_token_sync(token, audience=call_audience).sub == "u"
        else:
            with pytest.raises(ValueError, match="JWT verification failed"):
                verifier.verify_token_sync(token, audience=call_audience)
    finally:
        verifier.close()


async def test_jwks_verifier_fetches_over_native_client() -> None:
    """A verifier without an injected client fetches its key set over the native client."""
    rsa_priv, rsa_jwk = rsa_key_pair("kid-native")
    async with WireServer(
        lambda _: WireResponse(
            headers=(("Content-Type", "application/json"),), chunks=(encode_json_bytes({"keys": [rsa_jwk]}),)
        )
    ) as server:
        verifier = JWKSVerifier(
            JWKSConfig(jwks_url=f"{server.url}/jwks.json", audience="api", allow_loopback_http=True)
        )
        token = pyjwt.encode(
            {"sub": "u", "aud": "api", "exp": int(time.time()) + 60},
            rsa_priv,
            algorithm="RS256",
            headers={"kid": "kid-native"},
        )
        principal = await verifier.verify_token(token)
        await verifier.aclose()
    assert principal.claims["sub"] == "u"
    assert [(request.method, request.target, request.header("accept")) for request in server.requests] == [
        ("GET", "/jwks.json", "application/json")
    ]


async def test_jwks_verifier_rejects_invalid_json_and_jwt_guard_bearer_edges() -> None:
    """JWKSVerifier rejects invalid JSON responses and JWTAuthGuard handles Basic, scopes, and malformed bearer."""
    rsa_priv, _ = rsa_key_pair("kid-1")
    token = pyjwt.encode(
        {"sub": "u", "exp": int(time.time()) + 60},
        rsa_priv,
        algorithm="RS256",
        headers={"kid": "kid-1"},
    )
    bad_json_verifier = JWKSVerifier(
        JWKSConfig(jwks_url="https://idp.example.com/jwks"),
        async_client=StubRequester(lambda *_: HttpResponse(200, content=b"not-json")),
    )
    try:
        with pytest.raises(ValueError):
            await bad_json_verifier.verify_token(token)
    finally:
        await bad_json_verifier.aclose()

    secret = b"test-token-placeholder-secret-32-bytes"
    hmac_token = pyjwt.encode(
        {"sub": "hmac-user", "scope": "items:read", "exp": int(time.time()) + 60}, secret, algorithm="HS256"
    )
    guard = JWTAuthGuard(secret)
    assert guard.verify_header("Basic test-token-placeholder") is None
    principal = guard.verify_header(f"Bearer {hmac_token}")
    assert principal is not None
    assert principal.sub == "hmac-user"
    assert principal.scopes == ("items:read",)
    with pytest.raises(ValueError):
        guard.verify_header("Bearer test-token-placeholder")


@pytest.mark.parametrize("bad_secret", ["", "   ", "short-hmac-secret", b"x" * 31])
def test_jwt_auth_guard_rejects_short_or_blank_hmac_secret(bad_secret: str | bytes) -> None:
    """JWTAuthGuard enforces a minimum 32-byte non-blank HMAC secret."""
    with pytest.raises(ValueError, match="secret"):
        JWTAuthGuard(bad_secret)


@pytest.mark.parametrize("bad_alg", ["HS256", "HS384", "HS512", "none", "None"])
def test_jwks_verifier_rejects_non_asymmetric_algorithms(bad_alg: str) -> None:
    """JWKSVerifier restricts JWKSConfig.algorithms to asymmetric signature algorithms."""
    with pytest.raises(ValueError, match="asymmetric"):
        JWKSVerifier(JWKSConfig(jwks_url="https://idp.example.test/jwks", algorithms=(bad_alg,)))


async def test_jwks_verifier_requires_exp_by_default_and_passes_address_policy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """JWKSVerifier requires exp unless opted out and forwards address_policy matching allow_loopback_http."""
    private_key, jwk_dict = rsa_key_pair(kid="exp-check-kid")
    jwks_body = encode_json_bytes({"keys": [jwk_dict]})
    token_without_exp = pyjwt.encode({"sub": "alice"}, private_key, algorithm="RS256", headers={"kid": "exp-check-kid"})

    strict_verifier = JWKSVerifier(
        JWKSConfig(jwks_url="https://idp.example.test/jwks"),
        async_client=StubRequester(lambda *_args: HttpResponse(200, content=jwks_body)),
    )
    try:
        with pytest.raises(ValueError, match="JWT verification failed"):
            await strict_verifier.verify_token(token_without_exp)
    finally:
        await strict_verifier.aclose()

    opt_out_verifier = JWKSVerifier(
        JWKSConfig(jwks_url="https://idp.example.test/jwks", require_exp=False),
        async_client=StubRequester(lambda *_args: HttpResponse(200, content=jwks_body)),
    )
    try:
        principal = await opt_out_verifier.verify_token(token_without_exp)
        assert principal.sub == "alice"
    finally:
        await opt_out_verifier.aclose()

    captured_async_policies: list[str | None] = []
    captured_sync_policies: list[str | None] = []

    class _CapturingAsyncClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            _ = args
            captured_async_policies.append(kwargs.get("address_policy"))

        async def request(self, method: str, url: str, **_kwargs: Any) -> HttpResponse:
            _ = (method, url)
            return HttpResponse(200, content=jwks_body)

        def close(self) -> None:
            return None

    class _CapturingSyncClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            _ = args
            captured_sync_policies.append(kwargs.get("address_policy"))

        def request(self, method: str, url: str, **_kwargs: Any) -> HttpResponse:
            _ = (method, url)
            return HttpResponse(200, content=jwks_body)

        def close(self) -> None:
            return None

    monkeypatch.setattr(jwt_mod, "AsyncHttpClient", _CapturingAsyncClient)
    monkeypatch.setattr(jwt_mod, "SyncHttpClient", _CapturingSyncClient)
    pub_verifier = JWKSVerifier(JWKSConfig(jwks_url="https://idp.example.test/jwks", allow_loopback_http=False))
    priv_verifier = JWKSVerifier(JWKSConfig(jwks_url="http://127.0.0.1:9999/jwks", allow_loopback_http=True))
    try:
        await pub_verifier._fetch_jwks_async(0.0)
        await priv_verifier._fetch_jwks_async(0.0)
        pub_verifier._fetch_jwks_sync(0.0)
        priv_verifier._fetch_jwks_sync(0.0)
    finally:
        await pub_verifier.aclose()
        await priv_verifier.aclose()
        pub_verifier.close()
        priv_verifier.close()
    assert captured_async_policies == ["public", "private"]
    assert captured_sync_policies == ["public", "private"]
