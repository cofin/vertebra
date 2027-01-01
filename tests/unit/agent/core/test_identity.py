"""Unit tests for agent core identity sources (IAP, JWKS, mTLS, SPIFFE)."""

import ipaddress
import json
import logging
import subprocess
import sys
import time
from types import SimpleNamespace
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from jwt.algorithms import ECAlgorithm, RSAAlgorithm

from tests.unit._wire import StubRequester, SyncStubRequester
from vertebra._vertebra import HttpResponse, SyncHttpClient
from vertebra.agent.core import identity as identity_mod
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    LoweredHeaders,
)
from vertebra.agent.core.guards import (
    BearerAuthGuard,
    GuardChain,
    RequireAuthenticated,
    UnauthorizedError,
)
from vertebra.agent.core.identity import (
    IAP_ASSERTION_HEADER,
    IAP_ISSUER,
    AsyncIdentitySource,
    CallableIdentitySource,
    CompositeIdentitySource,
    IapIdentitySource,
    IdentityRequest,
    JwksIdentitySource,
    MtlsIdentitySource,
    TokenInfoIdentitySource,
    extract_principal_identifier,
    is_agent_caller,
    is_agent_principal,
    is_spiffe_uri,
    parse_spiffe_uri,
    resolve_caller_identity,
)
from vertebra.agent.core.validation import is_loopback_host, parse_literal_ip
from vertebra.agent.mcp.auth import MCPAuthError
from vertebra.agent.mcp.oauth_proxy.verifiers import DEFAULT_GOOGLE_TOKENINFO_ENDPOINT, TokenInfoVerifier
from vertebra.framework.security import JWKSConfig, JWKSVerifier, RequestPathAudience
from vertebra.utils.serializers import encode_json_bytes

_TOKENINFO_NOW = 2_200_000_000.0


class _TokenInfoClock:
    """Mutable deterministic Unix clock for TokenInfoVerifier tests."""

    def __init__(self, start: float = _TOKENINFO_NOW) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now


def _json_reply(status: int, payload: Any) -> HttpResponse:
    return HttpResponse(status, [("Content-Type", "application/json")], encode_json_bytes(payload))


@pytest.mark.parametrize(
    ("cidrs", "message"), [((), "at least one trusted proxy CIDR"), (("not-a-cidr",), "Invalid trusted proxy CIDR")]
)
def test_identity_source_config_errors(cidrs: tuple[str, ...], message: str) -> None:
    """Invalid proxy policies fail during construction."""
    with pytest.raises(ValueError, match=message):
        MtlsIdentitySource(trusted_proxies=cidrs)


def test_identity_source_rejects_noncallable() -> None:
    """A non-callable identity resolver cannot produce a working policy."""
    with pytest.raises(TypeError, match="must be callable"):
        CallableIdentitySource(resolver=cast("Any", "x"))


@pytest.mark.parametrize(
    "bad_audience",
    [
        "",
        "   ",
        "http://example.com",
        "https://user:pass@example.com/path",
        "https://example.com/path?query=1",
        "/projects/abc/global/backendServices/1",
    ],
)
def test_iap_identity_source_rejects_malformed_audience(bad_audience: str) -> None:
    """Verify IapIdentitySource validates Google Cloud /projects/<number>/... and https:// audiences eagerly."""
    with pytest.raises(ValueError, match="Invalid IAP audience"):
        IapIdentitySource(bad_audience)


@pytest.mark.parametrize(
    ("scenario", "expected_user", "expected_email"),
    [
        ("valid", "accounts.google.com:12345", "alice@example.com"),
        ("wrong_key", None, None),
        ("wrong_audience", None, None),
        ("expired", None, None),
        ("plain_email_only", None, None),
    ],
)
def test_iap_identity_source_es256_verification(
    scenario: str,
    expected_user: str | None,
    expected_email: str | None,
) -> None:
    """Verify ES256 signed IAP assertion validation and fail-closed behavior on spoofed or expired headers."""
    audience = "/projects/123456789/global/backendServices/987654321"
    valid_key = ec.generate_private_key(ec.SECP256R1())
    wrong_key = ec.generate_private_key(ec.SECP256R1())
    public_jwk = json.loads(ECAlgorithm.to_jwk(valid_key.public_key()))
    public_jwk["kid"] = "iap-test-kid-1"
    source = IapIdentitySource(audience, jwks={"keys": [public_jwk]})

    if scenario == "plain_email_only":
        headers = {"x-goog-authenticated-user-email": "accounts.google.com:attacker@example.com"}
        assert source.resolve(IdentityRequest(headers=headers)) is None
        return

    now = int(time.time())
    signing_key = wrong_key if scenario == "wrong_key" else valid_key
    token_aud = "/projects/999/global/backendServices/1" if scenario == "wrong_audience" else audience
    token_exp = now - 60 if scenario == "expired" else now + 300
    token = jwt.encode(
        {
            "iss": IAP_ISSUER,
            "aud": token_aud,
            "sub": "accounts.google.com:12345",
            "email": "alice@example.com",
            "iat": now - 10,
            "exp": token_exp,
        },
        signing_key,
        algorithm="ES256",
        headers={"kid": "iap-test-kid-1"},
    )
    resolved = source.resolve(IdentityRequest(headers={IAP_ASSERTION_HEADER: token}))
    if expected_user is None:
        assert resolved is None
    else:
        assert resolved is not None
        assert resolved.user_id == expected_user
        assert resolved.email == expected_email
        assert resolved.auth_scheme == "iap"


def test_iap_identity_source_unreachable_jwk_url_fails_closed() -> None:
    """Verify JWK endpoint transport errors fail closed (None) without leaking exceptions."""
    audience = "/projects/123456789/global/backendServices/987654321"
    key = ec.generate_private_key(ec.SECP256R1())
    now = int(time.time())
    token = jwt.encode(
        {"iss": IAP_ISSUER, "aud": audience, "sub": "user-1", "iat": now, "exp": now + 60},
        key,
        algorithm="ES256",
        headers={"kid": "missing-kid"},
    )
    failing_client = SyncStubRequester(lambda *_args: HttpResponse(503, content=b"unavailable"))
    source = IapIdentitySource(
        audience,
        key_url="https://127.0.0.1:1/unreachable-jwks",
        sync_client=failing_client,
    )
    assert source.resolve(IdentityRequest(headers={IAP_ASSERTION_HEADER: token})) is None


@pytest.mark.parametrize(
    ("min_refresh_interval_seconds", "expected_fetches"),
    [
        pytest.param(3600.0, 1, id="refetch-held-back-inside-interval"),
        pytest.param(0.0, 3, id="refetch-on-every-miss-without-interval"),
    ],
)
def test_iap_identity_source_limits_key_set_refetches_for_unknown_key_ids(
    min_refresh_interval_seconds: float,
    expected_fetches: int,
) -> None:
    """An unknown key id refetches the key set at most once per interval, and cached keys keep verifying."""
    audience = "/projects/123456789/global/backendServices/987654321"
    known_key = ec.generate_private_key(ec.SECP256R1())
    rotated_key = ec.generate_private_key(ec.SECP256R1())
    public_jwk = json.loads(ECAlgorithm.to_jwk(known_key.public_key()))
    public_jwk["kid"] = "iap-known-kid"
    fetched_urls: list[str] = []

    def serve_jwk_set(_method: str, url: str, _headers: Any, _body: Any) -> HttpResponse:
        fetched_urls.append(url)
        return HttpResponse(200, content=encode_json_bytes({"keys": [public_jwk]}))

    key_url = "https://keys.example.test/iap-jwk"
    source = IapIdentitySource(
        audience,
        key_url=key_url,
        min_refresh_interval_seconds=min_refresh_interval_seconds,
        sync_client=SyncStubRequester(serve_jwk_set),
    )
    now = int(time.time())
    claims = {"iss": IAP_ISSUER, "aud": audience, "sub": "user-1", "iat": now, "exp": now + 60}
    unknown = jwt.encode(claims, rotated_key, algorithm="ES256", headers={"kid": "iap-rotated-kid"})
    known = jwt.encode(claims, known_key, algorithm="ES256", headers={"kid": "iap-known-kid"})

    unknown_request = IdentityRequest(headers={IAP_ASSERTION_HEADER: unknown})
    assert [source.resolve(unknown_request) for _ in range(3)] == [None, None, None]
    assert fetched_urls == [key_url] * expected_fetches

    resolved = source.resolve(IdentityRequest(headers={IAP_ASSERTION_HEADER: known}))
    assert resolved is not None
    assert resolved.user_id == "user-1"
    assert fetched_urls == [key_url] * expected_fetches


def test_iap_identity_source_rejects_negative_refresh_interval() -> None:
    """IapIdentitySource refuses a negative minimum refresh interval."""
    with pytest.raises(ValueError, match="min_refresh_interval_seconds must be non-negative"):
        IapIdentitySource("/projects/123456789/global/backendServices/987654321", min_refresh_interval_seconds=-1.0)


@pytest.mark.parametrize(
    ("token_case", "expect_valid"),
    [
        ("valid", True),
        ("missing", False),
        ("expired", False),
        ("tampered", False),
        ("wrong_audience", False),
    ],
)
async def test_jwks_identity_source_agent_context_and_bearer_guard(
    token_case: str,
    expect_valid: bool,
) -> None:
    """Verify JwksIdentitySource, AgentContext, and BearerAuthGuard propagate claims and reject invalid JWTs."""
    rsa_priv = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    other_priv = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk_doc = json.loads(RSAAlgorithm.to_jwk(rsa_priv.public_key()))
    jwk_doc["kid"] = "agent-rsa-1"
    jwk_doc["alg"] = "RS256"
    jwk_doc["use"] = "sig"

    def _jwks_response(*_: Any) -> HttpResponse:
        return HttpResponse(200, content=encode_json_bytes({"keys": [jwk_doc]}))

    sync_client = SyncStubRequester(_jwks_response)
    async_client = StubRequester(_jwks_response)
    verifier = JWKSVerifier(
        JWKSConfig(
            jwks_url="https://idp.example.com/.well-known/jwks.json",
            issuer="https://idp.example.com",
            audience="agent-api",
        ),
        async_client=async_client,
        sync_client=sync_client,
    )
    source = JwksIdentitySource(verifier)
    bearer_guard = BearerAuthGuard(verifier, required_scopes=("agents:run",))
    auth_guard = RequireAuthenticated(jwks_verifier=verifier, required_scopes=("agents:run",))

    try:
        now = int(time.time())
        headers: dict[str, str] = {}
        if token_case != "missing":
            signing_key = other_priv if token_case == "tampered" else rsa_priv
            exp = now - 60 if token_case == "expired" else now + 300
            aud = "wrong-aud" if token_case == "wrong_audience" else "agent-api"
            token = jwt.encode(
                {
                    "sub": "user-42",
                    "tenant_id": "tenant-alpha",
                    "scope": "agents:run tools:read",
                    "iss": "https://idp.example.com",
                    "aud": aud,
                    "exp": exp,
                },
                signing_key,
                algorithm="RS256",
                headers={"kid": "agent-rsa-1"},
            )
            headers["Authorization"] = f"Bearer {token}"

        ctx_sync = AgentContext.from_headers(headers, identity_source=source)
        fake_conn = SimpleNamespace(
            headers=headers,
            scope={"type": "http", "headers": [(k.lower().encode(), v.encode()) for k, v in headers.items()]},
        )
        ctx_with_headers = AgentContext(metadata={"headers": headers})

        if expect_valid:
            assert ctx_sync.identity.is_authenticated is True
            assert ctx_sync.identity.user_id == "user-42"
            assert ctx_sync.identity.tenant_id == "tenant-alpha"
            assert ctx_sync.identity.scopes == ("agents:run", "tools:read")
            assert ctx_sync.identity.auth_scheme == "jwt"

            await GuardChain((bearer_guard,)).execute(AgentContext(), connection=fake_conn, route_handler="route")
            conn_identity = fake_conn.scope["user"]
            assert isinstance(conn_identity, CallerIdentity)
            assert conn_identity.user_id == "user-42"
            assert conn_identity.tenant_id == "tenant-alpha"
            assert conn_identity.scopes == ("agents:run", "tools:read")

            await auth_guard(ctx_with_headers)
            assert ctx_with_headers.identity.user_id == "user-42"
            assert ctx_with_headers.identity.tenant_id == "tenant-alpha"
            assert ctx_with_headers.identity.scopes == ("agents:run", "tools:read")
        else:
            assert ctx_sync.identity.is_authenticated is False
            assert ctx_sync.identity.user_id is None
            assert ctx_sync.identity.scopes == ()

            with pytest.raises(UnauthorizedError) as exc_info:
                await GuardChain((bearer_guard,)).execute(AgentContext(), connection=fake_conn, route_handler="route")
            assert exc_info.value.status_code == 401

            with pytest.raises(UnauthorizedError) as guard_exc:
                await auth_guard(ctx_with_headers)
            assert guard_exc.value.status_code == 401
            assert ctx_with_headers.identity.is_authenticated is False
    finally:
        await verifier.aclose()
        verifier.close()


def test_iap_identity_source_custom_header_https_aud_lifetime_and_federated_claims() -> None:
    """IapIdentitySource supports HTTPS/callable audiences, custom headers, lifetime caps, and federated claims."""
    key = ec.generate_private_key(ec.SECP256R1())
    pub_jwk = json.loads(ECAlgorithm.to_jwk(key.public_key()))
    pub_jwk["kid"] = "fed-1"
    now = int(time.time())

    source = IapIdentitySource(
        lambda req: f"https://svc.example.com{req.raw_path}",
        header_name="X-Proxy-Assertion",
        issuer="https://proxy.example.com",
        jwks={"keys": [pub_jwk]},
        max_lifetime_seconds=300,
        additional_claim_names=("org_unit", "missing_claim"),
    )
    claims = {
        "iss": "https://proxy.example.com",
        "aud": "https://svc.example.com/mcp",
        "sub": "accounts.google.com:555",
        "email": "dev@example.com",
        "identity_source": "workforce",
        "workforce_identity": "pool/user-555",
        "iam_principal": "principal://agents.global.example/ns/prod/a/1",
        "hd": "example.com",
        "azp": "client-xyz",
        "org_unit": "platform",
        "iat": now,
        "exp": now + 180,
    }
    tok = jwt.encode(claims, key, algorithm="ES256", headers={"kid": "fed-1"})

    resolved = source.resolve(IdentityRequest(headers={"x-proxy-assertion": tok}, raw_path="/mcp"))
    assert resolved is not None
    assert resolved.user_id == "accounts.google.com:555"
    assert resolved.identity_source == "workforce"
    assert resolved.workforce_identity == "pool/user-555"
    assert resolved.iam_principal == "principal://agents.global.example/ns/prod/a/1"
    assert resolved.hd == "example.com"
    assert resolved.azp == "client-xyz"
    assert dict(resolved.additional_claims) == {"org_unit": "platform"}
    with pytest.raises(TypeError):
        resolved.additional_claims["extra"] = "blocked"

    dup_headers = LoweredHeaders.from_pairs([("x-proxy-assertion", tok), ("x-proxy-assertion", tok)], lowered=True)
    assert source.resolve(IdentityRequest(headers=dup_headers, raw_path="/mcp")) is None
    assert (
        source.resolve(IdentityRequest(headers={"x-proxy-assertion": tok, "X-Proxy-Assertion": tok}, raw_path="/mcp"))
        is None
    )

    too_long = jwt.encode({**claims, "exp": now + 601}, key, algorithm="ES256", headers={"kid": "fed-1"})
    assert source.resolve(IdentityRequest(headers={"x-proxy-assertion": too_long}, raw_path="/mcp")) is None

    oversized = IapIdentitySource("https://svc.example.com/mcp", jwks={"keys": [pub_jwk]}, max_assertion_bytes=16)
    assert oversized.resolve(IdentityRequest(headers={IAP_ASSERTION_HEADER: tok})) is None

    oversized_jwks_source = IapIdentitySource(
        "https://svc.example.com/mcp",
        key_url="https://keys.example.test/jwks",
        max_jwks_bytes=8,
        sync_client=SyncStubRequester(lambda *_: HttpResponse(200, content=encode_json_bytes({"keys": [pub_jwk]}))),
    )
    assert oversized_jwks_source.resolve(IdentityRequest(headers={IAP_ASSERTION_HEADER: tok})) is None

    optional_sub_source = IapIdentitySource(
        "https://svc.example.com/mcp",
        issuer="https://proxy.example.com",
        jwks={"keys": [pub_jwk]},
        subject_required=False,
    )
    no_sub_tok = jwt.encode(
        {"iss": "https://proxy.example.com", "aud": "https://svc.example.com/mcp", "iat": now, "exp": now + 60},
        key,
        algorithm="ES256",
        headers={"kid": "fed-1"},
    )
    no_sub_identity = optional_sub_source.resolve(IdentityRequest(headers={IAP_ASSERTION_HEADER: no_sub_tok}))
    assert no_sub_identity is not None
    assert no_sub_identity.is_authenticated is False


@pytest.mark.parametrize(
    ("value", "expected_spiffe", "expected_agent"),
    [
        ("spiffe://example.org/ns/default/sa/worker", True, True),
        ("spiffe://trust.domain", True, True),
        ("spiffe://UPPER.example/sa/a", False, False),
        ("spiffe://example.org/a/../b", False, False),
        ("spiffe://example.org/a?q=1", False, False),
        ("spiffe://example.org:8443/a", False, False),
        ("principal://agents.global.123/locations/global/agents/a1", False, True),
        ("principalSet://agents.global.123/groups/g1", False, True),
        ("principal://agents-nonprod.global.123/agents/a1", False, True),
        ("principalSet://agents-nonprod.global.123/groups/g1", False, True),
        ("principal://agents.global.", False, False),
        ("accounts.google.com:12345", False, False),
    ],
)
def test_spiffe_and_agent_principal_helpers(value: str, expected_spiffe: bool, expected_agent: bool) -> None:
    """Validate SPIFFE URI parsing and federated agent principal prefix classification."""
    assert is_spiffe_uri(value) is expected_spiffe
    assert is_agent_principal(value) is expected_agent
    if expected_spiffe:
        parsed = parse_spiffe_uri(value)
        assert parsed is not None
        assert parsed.uri == value


def test_extract_principal_identifier_prefers_iam_principal_over_sub() -> None:
    """extract_principal_identifier and is_agent_caller read iam_principal before sub/user_id."""
    claims = {"sub": "user-123", "iam_principal": "principal://agents.global.1/a/1"}
    assert extract_principal_identifier(claims) == "principal://agents.global.1/a/1"
    assert is_agent_caller(claims) is True

    identity = CallerIdentity(user_id="user-123", iam_principal="spiffe://example.org/agent")
    assert extract_principal_identifier(identity) == "spiffe://example.org/agent"
    assert is_agent_caller(identity) is True

    human = CallerIdentity(user_id="user-123")
    assert extract_principal_identifier(human) == "user-123"
    assert is_agent_caller(human) is False


def test_mtls_and_iap_identity_sources_cache_networks_and_jwks(monkeypatch: pytest.MonkeyPatch) -> None:
    """MtlsIdentitySource caches ip_network objects and IapIdentitySource caches parsed PyJWK keys."""
    network_calls = 0
    real_ip_network = ipaddress.ip_network

    def counting_ip_network(address: Any, strict: bool = True) -> Any:
        nonlocal network_calls
        network_calls += 1
        return real_ip_network(address, strict=strict)

    monkeypatch.setattr(ipaddress, "ip_network", counting_ip_network)
    mtls = MtlsIdentitySource(trusted_proxies=("10.20.0.0/16",))
    assert network_calls == 1
    req = IdentityRequest(
        headers=LoweredHeaders.from_pairs([("x-vertebra-mtls-subject", "CN=svc")], lowered=True),
        peer="10.20.1.5",
    )
    for _ in range(5):
        resolved = mtls.resolve(req)
        assert resolved is not None
        assert resolved.client_cert_subject == "CN=svc"
    assert network_calls == 1

    private_key = ec.generate_private_key(ec.SECP256R1())
    jwk_dict = jwt.PyJWK.from_json(jwt.algorithms.ECAlgorithm.to_jwk(private_key.public_key()))._jwk_data
    jwk_dict["kid"] = "k-cache"
    jwk_dict["alg"] = "ES256"

    from_dict_calls = 0
    real_from_dict = jwt.PyJWK.from_dict

    def counting_from_dict(obj: dict[str, Any], algorithm: str | None = None) -> Any:
        nonlocal from_dict_calls
        from_dict_calls += 1
        return real_from_dict(obj, algorithm=algorithm)

    monkeypatch.setattr(jwt.PyJWK, "from_dict", staticmethod(counting_from_dict))
    iap = IapIdentitySource(
        audience="/projects/123456/global/backendServices/789",
        jwks={"keys": [jwk_dict]},
    )
    assert from_dict_calls == 1

    now = int(time.time())
    token = jwt.encode(
        {
            "iss": IAP_ISSUER,
            "aud": "/projects/123456/global/backendServices/789",
            "sub": "user-1",
            "email": "user@example.com",
            "iat": now,
            "exp": now + 120,
        },
        private_key,
        algorithm="ES256",
        headers={"kid": "k-cache"},
    )
    iap_req = IdentityRequest(
        headers=LoweredHeaders.from_pairs([(IAP_ASSERTION_HEADER, token)], lowered=True),
    )
    for _ in range(5):
        caller = iap.resolve(iap_req)
        assert caller is not None
        assert caller.user_id == "user-1"
    assert from_dict_calls == 1


@pytest.mark.parametrize(
    ("raw_path", "expect_authenticated"),
    [
        ("/mcp/team-a", True),
        ("/mcp/team-b", False),
        (None, False),
    ],
)
async def test_resolve_caller_identity_forwards_raw_path_and_iap_request_path_audience(
    raw_path: str | None,
    expect_authenticated: bool,
) -> None:
    """resolve_caller_identity returns None for anonymous calls and forwards raw_path into IdentityRequest."""
    assert await resolve_caller_identity(None, {}, None, raw_path=raw_path) is None

    seen_requests: list[IdentityRequest] = []

    def recording_resolver(request: IdentityRequest) -> CallerIdentity | None:
        seen_requests.append(request)
        return CallerIdentity(user_id="recorded")

    recorded = await resolve_caller_identity(
        CallableIdentitySource(resolver=recording_resolver),
        LoweredHeaders.from_pairs([("x-test", "1"), ("x-test", "2")], lowered=True),
        "10.0.0.9",
        raw_path=raw_path,
    )
    assert recorded is not None
    assert recorded.user_id == "recorded"
    assert len(seen_requests) == 1
    assert seen_requests[0].raw_path == raw_path
    assert seen_requests[0].peer == "10.0.0.9"
    assert isinstance(seen_requests[0].headers, LoweredHeaders)
    assert "x-test" in seen_requests[0].headers.duplicates

    key = ec.generate_private_key(ec.SECP256R1())
    public_jwk = json.loads(ECAlgorithm.to_jwk(key.public_key()))
    public_jwk["kid"] = "iap-raw-path-1"
    now = int(time.time())
    token = jwt.encode(
        {
            "iss": IAP_ISSUER,
            "aud": "https://svc.example.com/mcp/team-a",
            "sub": "accounts.google.com:77",
            "email": "team-a@example.com",
            "iat": now - 10,
            "exp": now + 300,
        },
        key,
        algorithm="ES256",
        headers={"kid": "iap-raw-path-1"},
    )
    iap_source = IapIdentitySource(
        audience=RequestPathAudience("https://svc.example.com"),
        jwks={"keys": [public_jwk]},
    )
    resolved = await resolve_caller_identity(
        iap_source,
        {IAP_ASSERTION_HEADER: token},
        "10.0.0.1",
        raw_path=raw_path,
    )
    if expect_authenticated:
        assert resolved is not None
        assert resolved.user_id == "accounts.google.com:77"
        assert resolved.email == "team-a@example.com"
        assert resolved.auth_scheme == "iap"
    else:
        assert resolved is None


def test_tokeninfo_identity_source_constructor_defaults_and_verifier_passthrough() -> None:
    """TokenInfoIdentitySource defaults to Google's tokeninfo endpoint or keeps an explicit verifier."""
    default_source = TokenInfoIdentitySource()
    assert default_source.verifier.endpoint == DEFAULT_GOOGLE_TOKENINFO_ENDPOINT
    assert isinstance(default_source, AsyncIdentitySource)

    explicit_verifier = TokenInfoVerifier(
        endpoint="https://auth.example.com/tokeninfo",
        client=StubRequester(lambda *_: HttpResponse(401, content=b"{}")),
        sync_client=SyncStubRequester(lambda *_: HttpResponse(401, content=b"{}")),
    )
    wrapped = TokenInfoIdentitySource(explicit_verifier, tenant_claim="org_id", roles_claim="groups")
    assert wrapped.verifier is explicit_verifier
    assert wrapped.tenant_claim == "org_id"
    assert wrapped.roles_claim == "groups"


def test_tokeninfo_identity_source_rejects_empty_endpoint() -> None:
    """TokenInfoIdentitySource passes an empty endpoint through so TokenInfoVerifier fails closed."""
    with pytest.raises(ValueError, match="Invalid OAuth URL"):
        TokenInfoIdentitySource(endpoint="")


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"endpoint": "https://auth.example.com/tokeninfo"}, id="endpoint"),
        pytest.param({"endpoint": None}, id="endpoint-none"),
        pytest.param({"audience": "client-aud"}, id="audience"),
        pytest.param({"issuer": "https://issuer.example.com"}, id="issuer"),
        pytest.param({"required_scopes": ()}, id="required-scopes"),
        pytest.param({"require_email_verified": False}, id="require-email-verified"),
        pytest.param({"use_bearer_header": False}, id="use-bearer-header"),
        pytest.param({"ttl_seconds": 60.0}, id="ttl-seconds"),
        pytest.param({"max_cache_entries": 1024}, id="max-cache-entries"),
        pytest.param({"allow_insecure_localhost": False}, id="allow-insecure-localhost"),
        pytest.param({"client": StubRequester(lambda *_: HttpResponse(401, content=b"{}"))}, id="client"),
        pytest.param({"sync_client": SyncStubRequester(lambda *_: HttpResponse(401, content=b"{}"))}, id="sync-client"),
        pytest.param({"dns_resolver": lambda _host: ("93.184.216.34",)}, id="dns-resolver"),
        pytest.param({"clock": time.time}, id="clock"),
    ],
)
def test_tokeninfo_identity_source_rejects_verifier_with_verifier_kwargs(kwargs: dict[str, Any]) -> None:
    """TokenInfoIdentitySource rejects combining an explicit verifier with verifier-construction kwargs."""
    explicit_verifier = TokenInfoVerifier(
        endpoint="https://auth.example.com/tokeninfo",
        client=StubRequester(lambda *_: HttpResponse(401, content=b"{}")),
        sync_client=SyncStubRequester(lambda *_: HttpResponse(401, content=b"{}")),
    )
    with pytest.raises(ValueError, match="either verifier or verifier options"):
        TokenInfoIdentitySource(explicit_verifier, **kwargs)


@pytest.mark.parametrize(
    ("headers", "status", "payload", "expected_authenticated"),
    [
        (
            {"Authorization": "Bearer test-opaque-token-placeholder"},
            200,
            {
                "sub": "oauth-user-1",
                "email": "oauth@example.com",
                "org_id": "tenant-omega",
                "groups": ["admin", "ops"],
                "scope": "mcp:read mcp:write",
                "aud": "https://api.example.com",
                "exp": 4_102_444_800,
            },
            True,
        ),
        ({}, 200, {"sub": "ignored", "exp": 4_102_444_800}, False),
        ({"Authorization": "Basic dXNlcjpwYXNz"}, 200, {"sub": "ignored", "exp": 4_102_444_800}, False),
        ({"Authorization": "Bearer    "}, 200, {"sub": "ignored", "exp": 4_102_444_800}, False),
        (
            {"Authorization": "Bearer test-opaque-token-placeholder"},
            401,
            {"error": "invalid_token"},
            False,
        ),
        (
            {"Authorization": "Bearer test-opaque-token-placeholder"},
            200,
            {"sub": "oauth-user-1", "aud": "https://other.example.com", "exp": 4_102_444_800},
            False,
        ),
    ],
)
async def test_tokeninfo_identity_source_sync_and_async_resolution(
    headers: dict[str, str],
    status: int,
    payload: dict[str, Any],
    expected_authenticated: bool,
) -> None:
    """TokenInfoIdentitySource resolves valid opaque Bearer tokens and fails closed on missing or invalid tokens."""
    body = encode_json_bytes(payload)
    async_client = StubRequester(lambda *_: HttpResponse(status, content=body))
    sync_client = SyncStubRequester(lambda *_: HttpResponse(status, content=body))
    source = TokenInfoIdentitySource(
        endpoint="https://auth.example.com/tokeninfo",
        audience="https://api.example.com",
        client=async_client,
        sync_client=sync_client,
        tenant_claim="org_id",
        roles_claim="groups",
    )
    request = IdentityRequest(headers=headers, peer="10.0.0.5", raw_path="/mcp")

    sync_identity = source.resolve(request)
    async_identity = await source.resolve_async(request)
    dispatched_identity = await resolve_caller_identity(source, headers, "10.0.0.5", raw_path="/mcp")

    for identity in (sync_identity, async_identity, dispatched_identity):
        if expected_authenticated:
            assert identity is not None
            assert identity.user_id == "oauth-user-1"
            assert identity.email == "oauth@example.com"
            assert identity.tenant_id == "tenant-omega"
            assert identity.roles == ("admin", "ops")
            assert identity.scopes == ("mcp:read", "mcp:write")
            assert identity.auth_scheme == "jwt"
        else:
            assert identity is None


@pytest.mark.parametrize(
    "import_statement",
    [
        "import vertebra.agent.core.identity, vertebra.agent.mcp.auth, vertebra.agent.mcp.oauth_proxy.verifiers",
        "import vertebra.agent.mcp.auth, vertebra.agent.core.identity, vertebra.agent.mcp.oauth_proxy.verifiers",
        "from vertebra.agent.core.identity import TokenInfoIdentitySource; TokenInfoIdentitySource()",
    ],
)
def test_tokeninfo_identity_source_has_no_circular_imports(import_statement: str) -> None:
    """Fresh Python interpreters import identity, mcp.auth, and verifiers in any order without circular imports."""
    completed = subprocess.run(
        [sys.executable, "-c", import_statement],
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr


def test_composite_identity_source_rejects_empty_and_copies_sources() -> None:
    """CompositeIdentitySource requires at least one source and stores an immutable tuple copy."""
    with pytest.raises(ValueError, match="at least one identity source"):
        CompositeIdentitySource([])

    first = CallableIdentitySource(resolver=lambda _: None)
    second = CallableIdentitySource(resolver=lambda _: None)
    mutable_sources = [first, second]
    composite = CompositeIdentitySource(mutable_sources)
    mutable_sources.clear()
    assert composite.sources == (first, second)
    assert isinstance(composite, AsyncIdentitySource)


@pytest.mark.parametrize(
    ("first_result", "second_mode", "third_called", "expected_user"),
    [
        (CallerIdentity(user_id="iap-user", auth_scheme="iap"), "tokeninfo_valid", False, "iap-user"),
        (None, "tokeninfo_valid", False, "tokeninfo-user"),
        (CallerIdentity(), "tokeninfo_valid", False, "tokeninfo-user"),
        (None, "tokeninfo_invalid", True, "fallback-user"),
        (CallerIdentity(), "none", True, None),
    ],
)
async def test_composite_identity_source_ordering_skip_and_short_circuit(
    first_result: CallerIdentity | None,
    second_mode: str,
    third_called: bool,
    expected_user: str | None,
) -> None:
    """CompositeIdentitySource skips None or unauthenticated results and short-circuits on the first valid caller."""
    sync_calls: list[str] = []
    async_calls: list[str] = []

    def first_sync(_: IdentityRequest) -> CallerIdentity | None:
        sync_calls.append("first")
        return first_result

    def first_async(_: IdentityRequest) -> CallerIdentity | None:
        async_calls.append("first")
        return first_result

    def make_tokeninfo(calls: list[str]) -> TokenInfoIdentitySource:
        if second_mode == "tokeninfo_valid":
            status = 200
            body = encode_json_bytes({"sub": "tokeninfo-user", "email": "tok@example.com", "exp": 4_102_444_800})
        else:
            status = 401
            body = encode_json_bytes({"error": "invalid_token"})

        def async_handler(*_: Any) -> HttpResponse:
            calls.append("second")
            return HttpResponse(status, content=body)

        def sync_handler(*_: Any) -> HttpResponse:
            calls.append("second")
            return HttpResponse(status, content=body)

        return TokenInfoIdentitySource(
            endpoint="https://auth.example.com/tokeninfo",
            client=StubRequester(async_handler),
            sync_client=SyncStubRequester(sync_handler),
        )

    def make_second(calls: list[str]) -> Any:
        if second_mode == "none":

            def return_none(_: IdentityRequest) -> CallerIdentity | None:
                calls.append("second")
                return None

            return CallableIdentitySource(resolver=return_none)
        return make_tokeninfo(calls)

    def third_resolver(calls: list[str]) -> CallableIdentitySource:
        def resolve(_: IdentityRequest) -> CallerIdentity | None:
            calls.append("third")
            return CallerIdentity(user_id="fallback-user") if expected_user == "fallback-user" else None

        return CallableIdentitySource(resolver=resolve)

    headers = {"Authorization": "Bearer test-opaque-token-placeholder"}
    request = IdentityRequest(headers=headers, peer="10.0.0.2", raw_path="/mcp")

    sync_composite = CompositeIdentitySource(
        [CallableIdentitySource(resolver=first_sync), make_second(sync_calls), third_resolver(sync_calls)]
    )
    async_composite = CompositeIdentitySource(
        [CallableIdentitySource(resolver=first_async), make_second(async_calls), third_resolver(async_calls)]
    )

    sync_resolved = sync_composite.resolve(request)
    async_resolved = await resolve_caller_identity(async_composite, headers, "10.0.0.2", raw_path="/mcp")

    for resolved, calls in ((sync_resolved, sync_calls), (async_resolved, async_calls)):
        if expected_user is None:
            assert resolved is None
        else:
            assert resolved is not None
            assert resolved.user_id == expected_user
        assert ("third" in calls) is third_called
        if first_result is not None and first_result.is_authenticated:
            assert calls == ["first"]
        else:
            assert calls[0] == "first"
            assert calls[1] == "second"


@pytest.mark.parametrize(
    ("aud_field", "expiry_fields", "expect_derived_exp"),
    [
        ("aud", {"exp": int(_TOKENINFO_NOW + 120)}, False),
        ("azp", {"exp": str(int(_TOKENINFO_NOW + 120))}, False),
        ("aud", {"expires_in": 120}, True),
        ("azp", {"expires_in": "120"}, True),
    ],
)
@pytest.mark.parametrize("mode", ["async", "sync"])
async def test_tokeninfo_verifier_post_form_and_claim_normalization(
    aud_field: str,
    expiry_fields: dict[str, Any],
    expect_derived_exp: bool,
    mode: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """TokenInfoVerifier sends POST form access_token without query params and validates aud/azp and exp/expires_in."""
    clock = _TokenInfoClock()
    raw_token = "test-opaque-token-placeholder"
    expected_client_id = "example-client.apps.example"
    payload: dict[str, Any] = {
        "sub": "  alice  ",
        aud_field: expected_client_id,
        "iss": "https://accounts.example",
        "scope": "openid email",
        "email": "alice@example.com",
        "email_verified": "true",
        **expiry_fields,
    }

    def handle(method: str, url: str, headers: list[tuple[str, str]], body: bytes) -> HttpResponse:
        lowered = {k.lower(): v for k, v in headers}
        assert method.upper() == "POST"
        assert url == DEFAULT_GOOGLE_TOKENINFO_ENDPOINT
        assert urlsplit(url).query == ""
        assert raw_token not in url
        assert lowered["content-type"] == "application/x-www-form-urlencoded"
        assert lowered["accept"] == "application/json"
        assert parse_qs(body.decode("utf-8")) == {"access_token": [raw_token]}
        return _json_reply(200, payload)

    async_transport = StubRequester(handle)
    sync_transport = SyncStubRequester(handle)
    verifier = TokenInfoVerifier(
        audience=expected_client_id,
        issuer="https://accounts.example",
        required_scopes=("openid",),
        require_email_verified=True,
        client=async_transport,
        sync_client=sync_transport,
        clock=clock,
    )
    assert verifier.endpoint == DEFAULT_GOOGLE_TOKENINFO_ENDPOINT
    assert verifier.audiences == (expected_client_id,)
    assert verifier.issuer == "https://accounts.example"
    assert verifier.use_bearer_header is False
    assert verifier.ttl_seconds == 60.0

    with caplog.at_level(logging.DEBUG):
        principal = await verifier(raw_token) if mode == "async" else verifier.verify_token_sync(raw_token)

    assert principal.sub == "alice"
    assert principal.scopes == ("openid", "email")
    if expect_derived_exp:
        assert principal.claims["exp"] == int(_TOKENINFO_NOW + 120)
    assert raw_token not in repr(verifier)
    assert raw_token not in repr(verifier._cache)
    assert raw_token not in caplog.text
    assert len(async_transport.calls) == (1 if mode == "async" else 0)
    assert len(sync_transport.calls) == (1 if mode == "sync" else 0)


@pytest.mark.parametrize("email_verified_value", ["true", True])
async def test_tokeninfo_verifier_bearer_userinfo_allows_absent_exp(email_verified_value: str | bool) -> None:
    """use_bearer_header=True sends GET with Authorization Bearer header and permits omitted exp."""
    userinfo_url = "https://openidconnect.example/v1/userinfo"
    raw_token = "test-opaque-token-placeholder"

    def handle(method: str, url: str, headers: list[tuple[str, str]], body: bytes) -> HttpResponse:
        lowered = {k.lower(): v for k, v in headers}
        assert method.upper() == "GET"
        assert url == userinfo_url
        assert urlsplit(url).query == ""
        assert lowered["authorization"] == f"Bearer {raw_token}"
        assert lowered["accept"] == "application/json"
        assert body == b""
        return _json_reply(200, {"sub": "user-42", "email_verified": email_verified_value})

    transport = StubRequester(handle)
    verifier = TokenInfoVerifier(
        userinfo_url,
        use_bearer_header=True,
        require_email_verified=True,
        ttl_seconds=30.0,
        client=transport,
        clock=_TokenInfoClock(),
    )
    assert verifier.use_bearer_header is True
    principal = await verifier.verify_token(raw_token)
    assert principal.sub == "user-42"
    assert principal.scopes == ()
    assert raw_token not in repr(verifier)
    assert len(transport.calls) == 1


@pytest.mark.parametrize(
    ("response", "match_msg"),
    [
        (_json_reply(401, {"error": "invalid_token"}), "invalid status"),
        (HttpResponse(200, [("Content-Type", "application/json")], b"{bad-json"), "valid JSON"),
        (_json_reply(200, ["not-a-mapping"]), "JSON object"),
        (
            _json_reply(200, {"exp": int(_TOKENINFO_NOW + 60), "aud": "expected-aud", "iss": "https://issuer.example"}),
            "subject",
        ),
        (_json_reply(200, {"sub": "   ", "exp": int(_TOKENINFO_NOW + 60), "aud": "expected-aud"}), "subject"),
        (_json_reply(200, {"sub": "u1", "aud": "expected-aud", "iss": "https://issuer.example"}), "expiry"),
        (
            _json_reply(
                200,
                {
                    "sub": "u1",
                    "exp": int(_TOKENINFO_NOW - 1),
                    "aud": "expected-aud",
                    "iss": "https://issuer.example",
                },
            ),
            "expired",
        ),
        (
            _json_reply(200, {"sub": "u1", "exp": True, "aud": "expected-aud", "iss": "https://issuer.example"}),
            "invalid exp",
        ),
        (
            _json_reply(200, {"sub": "u1", "expires_in": "0", "aud": "expected-aud", "iss": "https://issuer.example"}),
            "invalid expires_in",
        ),
        (
            _json_reply(
                200, {"sub": "u1", "expires_in": "nope", "aud": "expected-aud", "iss": "https://issuer.example"}
            ),
            "invalid expires_in",
        ),
        (
            _json_reply(
                200,
                {
                    "sub": "u1",
                    "exp": int(_TOKENINFO_NOW + 60),
                    "aud": "wrong-aud",
                    "azp": "also-wrong",
                    "iss": "https://issuer.example",
                },
            ),
            "audience",
        ),
        (
            _json_reply(
                200,
                {
                    "sub": "u1",
                    "exp": int(_TOKENINFO_NOW + 60),
                    "aud": "expected-aud",
                    "iss": "https://wrong.example",
                },
            ),
            "issuer",
        ),
        (
            _json_reply(
                200,
                {
                    "sub": "u1",
                    "exp": int(_TOKENINFO_NOW + 60),
                    "aud": "expected-aud",
                    "iss": "https://issuer.example",
                    "scope": "openid",
                    "email_verified": "true",
                },
            ),
            "scopes",
        ),
        (
            _json_reply(
                200,
                {
                    "sub": "u1",
                    "exp": int(_TOKENINFO_NOW + 60),
                    "aud": "expected-aud",
                    "iss": "https://issuer.example",
                    "scope": "openid email",
                    "email_verified": "false",
                },
            ),
            "email",
        ),
        (
            _json_reply(
                200,
                {
                    "sub": "u1",
                    "exp": int(_TOKENINFO_NOW + 60),
                    "aud": "expected-aud",
                    "iss": "https://issuer.example",
                    "scope": "openid email",
                    "email_verified": False,
                },
            ),
            "email",
        ),
        (
            _json_reply(
                200,
                {
                    "sub": "u1",
                    "exp": int(_TOKENINFO_NOW + 60),
                    "aud": "expected-aud",
                    "iss": "https://issuer.example",
                    "scope": "openid email",
                },
            ),
            "email",
        ),
    ],
)
async def test_tokeninfo_verifier_fail_closed_validation(response: HttpResponse, match_msg: str) -> None:
    """Invalid status, malformed JSON, and missing or mismatched claims raise MCPAuthError without caching."""
    transport = StubRequester(lambda *_: response)
    verifier = TokenInfoVerifier(
        audience="expected-aud",
        issuer="https://issuer.example",
        required_scopes=("openid", "email"),
        require_email_verified=True,
        client=transport,
        clock=_TokenInfoClock(),
    )
    with pytest.raises(MCPAuthError, match=match_msg):
        await verifier.verify_token("test-opaque-token-placeholder")
    with pytest.raises(MCPAuthError, match=match_msg):
        await verifier.verify_token("test-opaque-token-placeholder")
    assert len(transport.calls) == 2


@pytest.mark.parametrize("bad_token", ["", "has space", "has\nnewline", "has\x00nul"])
async def test_tokeninfo_verifier_rejects_malformed_tokens_before_http(bad_token: str) -> None:
    """Empty tokens or tokens with control/whitespace characters fail before any outbound HTTP call."""
    transport = StubRequester(lambda *_: _json_reply(200, {"sub": "u1", "exp": int(_TOKENINFO_NOW + 60)}))
    sync_transport = SyncStubRequester(lambda *_: _json_reply(200, {"sub": "u1", "exp": int(_TOKENINFO_NOW + 60)}))
    verifier = TokenInfoVerifier(client=transport, sync_client=sync_transport, clock=_TokenInfoClock())
    with pytest.raises(MCPAuthError, match="Invalid bearer token"):
        await verifier.verify_token(bad_token)
    with pytest.raises(MCPAuthError, match="Invalid bearer token"):
        verifier.verify_token_sync(bad_token)
    assert transport.calls == []
    assert sync_transport.calls == []


@pytest.mark.parametrize("mode", ["async", "sync"])
@pytest.mark.parametrize(
    ("endpoint", "dns_ips"),
    [
        ("https://10.0.0.1/tokeninfo", None),
        ("https://127.0.0.1/tokeninfo", None),
        (DEFAULT_GOOGLE_TOKENINFO_ENDPOINT, ("10.0.0.1",)),
        ("https://internal.local/tokeninfo", None),
    ],
)
async def test_tokeninfo_verifier_ssrf_blocks_private_and_local_endpoints(
    mode: str,
    endpoint: str,
    dns_ips: tuple[str, ...] | None,
) -> None:
    """SSRF checks block private IPs, loopback without allow_insecure_localhost, and local suffixes."""
    transport = StubRequester(lambda *_: _json_reply(200, {"sub": "u1", "exp": int(_TOKENINFO_NOW + 60)}))
    sync_transport = SyncStubRequester(lambda *_: _json_reply(200, {"sub": "u1", "exp": int(_TOKENINFO_NOW + 60)}))
    resolver = (lambda _host: dns_ips) if dns_ips is not None else None
    verifier = TokenInfoVerifier(
        endpoint,
        client=transport,
        sync_client=sync_transport,
        dns_resolver=resolver,
        clock=_TokenInfoClock(),
    )
    with pytest.raises(MCPAuthError, match="disallowed"):
        if mode == "async":
            await verifier.verify_token("test-opaque-token-placeholder")
        else:
            verifier.verify_token_sync("test-opaque-token-placeholder")
    assert transport.calls == []
    assert sync_transport.calls == []


async def test_tokeninfo_verifier_transport_errors_and_sync_async_resolver_guard(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Transport errors and DNS failures log warnings, raise redacted MCPAuthError, and reject async DNS in sync mode."""

    def boom(*_: Any) -> HttpResponse:
        raise RuntimeError("network-detail-placeholder")

    def dns_boom(_host: str) -> tuple[str, ...]:
        raise RuntimeError("dns-detail-placeholder")

    verifier = TokenInfoVerifier(
        client=StubRequester(boom),
        sync_client=SyncStubRequester(boom),
        clock=_TokenInfoClock(),
    )
    with caplog.at_level(logging.WARNING):
        with pytest.raises(MCPAuthError, match="request failed"):
            await verifier.verify_token("mock-oauth-token")
        with pytest.raises(MCPAuthError, match="request failed"):
            verifier.verify_token_sync("mock-oauth-token")
    assert sum(1 for record in caplog.records if record.levelno == logging.WARNING) == 2

    caplog.clear()
    failing_dns_verifier = TokenInfoVerifier(
        sync_client=SyncStubRequester(lambda *_: _json_reply(200, {"sub": "u1", "exp": int(_TOKENINFO_NOW + 60)})),
        dns_resolver=dns_boom,
        clock=_TokenInfoClock(),
    )
    with caplog.at_level(logging.WARNING), pytest.raises(MCPAuthError, match="DNS resolution failed"):
        failing_dns_verifier.verify_token_sync("mock-oauth-token")
    assert sum(1 for record in caplog.records if record.levelno == logging.WARNING) == 1

    async def async_dns(_host: str) -> tuple[str, ...]:
        return ("93.184.216.34",)

    sync_resolver_guard = TokenInfoVerifier(
        sync_client=SyncStubRequester(lambda *_: _json_reply(200, {"sub": "u1", "exp": int(_TOKENINFO_NOW + 60)})),
        dns_resolver=async_dns,
        clock=_TokenInfoClock(),
    )
    with pytest.raises(MCPAuthError, match="synchronous"):
        sync_resolver_guard.verify_token_sync("mock-oauth-token")


@pytest.mark.parametrize("mode", ["async", "sync"])
async def test_tokeninfo_verifier_rejects_oversized_int_exp_with_mcp_auth_error(mode: str) -> None:
    """Oversized integer exp values raise MCPAuthError instead of leaking OverflowError."""
    raw_body = f'{{"sub":"u1","exp":{10**400},"aud":"expected-aud","iss":"https://issuer.example"}}'.encode()
    response = HttpResponse(200, [("Content-Type", "application/json")], raw_body)
    verifier = TokenInfoVerifier(
        audience="expected-aud",
        issuer="https://issuer.example",
        client=StubRequester(lambda *_: response),
        sync_client=SyncStubRequester(lambda *_: response),
        clock=_TokenInfoClock(),
    )
    with pytest.raises(MCPAuthError, match="invalid exp"):
        if mode == "async":
            await verifier.verify_token("mock-oauth-token")
        else:
            verifier.verify_token_sync("mock-oauth-token")


@pytest.mark.parametrize(
    ("expiry_fields", "expected_exp", "expected_type"),
    [
        pytest.param({"exp": str(int(_TOKENINFO_NOW + 120))}, int(_TOKENINFO_NOW + 120), int, id="string-integer-exp"),
        pytest.param({"exp": str(_TOKENINFO_NOW + 0.5)}, _TOKENINFO_NOW + 0.5, float, id="string-subsecond-exp"),
        pytest.param({"expires_in": 0.5}, _TOKENINFO_NOW + 0.5, float, id="float-subsecond-expires-in"),
        pytest.param({"expires_in": 120}, int(_TOKENINFO_NOW + 120), int, id="integer-expires-in"),
    ],
)
async def test_tokeninfo_verifier_normalizes_exp_without_truncating_subsecond_values(
    expiry_fields: dict[str, Any],
    expected_exp: int | float,
    expected_type: type[int] | type[float],
) -> None:
    """TokenInfoVerifier normalizes integer exp values to int and preserves fractional sub-second timestamps."""
    verifier = TokenInfoVerifier(
        client=StubRequester(lambda *_: _json_reply(200, {"sub": "u1", **expiry_fields})),
        clock=_TokenInfoClock(),
    )
    principal = await verifier.verify_token("mock-oauth-token")
    assert principal.claims["exp"] == expected_exp
    assert type(principal.claims["exp"]) is expected_type


def test_tokeninfo_verifier_initializes_sync_client_flags_once() -> None:
    """TokenInfoVerifier computes native sync client SSRF flags during __init__."""
    default_verifier = TokenInfoVerifier()
    assert default_verifier._uses_native_sync_client is True
    assert default_verifier._native_public_sync_client is True

    localhost_verifier = TokenInfoVerifier(allow_insecure_localhost=True)
    assert localhost_verifier._uses_native_sync_client is True
    assert localhost_verifier._native_public_sync_client is False

    custom_sync = SyncStubRequester(lambda *_: _json_reply(200, {"sub": "u1", "exp": int(_TOKENINFO_NOW + 60)}))
    custom_verifier = TokenInfoVerifier(sync_client=custom_sync)
    assert custom_verifier._uses_native_sync_client is False
    assert custom_verifier._native_public_sync_client is False

    native_sync = SyncHttpClient(follow_redirects=False)
    try:
        native_verifier = TokenInfoVerifier(sync_client=native_sync)
        assert native_verifier._uses_native_sync_client is True
        assert native_verifier._native_public_sync_client is False
    finally:
        native_sync.close()


async def test_tokeninfo_verifier_lru_cache_ttl_zero_and_invalidation() -> None:
    """SHA-256 LRU cache promotes hits, evicts oldest entry, respects ttl_seconds=0, and clears on invalidate."""
    clock = _TokenInfoClock()
    calls: list[str] = []

    def handle(_method: str, _url: str, _headers: list[tuple[str, str]], body: bytes) -> HttpResponse:
        token = parse_qs(body.decode("utf-8"))["access_token"][0]
        calls.append(token)
        return _json_reply(200, {"sub": f"sub-{token}", "exp": int(clock.now + 120)})

    verifier = TokenInfoVerifier(
        ttl_seconds=60.0,
        max_cache_entries=2,
        client=StubRequester(handle),
        clock=clock,
    )
    tok_a = "test-opaque-token-placeholder-a"
    tok_b = "test-opaque-token-placeholder-b"
    tok_c = "test-opaque-token-placeholder-c"

    await verifier.verify_token(tok_a)
    await verifier.verify_token(tok_b)
    await verifier.verify_token(tok_a)
    await verifier.verify_token(tok_c)
    assert calls == [tok_a, tok_b, tok_c]

    await verifier.verify_token(tok_a)
    assert calls == [tok_a, tok_b, tok_c]
    await verifier.verify_token(tok_b)
    assert calls == [tok_a, tok_b, tok_c, tok_b]

    verifier.invalidate(tok_b)
    await verifier.verify_token(tok_b)
    assert calls == [tok_a, tok_b, tok_c, tok_b, tok_b]

    verifier.invalidate()
    await verifier.verify_token(tok_c)
    assert calls == [tok_a, tok_b, tok_c, tok_b, tok_b, tok_c]

    no_cache_calls: list[str] = []

    def no_cache_handle(_method: str, _url: str, _headers: list[tuple[str, str]], body: bytes) -> HttpResponse:
        token = parse_qs(body.decode("utf-8"))["access_token"][0]
        no_cache_calls.append(token)
        return _json_reply(200, {"sub": "no-cache", "exp": int(clock.now + 60)})

    uncached = TokenInfoVerifier(ttl_seconds=0.0, client=StubRequester(no_cache_handle), clock=clock)
    await uncached.verify_token(tok_a)
    await uncached.verify_token(tok_a)
    assert len(no_cache_calls) == 2


@pytest.mark.parametrize(
    "kwargs",
    [
        {"endpoint": "http://oauth2.googleapis.com/tokeninfo"},
        {"ttl_seconds": -1.0},
        {"ttl_seconds": 301.0},
        {"ttl_seconds": float("nan")},
        {"ttl_seconds": True},
        {"max_cache_entries": 0},
        {"max_cache_entries": True},
        {"issuer": "   "},
        {"issuer": "https://issuer.example/\nbad"},
        {"audience": ""},
        {"audience": ()},
        {"required_scopes": ("bad scope",)},
    ],
)
def test_tokeninfo_verifier_rejects_invalid_constructor_params(kwargs: dict[str, Any]) -> None:
    """Invalid TokenInfoVerifier constructor arguments raise MCPAuthError (subclass of ValueError)."""
    with pytest.raises(MCPAuthError) as exc_info:
        TokenInfoVerifier(**kwargs)
    assert isinstance(exc_info.value, ValueError)


def test_tokeninfo_verifier_rejects_redirecting_sync_client() -> None:
    """TokenInfoVerifier rejects a SyncHttpClient configured to follow redirects."""
    redirect_sync = SyncHttpClient(follow_redirects=True)
    try:
        with pytest.raises(MCPAuthError, match="follow redirects"):
            TokenInfoVerifier(sync_client=redirect_sync)
    finally:
        redirect_sync.close()


@pytest.mark.parametrize("bad_alg", ["HS256", "none"])
def test_iap_identity_source_rejects_symmetric_and_none_algorithms(bad_alg: str) -> None:
    """IapIdentitySource rejects symmetric and unsigned JWT algorithms."""
    with pytest.raises(ValueError, match="asymmetric"):
        IapIdentitySource(audience="https://svc.example.com", algorithms=(bad_alg,))


@pytest.mark.parametrize(
    ("allow_loopback", "jwks_url", "expected_policy"),
    [
        (False, "https://www.gstatic.com/iap/verify/public_key-jwk", "public"),
        (True, "http://127.0.0.1:8080/jwks", "private"),
    ],
)
def test_iap_identity_source_passes_address_policy_to_sync_http_client(
    monkeypatch: pytest.MonkeyPatch,
    allow_loopback: bool,
    jwks_url: str,
    expected_policy: str,
) -> None:
    """IapIdentitySource passes address_policy matching allow_loopback_http when fetching JWKS."""
    seen: list[str | None] = []

    class _CapturingSyncClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            _ = args
            seen.append(kwargs.get("address_policy"))

        def request(self, method: str, url: str, **_kwargs: Any) -> HttpResponse:
            _ = (method, url)
            return HttpResponse(200, content=b'{"keys": []}')

        def close(self) -> None:
            return None

    monkeypatch.setattr(identity_mod, "SyncHttpClient", _CapturingSyncClient)
    source = IapIdentitySource(
        audience="https://svc.example.com",
        key_url=jwks_url,
        allow_loopback_http=allow_loopback,
    )
    try:
        assert source._fetch_jwks() == {"keys": []}
        assert seen == [expected_policy]
    finally:
        source.close()


@pytest.mark.parametrize(
    ("raw_host", "expected_ip"),
    [
        ("0177.0.0.1", "127.0.0.1"),
        ("127.1", "127.0.0.1"),
        ("0x7f000001", "127.0.0.1"),
        ("2130706433", "127.0.0.1"),
        ("127.0.0.1", "127.0.0.1"),
        ("127.0.0.1%foo", None),
        ("127.0.0.1%foo:bar", None),
        ("0177.0.0.1%eth0", None),
        ("::1", "::1"),
        ("::1%lo0", "::1"),
        ("fe80::1%eth0", "fe80::1"),
        ("::1%", None),
        ("::1%lo%0", None),
        ("::ffff:127.0.0.1", "::ffff:127.0.0.1"),
        ("example.com", None),
        ("127.0.0.1\n", None),
    ],
)
def test_parse_literal_ip_handles_octal_and_shorthand_ipv4(raw_host: str, expected_ip: str | None) -> None:
    """parse_literal_ip recognizes scoped IPv6 and octal/shorthand IPv4 while rejecting IPv4 zone suffixes."""
    parsed = parse_literal_ip(raw_host)
    assert (str(parsed) if parsed is not None else None) == expected_ip


@pytest.mark.parametrize(
    ("raw_host", "expected"),
    [
        ("127.0.0.1", True),
        ("localhost", True),
        ("::1", True),
        ("[::1]", True),
        ("::1%lo0", True),
        ("[::1%lo0]", True),
        ("::ffff:127.0.0.1", True),
        ("[::ffff:127.0.0.1]", True),
        ("::ffff:127.0.0.2", True),
        ("::ffff:10.0.0.1", False),
        ("127.0.0.1%foo", False),
        ("127.0.0.1%a:b", False),
        ("fe80::1%eth0", False),
        ("example.com", False),
    ],
)
def test_is_loopback_host_handles_ipv6_zones_and_ipv4_mapped(raw_host: str, expected: bool) -> None:
    """is_loopback_host accepts IPv4-mapped loopback IPv6 and rejects IPv4 zone suffixes."""
    assert is_loopback_host(raw_host) is expected


async def test_iap_identity_source_resolve_async_warm_cache_and_lock_free_fetch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """IapIdentitySource resolves warm JWKs on the event loop and fetches misses without holding its lock."""
    audience = "/projects/123456789/global/backendServices/987654321"
    key = ec.generate_private_key(ec.SECP256R1())
    public_jwk = json.loads(ECAlgorithm.to_jwk(key.public_key()))
    public_jwk["kid"] = "iap-async-kid"
    now = int(time.time())
    token = jwt.encode(
        {
            "iss": IAP_ISSUER,
            "aud": audience,
            "sub": "accounts.google.com:77",
            "email": "async@example.com",
            "iat": now - 10,
            "exp": now + 300,
        },
        key,
        algorithm="ES256",
        headers={"kid": "iap-async-kid"},
    )
    lock_held_during_fetch: list[bool] = []
    run_sync_calls = 0
    real_run_sync: Any = identity_mod.__dict__["run_sync"]

    async def _counting_run_sync(fn: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal run_sync_calls
        run_sync_calls += 1
        return await real_run_sync(fn, *args, **kwargs)

    class _LockCheckingSyncClient:
        def request(self, method: str, url: str, **_kwargs: Any) -> HttpResponse:
            _ = (method, url)
            acquired = source._lock.acquire(blocking=False)
            if acquired:
                source._lock.release()
            lock_held_during_fetch.append(not acquired)
            return _json_reply(200, {"keys": [public_jwk]})

        def close(self) -> None:
            return None

    monkeypatch.setattr(identity_mod, "run_sync", _counting_run_sync)
    source = IapIdentitySource(
        audience,
        key_url="https://iap.example.com/jwks",
        sync_client=_LockCheckingSyncClient(),
    )
    assert isinstance(source, AsyncIdentitySource)
    first = await resolve_caller_identity(source, {IAP_ASSERTION_HEADER: token}, "10.0.0.1", raw_path="/mcp")
    assert first is not None and first.user_id == "accounts.google.com:77"
    assert lock_held_during_fetch == [False]
    assert run_sync_calls == 1

    second = await resolve_caller_identity(source, {IAP_ASSERTION_HEADER: token}, "10.0.0.1", raw_path="/mcp")
    assert second is not None and second.user_id == "accounts.google.com:77"
    assert run_sync_calls == 1


def test_resolved_identity_source_is_slotted() -> None:
    """ResolvedIdentitySource uses slots and returns the pre-resolved CallerIdentity."""
    caller = CallerIdentity(user_id="pre-resolved", auth_scheme="iap")
    source = identity_mod.ResolvedIdentitySource(caller)
    assert not hasattr(source, "__dict__")
    assert source.resolve(IdentityRequest(headers={})) is caller
