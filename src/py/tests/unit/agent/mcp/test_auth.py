"""Signed and isolated wire contracts for the stable MCP HTTP auth extensions."""

import asyncio
import threading
from collections import Counter
from collections.abc import Buffer, Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Protocol, Self
from urllib.parse import parse_qs

import jwt
import msgspec
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm
from litestar import Litestar
from litestar.testing import AsyncTestClient

from tests._support.http import NativeRoutes, stateless_mcp_json
from tests.unit._wire import StubRequester, WireRequest, WireResponse, WireServer
from vertebra._vertebra import AsyncHttpClient, HttpResponse
from vertebra.agent.core.context import CallerIdentity
from vertebra.agent.mcp import OpaqueTokenVerifier as ExportedOpaqueTokenVerifier
from vertebra.agent.mcp import TokenInfoVerifier as ExportedTokenInfoVerifier
from vertebra.agent.mcp.auth import (
    ENTERPRISE_MANAGED_AUTHORIZATION,
    OAUTH_CLIENT_CREDENTIALS,
    EnterpriseIdentity,
    MCPAuthError,
    MCPAuthPolicy,
    MCPTokenProvider,
    OAuthClientRegistration,
    OAuthServerMetadata,
    OpaqueTokenVerifier,
    discover_mcp_oauth_metadata,
)
from vertebra.agent.mcp.client import MCPStreamableHttpClient
from vertebra.agent.mcp.models import MCPConfig, MCPHttpResponse
from vertebra.agent.mcp.oauth_proxy import TokenInfoVerifier
from vertebra.agent.mcp.routes import MCPBindingsConfig
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.framework.security import AuthenticatedPrincipal, JWKSConfig, JWKSVerifier
from vertebra.utils.concurrency import TaskGroup
from vertebra.utils.serializers import decode_json, encode_json_bytes


class _Request(msgspec.Struct, frozen=True, gc=False):
    """One request captured by `_Transport`."""

    method: str
    url: str
    headers: dict[str, str]
    content: bytes


def _reply(
    status: int, *, json: Any = None, text: str | None = None, headers: Mapping[str, str] | None = None
) -> HttpResponse:
    content = encode_json_bytes(json) if json is not None else (text or "").encode()
    return HttpResponse(status, list((headers or {}).items()), content)


class _Transport:
    """In-process `AsyncHttpRequester` that hands each request to ``handler``."""

    def __init__(self, handler: Callable[[_Request], HttpResponse]) -> None:
        self._handler = handler

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | Sequence[tuple[str, str]] | None = None,
        body: Buffer | None = None,
        timeout_s: float | None = None,
    ) -> HttpResponse:
        pairs = headers.items() if isinstance(headers, Mapping) else (headers or ())
        captured = _CaseInsensitive(dict(pairs))
        return self._handler(_Request(method, url, captured, bytes(body) if body is not None else b""))

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        return None


class _CaseInsensitive(dict[str, str]):
    """Header mapping with case-insensitive lookup."""

    def __getitem__(self, key: str) -> str:
        lowered = key.lower()
        return next(value for name, value in self.items() if name.lower() == lowered)

    def __contains__(self, key: object) -> bool:
        return isinstance(key, str) and any(name.lower() == key.lower() for name in self)


ISSUER = "https://mcp.example/auth"
TOKEN_URL = ISSUER + "/token"
RESOURCE = "https://mcp.example/mcp"
IDP = "https://idp.example"
IDP_URL = IDP + "/token"
ACCESS_KEY = "test-only-access-signature-key-at-least-32-bytes"
IDENTITY_KEY = "test-only-enterprise-idp-signature-key-at-least-32-bytes"
NOW = 2_200_000_000
JWT_GRANT = "urn:ietf:params:oauth:grant-type:jwt-bearer"
TOKEN_EXCHANGE = "urn:ietf:params:oauth:grant-type:token-exchange"
ID_JAG = "urn:ietf:params:oauth:token-type:id-jag"
ID_JAG_PROFILE = "urn:ietf:params:oauth:grant-profile:id-jag"


def signed(
    *,
    issuer: str = ISSUER,
    audience: str = RESOURCE,
    key: str | rsa.RSAPrivateKey = ACCESS_KEY,
    subject: str = "alice",
    scope: str = "mcp:read",
    expires: int = NOW + 300,
    typ: str = "JWT",
    **claims: Any,
) -> str:
    return jwt.encode(
        {"iss": issuer, "aud": audience, "sub": subject, "scope": scope, "exp": expires, **claims},
        key,
        algorithm="HS256" if isinstance(key, str) else "RS256",
        headers={"typ": typ},
    )


def verify_signature(key: str, token: str) -> AuthenticatedPrincipal:
    claims = jwt.decode(token, key, algorithms=["HS256"], options={"verify_aud": False, "verify_iat": False})
    return AuthenticatedPrincipal(sub=claims["sub"], scopes=tuple(claims["scope"].split()), claims=claims)


def server_metadata() -> OAuthServerMetadata:
    return OAuthServerMetadata(
        issuer=ISSUER,
        token_endpoint=TOKEN_URL,
        grant_types=("client_credentials", JWT_GRANT),
        auth_methods=("private_key_jwt", "client_secret_basic", "client_secret_post"),
        signing_algorithms=("RS256",),
        grant_profiles=(ID_JAG_PROFILE,),
    )


async def test_mcp_native_bearer_challenge_metadata_and_scope_step_up(caplog: pytest.LogCaptureFixture) -> None:
    signing_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = RSAAlgorithm.to_jwk(signing_key.public_key(), as_dict=True)

    def issue(**claims: Any) -> str:
        return signed(key=signing_key, **claims)

    def fetch_jwks(method: str, url: str, headers: Any, body: bytes) -> HttpResponse:
        assert url == ISSUER + "/jwks"
        return HttpResponse(200, content=encode_json_bytes({"keys": [jwk]}))

    verifier = JWKSVerifier(JWKSConfig(ISSUER + "/jwks", audience=RESOURCE), async_client=StubRequester(fetch_jwks))
    app = AgentPlugin(
        AgentPluginConfig(
            mcp=MCPConfig(allowed_origins=("https://web.example",)),
            mcp_bindings=MCPBindingsConfig(
                authorization=MCPAuthPolicy(
                    resource=RESOURCE,
                    metadata=server_metadata(),
                    verify_access=verifier.verify_token,
                    scopes=("mcp:read",),
                    client_credentials=True,
                    enterprise_managed=True,
                    publish_authorization_metadata=True,
                    clock=lambda: NOW,
                )
            ),
        )
    )
    app.mcp_registry.register_tool(lambda: "private-tool-result")
    routes = NativeRoutes(app)
    headers, body = stateless_mcp_json("server/discover", **{"Origin": "https://web.example", "X-User-Id": "spoofed"})
    status, response_headers, raw = await routes.request("POST", "/mcp", headers, body)
    assert status == 401 and not raw
    assert response_headers["www-authenticate"] == (
        'Bearer resource_metadata="https://mcp.example/.well-known/oauth-protected-resource/mcp", scope="mcp:read"'
    )
    assert response_headers["access-control-allow-origin"] == "https://web.example"
    assert response_headers["cache-control"] == "no-store"
    assert (await routes.request("OPTIONS", "/mcp", headers))[0] == 204

    _, _, raw = await routes.request("GET", "/.well-known/oauth-protected-resource/mcp")
    assert decode_json(raw) == {
        "resource": RESOURCE,
        "authorization_servers": [ISSUER],
        "scopes_supported": ["mcp:read"],
        "bearer_methods_supported": ["header"],
    }
    _, _, raw = await routes.request("GET", "/.well-known/oauth-authorization-server/auth")
    assert decode_json(raw) == server_metadata().document()
    _, _, raw = await routes.request("GET", "/.well-known/mcp.json", {"Authorization": "Bearer " + issue()})
    assert decode_json(raw)["tools"] == []

    bad_tokens = ("redact-this-token", issue(issuer=IDP), issue(audience=ISSUER), issue(expires=NOW - 1))
    for token in bad_tokens:
        status, response_headers, raw = await routes.request(
            "POST", "/mcp", {**headers, "Authorization": "Bearer " + token}, body
        )
        assert status == 401 and 'error="invalid_token"' in response_headers["www-authenticate"]
        assert token not in str((response_headers, raw)) + caplog.text

    status, response_headers, _ = await routes.request(
        "POST",
        "/mcp",
        {
            **headers,
            "Authorization": "Bearer " + issue(scope="other:read"),
        },
        body,
    )
    assert status == 403 and 'error="insufficient_scope"' in response_headers["www-authenticate"]

    status, _, raw = await routes.request("POST", "/mcp", {**headers, "Authorization": "Bearer " + issue()}, body)
    assert status == 200
    extensions = decode_json(raw)["result"]["capabilities"]["extensions"]
    assert OAUTH_CLIENT_CREDENTIALS in extensions and ENTERPRISE_MANAGED_AUTHORIZATION in extensions
    duplicate = [*headers.items(), ("Authorization", "Bearer " + issue()), ("Authorization", "Bearer invalid")]
    assert (await routes.request("POST", "/mcp", duplicate, body))[0] == 401


async def test_client_credentials_assertion_and_cache_use_pinned_endpoint() -> None:
    current = NOW
    transit: list[_Request] = []
    signer_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)

    def signer(claims: Mapping[str, Any]) -> str:
        return jwt.encode(dict(claims), signer_key, algorithm="RS256", headers={"typ": "client-authentication+jwt"})

    def response(request: _Request) -> HttpResponse:
        transit.append(request)
        form = parse_qs(request.content.decode())
        assert request.url == TOKEN_URL
        assert form["grant_type"] == ["client_credentials"]
        assert form["resource"] == [RESOURCE] and form["scope"] == ["mcp:read"]
        assert "client_secret" not in form and "client_id" not in form
        claims = jwt.decode(
            form["client_assertion"][0],
            signer_key.public_key(),
            algorithms=["RS256"],
            audience=ISSUER,
            options={"verify_iat": False},
        )
        assert claims["sub"] == claims["iss"] == "registered-agent"
        assert 0 < claims["exp"] - claims["iat"] <= 60
        return _reply(200, json={"access_token": signed(), "token_type": "Bearer", "expires_in": 900})

    async with _Transport(response) as client:
        provider = MCPTokenProvider(
            resource=RESOURCE,
            scopes=("mcp:read",),
            registration=OAuthClientRegistration(
                metadata=server_metadata(),
                client_id="registered-agent",
                auth_method="private_key_jwt",
                signing_algorithm="RS256",
                sign_assertion=signer,
            ),
            verify_access=lambda token: verify_signature(ACCESS_KEY, token),
            client=client,
            max_cache_seconds=10,
            clock=lambda: current,
        )
        assert provider.preview().resource == RESOURCE and provider.preview().scopes == ("mcp:read",)
        assert await provider() == await provider() == signed()

        def mcp_endpoint(request: WireRequest) -> WireResponse:
            assert request.header("authorization") == "Bearer " + signed()
            frame = decode_json(request.body)
            assert frame["method"] == "tools/list"
            body = {"jsonrpc": "2.0", "id": frame["id"], "result": {"resultType": "complete", "tools": []}}
            return WireResponse(headers=(("Content-Type", "application/json"),), chunks=(encode_json_bytes(body),))

        async with (
            WireServer(mcp_endpoint) as server,
            MCPStreamableHttpClient(f"{server.url}/mcp", token_provider=provider) as mcp,
        ):
            assert (await mcp.list_tools())["tools"] == []
        assert len(transit) == 1
        current += 11
        assert await provider() == signed()
        assert len(transit) == 2
        first, second = [parse_qs(r.content.decode())["client_assertion"][0] for r in transit]
        assert first != second


async def test_enterprise_exchange_isolates_issuer_credentials_and_subjects() -> None:
    current_subject = "alice"
    grant_changes: dict[str, Any] = {}
    passthrough = False
    transit: list[str] = []

    def idp_verify(token: str) -> AuthenticatedPrincipal:
        return verify_signature(IDENTITY_KEY, token)

    def access_verify(token: str) -> AuthenticatedPrincipal:
        return verify_signature(ACCESS_KEY, token)

    def response(request: _Request) -> HttpResponse:
        form = parse_qs(request.content.decode())
        transit.append(str(request.url))
        if request.url == IDP_URL:
            assert form["grant_type"] == [TOKEN_EXCHANGE]
            assert form["requested_token_type"] == [ID_JAG]
            assert form["subject_token_type"] == ["urn:ietf:params:oauth:token-type:id_token"]
            assert form["audience"] == [ISSUER] and form["resource"] == [RESOURCE]
            assert form["client_id"] == ["sso-client"] and form["client_secret"] == ["idp-secret"]
            assert "Authorization" not in request.headers
            identity = idp_verify(form["subject_token"][0])
            grant_fields = {
                "issuer": IDP,
                "audience": ISSUER,
                "key": IDENTITY_KEY,
                "subject": identity.sub,
                "resource": RESOURCE,
                "client_id": "mcp-client",
                "typ": "oauth-id-jag+jwt",
                "iat": NOW - 1,
                "jti": "test-id-jag",
            }
            grant = signed(**{**grant_fields, **grant_changes})
            return _reply(200, json={"access_token": grant, "issued_token_type": ID_JAG, "token_type": "N_A"})
        assert request.url == TOKEN_URL
        assert request.headers["Authorization"] == "Basic bWNwLWNsaWVudDptY3Atc2VjcmV0"
        assert form["grant_type"] == [JWT_GRANT] and "client_secret" not in form
        assert form["resource"] == [RESOURCE] and form["scope"] == ["mcp:read"]
        verified_grant = idp_verify(form["assertion"][0])
        access = form["assertion"][0] if passthrough else signed(subject=verified_grant.sub)
        return _reply(200, json={"access_token": access, "token_type": "Bearer", "expires_in": 30})

    async with _Transport(response) as client:
        provider = MCPTokenProvider(
            resource=RESOURCE,
            scopes=("mcp:read",),
            registration=OAuthClientRegistration(
                metadata=server_metadata(),
                client_id="mcp-client",
                auth_method="client_secret_basic",
                secret_provider=lambda: "mcp-secret",
            ),
            verify_access=access_verify,
            client=client,
            clock=lambda: NOW,
            enterprise=EnterpriseIdentity(
                registration=OAuthClientRegistration(
                    metadata=OAuthServerMetadata(
                        issuer=IDP,
                        token_endpoint=IDP_URL,
                        grant_types=(TOKEN_EXCHANGE,),
                        auth_methods=("client_secret_post",),
                    ),
                    client_id="sso-client",
                    auth_method="client_secret_post",
                    secret_provider=lambda: "idp-secret",
                ),
                identity_assertion=lambda: signed(
                    issuer=IDP,
                    audience="sso-client",
                    key=IDENTITY_KEY,
                    subject=current_subject,
                ),
                verify_identity=idp_verify,
                verify_grant=idp_verify,
            ),
        )
        assert provider.preview().extension == ENTERPRISE_MANAGED_AUTHORIZATION
        assert access_verify(await provider()).sub == "alice"
        assert access_verify(await provider()).sub == "alice"
        current_subject = "bob"
        assert access_verify(await provider()).sub == "bob"
        assert transit == [IDP_URL, TOKEN_URL, IDP_URL, TOKEN_URL]
        await provider.invalidate()
        for invalid_claims in (
            {"typ": "JWT"},
            {"resource": "https://wrong.example/mcp"},
            {"client_id": "wrong-client"},
            {"issuer": ISSUER},
            {"audience": RESOURCE},
            {"expires": NOW - 1},
            {"scope": "other:read"},
            {"iat": NOW + 1},
            {"jti": ""},
        ):
            grant_changes = invalid_claims
            with pytest.raises(MCPAuthError):
                await provider()
        assert transit[4:] == [IDP_URL] * 9
        grant_changes = {}
        passthrough = True
        with pytest.raises(MCPAuthError, match="usable access token"):
            await provider()


async def test_auth_metadata_redirect_and_credential_failures_are_redacted() -> None:
    expected = server_metadata()
    with pytest.raises(MCPAuthError, match="metadata"):
        OAuthServerMetadata.from_document(
            {**expected.document(), "issuer": IDP}, issuer=ISSUER, token_endpoint=TOKEN_URL
        )
    with pytest.raises(MCPAuthError, match="metadata"):
        OAuthServerMetadata.from_document(
            {**expected.document(), "token_endpoint": IDP_URL}, issuer=ISSUER, token_endpoint=TOKEN_URL
        )
    assert OAuthServerMetadata.from_document(expected.document(), issuer=ISSUER, token_endpoint=TOKEN_URL) == expected
    with pytest.raises(MCPAuthError, match="unavailable"):
        MCPAuthPolicy(
            resource=RESOURCE,
            metadata=OAuthServerMetadata(issuer=ISSUER, token_endpoint=TOKEN_URL, grant_types=(), auth_methods=()),
            verify_access=lambda token: verify_signature(ACCESS_KEY, token),
            enterprise_managed=True,
        )

    seen: list[str] = []

    def response(request: _Request) -> HttpResponse:
        seen.append(str(request.url))
        return _reply(307, headers={"Location": IDP_URL}, text="do-not-return-provider-response")

    registration = OAuthClientRegistration(
        metadata=expected,
        client_id="registered-agent",
        auth_method="client_secret_post",
        secret_provider=lambda: "do-not-return-client-secret",
    )
    async with _Transport(response) as client:
        provider = MCPTokenProvider(
            resource=RESOURCE,
            registration=registration,
            verify_access=lambda token: verify_signature(ACCESS_KEY, token),
            client=client,
            clock=lambda: NOW,
        )
        with pytest.raises(MCPAuthError, match="endpoint") as caught:
            await provider()
        assert "do-not-return" not in str(caught.value)
        assert seen == [TOKEN_URL]


async def test_oauth_discovery_falls_back_to_oidc_and_rejects_wrong_or_redirected_issuers() -> None:
    visits: list[str] = []
    status = 200
    document = server_metadata().document()
    resource_metadata = "https://mcp.example/.well-known/oauth-protected-resource"

    def service(request: _Request) -> HttpResponse:
        url = str(request.url)
        visits.append(url)
        assert request.method == "GET" and "Authorization" not in request.headers
        if url == resource_metadata:
            return _reply(200, json={"resource": RESOURCE, "authorization_servers": [IDP, ISSUER]})
        if url == ISSUER + "/.well-known/openid-configuration":
            if status == 302:
                return _reply(302, headers={"Location": IDP + "/.well-known/openid-configuration"})
            return _reply(status, json=document)
        return _reply(404)

    async with _Transport(service) as client:
        discovered = await discover_mcp_oauth_metadata(RESOURCE, issuer=ISSUER, token_endpoint=TOKEN_URL, client=client)
        assert discovered == server_metadata()
        assert visits == [
            resource_metadata + "/mcp",
            resource_metadata,
            "https://mcp.example/.well-known/oauth-authorization-server/auth",
            "https://mcp.example/.well-known/openid-configuration/auth",
            ISSUER + "/.well-known/openid-configuration",
        ]
        visits.clear()
        document["issuer"] = IDP
        with pytest.raises(MCPAuthError, match="registered issuer"):
            await discover_mcp_oauth_metadata(
                RESOURCE,
                issuer=ISSUER,
                token_endpoint=TOKEN_URL,
                client=client,
                resource_metadata_url=resource_metadata,
            )
        assert visits[0] == resource_metadata
        status = 302
        with pytest.raises(MCPAuthError, match="invalid response"):
            await discover_mcp_oauth_metadata(RESOURCE, issuer=ISSUER, token_endpoint=TOKEN_URL, client=client)
        assert all(not url.startswith(IDP) for url in visits)


async def test_litestar_fallback_serves_the_same_oauth_challenge_and_metadata() -> None:
    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp_bindings=MCPBindingsConfig(
                authorization=MCPAuthPolicy(
                    resource=RESOURCE,
                    metadata=server_metadata(),
                    verify_access=lambda token: verify_signature(ACCESS_KEY, token),
                    scopes=("mcp:read",),
                    clock=lambda: NOW,
                )
            )
        )
    )
    app = Litestar(plugins=[plugin])

    async with AsyncTestClient(app=app, base_url="https://mcp.example") as client:
        headers, body = stateless_mcp_json("tools/list")
        rejected = await client.post("/mcp", headers=headers, content=body)
        assert rejected.status_code == 401
        assert "resource_metadata=" in rejected.headers["WWW-Authenticate"]
        metadata = await client.get("/.well-known/oauth-protected-resource/mcp")
        assert metadata.status_code == 200
        assert metadata.json()["resource"] == RESOURCE
        assert (await client.get("/.well-known/oauth-authorization-server/auth")).status_code == 404
        authorized = await client.post("/mcp", headers={**headers, "Authorization": "Bearer " + signed()}, content=body)
        assert authorized.status_code == 200


class Clock:
    """Adjustable Unix clock."""

    def __init__(self) -> None:
        self.now = float(NOW)

    def __call__(self) -> float:
        return self.now


def counting_policy(clock: Clock, calls: list[str], **options: Any) -> MCPAuthPolicy:
    def verify(token: str) -> AuthenticatedPrincipal:
        calls.append(token)
        return verify_signature(ACCESS_KEY, token)

    return MCPAuthPolicy(
        resource=RESOURCE,
        metadata=server_metadata(),
        verify_access=verify,
        scopes=("mcp:read",),
        clock=clock,
        **options,
    )


def bearer(token: str) -> dict[str, str]:
    return {"authorization": "Bearer " + token}


@pytest.mark.parametrize(
    ("cache_seconds", "token_seconds", "advance", "verifications"),
    [
        pytest.param(30.0, 300, 0.0, 1, id="repeat"),
        pytest.param(30.0, 300, 29.0, 1, id="within-cache-lifetime"),
        pytest.param(30.0, 300, 30.0, 2, id="after-cache-lifetime"),
        pytest.param(30.0, 5, 4.0, 1, id="within-token-lifetime"),
        pytest.param(30.0, 5, 5.0, 2, id="after-token-expiry"),
        pytest.param(0.0, 300, 0.0, 2, id="cache-disabled"),
    ],
)
async def test_authorize_reuses_a_verified_token_for_the_shorter_of_cache_and_token_lifetime(
    cache_seconds: float, token_seconds: int, advance: float, verifications: int
) -> None:
    clock = Clock()
    calls: list[str] = []
    policy = counting_policy(clock, calls, verification_cache_seconds=cache_seconds)
    token = signed(expires=NOW + token_seconds)
    first = await policy.authorize(bearer(token))
    assert isinstance(first, CallerIdentity) and first.user_id == "alice"
    clock.now += advance
    second = await policy.authorize(bearer(token))
    assert calls == [token] * verifications
    if advance < token_seconds:
        assert second == first
    else:
        assert isinstance(second, MCPHttpResponse) and second.status == 401


@pytest.mark.parametrize(
    ("claims", "status"),
    [
        pytest.param({"issuer": IDP}, 401, id="invalid-token"),
        pytest.param({"scope": "other:read"}, 403, id="missing-scope"),
    ],
)
async def test_authorize_verifies_a_rejected_token_on_every_request(claims: dict[str, Any], status: int) -> None:
    calls: list[str] = []
    policy = counting_policy(Clock(), calls)
    token = signed(**claims)
    for _ in range(2):
        rejected = await policy.authorize(bearer(token))
        assert isinstance(rejected, MCPHttpResponse) and rejected.status == status
    assert calls == [token, token]


@pytest.mark.parametrize("drop_all", [False, True])
async def test_invalidate_verification_forces_the_next_request_to_verify(drop_all: bool) -> None:
    calls: list[str] = []
    policy = counting_policy(Clock(), calls)
    alice, bob = signed(), signed(subject="bob")
    for token in (alice, bob):
        await policy.authorize(bearer(token))
    policy.invalidate_verification(None if drop_all else alice)
    for token in (alice, bob):
        assert isinstance(await policy.authorize(bearer(token)), CallerIdentity)
    assert calls == [alice, bob, alice, bob] if drop_all else [alice, bob, alice]


async def test_verification_cache_holds_1024_tokens_and_drops_the_oldest() -> None:
    calls: list[str] = []
    policy = counting_policy(Clock(), calls)
    tokens = [signed(subject=f"user-{index}") for index in range(1100)]
    for token in tokens:
        await policy.authorize(bearer(token))
    assert calls == tokens
    for token in tokens[76:]:
        await policy.authorize(bearer(token))
    assert calls == tokens
    for token in (tokens[75], tokens[0]):
        await policy.authorize(bearer(token))
    assert calls == [*tokens, tokens[75], tokens[0]]


@pytest.mark.parametrize("cache_seconds", [-1.0, 300.5, float("inf"), float("nan")])
def test_verification_cache_lifetime_outside_zero_to_300_seconds_is_rejected(cache_seconds: float) -> None:
    with pytest.raises(MCPAuthError, match="verification cache"):
        counting_policy(Clock(), [], verification_cache_seconds=cache_seconds)


def counting_provider(
    client: _Transport,
    calls: Counter[str],
    *,
    assertion: Callable[[], str] | None,
    clock: Clock,
) -> MCPTokenProvider:
    async def verify_access(token: str) -> AuthenticatedPrincipal:
        await asyncio.sleep(0)
        return verify_signature(ACCESS_KEY, token)

    def verify_identity(token: str) -> AuthenticatedPrincipal:
        calls["verify_identity"] += 1
        return verify_signature(IDENTITY_KEY, token)

    return MCPTokenProvider(
        resource=RESOURCE,
        scopes=("mcp:read",),
        registration=OAuthClientRegistration(
            metadata=server_metadata(),
            client_id="mcp-client",
            auth_method="client_secret_basic",
            secret_provider=lambda: "mcp-secret",
        ),
        verify_access=verify_access,
        client=client,
        clock=clock,
        enterprise=None
        if assertion is None
        else EnterpriseIdentity(
            registration=OAuthClientRegistration(
                metadata=OAuthServerMetadata(
                    issuer=IDP,
                    token_endpoint=IDP_URL,
                    grant_types=(TOKEN_EXCHANGE,),
                    auth_methods=("client_secret_post",),
                ),
                client_id="sso-client",
                auth_method="client_secret_post",
                secret_provider=lambda: "idp-secret",
            ),
            identity_assertion=assertion,
            verify_identity=verify_identity,
            verify_grant=lambda token: verify_signature(IDENTITY_KEY, token),
        ),
    )


def token_service(calls: Counter[str]) -> _Transport:
    def respond(request: _Request) -> HttpResponse:
        form = parse_qs(request.content.decode())
        calls[str(request.url)] += 1
        if request.url == IDP_URL:
            grant = signed(
                issuer=IDP,
                audience=ISSUER,
                key=IDENTITY_KEY,
                subject=verify_signature(IDENTITY_KEY, form["subject_token"][0]).sub,
                resource=RESOURCE,
                client_id="mcp-client",
                typ="oauth-id-jag+jwt",
                iat=NOW - 1,
                jti="test-id-jag",
            )
            return _reply(200, json={"access_token": grant, "issued_token_type": ID_JAG, "token_type": "N_A"})
        subject = verify_signature(IDENTITY_KEY, form["assertion"][0]).sub if "assertion" in form else "service"
        access = signed(subject=subject, nonce=calls[TOKEN_URL])
        return _reply(200, json={"access_token": access, "token_type": "Bearer", "expires_in": 30})

    return _Transport(respond)


async def test_enterprise_provider_verifies_identity_only_when_the_assertion_or_cache_changes() -> None:
    calls: Counter[str] = Counter()
    subject = "alice"

    def assertion() -> str:
        return signed(issuer=IDP, audience="sso-client", key=IDENTITY_KEY, subject=subject)

    async with token_service(calls) as client:
        provider = counting_provider(client, calls, assertion=assertion, clock=Clock())
        first = await provider()
        assert await provider() == first
        assert calls == {"verify_identity": 1, IDP_URL: 1, TOKEN_URL: 1}
        subject = "bob"
        rotated = await provider()
        assert verify_signature(ACCESS_KEY, rotated).sub == "bob"
        assert await provider() == rotated
        assert calls == {"verify_identity": 2, IDP_URL: 2, TOKEN_URL: 2}
        await provider.invalidate()
        assert await provider() != rotated
        assert calls == {"verify_identity": 3, IDP_URL: 3, TOKEN_URL: 3}


@pytest.mark.parametrize("enterprise", [False, True])
async def test_concurrent_provider_calls_on_a_cold_cache_exchange_once(enterprise: bool) -> None:
    calls: Counter[str] = Counter()
    tokens: list[str] = []

    async def acquire(provider: MCPTokenProvider) -> None:
        tokens.append(await provider())

    async with token_service(calls) as client:
        provider = counting_provider(
            client,
            calls,
            assertion=(lambda: signed(issuer=IDP, audience="sso-client", key=IDENTITY_KEY)) if enterprise else None,
            clock=Clock(),
        )
        async with TaskGroup() as group:
            for _ in range(10):
                group.start_soon(acquire, provider)
    assert len(tokens) == 10 and len(set(tokens)) == 1
    assert calls[TOKEN_URL] == 1
    assert calls == ({"verify_identity": 1, IDP_URL: 1, TOKEN_URL: 1} if enterprise else {TOKEN_URL: 1})


async def test_oauth_requests_refuse_a_redirect_following_client() -> None:
    with pytest.raises(MCPAuthError, match="does not follow redirects"):
        await discover_mcp_oauth_metadata(
            RESOURCE, issuer=ISSUER, token_endpoint=TOKEN_URL, client=AsyncHttpClient(follow_redirects=True)
        )


def test_mcp_auth_policy_and_token_provider_multithreaded_contention() -> None:
    """Verify MCPAuthPolicy._verifications and MCPTokenProvider locks/generation are safe under thread contention."""
    clock = Clock()
    metadata = server_metadata()

    def verifier(token: str) -> AuthenticatedPrincipal:
        return verify_signature(ACCESS_KEY, token)

    policy = MCPAuthPolicy(
        resource=RESOURCE,
        metadata=metadata,
        verify_access=verifier,
        scopes=("mcp:read",),
        verification_cache_seconds=60.0,
        clock=clock,
    )
    tokens = [signed(scope="mcp:read", expires=int(clock()) + 300, jti=f"tok-{i}") for i in range(8)]
    thread_count = 6
    barrier = threading.Barrier(thread_count)

    def _policy_worker(worker_id: int) -> int:
        async def _run() -> int:
            count = 0
            for iteration in range(25):
                tok = tokens[(worker_id + iteration) % len(tokens)]
                result = await policy.authorize({"authorization": f"Bearer {tok}"})
                assert isinstance(result, CallerIdentity)
                if iteration % 7 == 0:
                    policy.invalidate_verification(tok)
                count += 1
            return count

        barrier.wait(timeout=5.0)
        return asyncio.run(_run())

    with ThreadPoolExecutor(max_workers=thread_count) as pool:
        futures = [pool.submit(_policy_worker, idx) for idx in range(thread_count)]
        assert sum(future.result(timeout=10.0) for future in futures) == thread_count * 25

    calls: dict[str, int] = {}
    token_seq = 0
    seq_lock = threading.Lock()

    class _InProcessTokenClient:
        async def request(
            self,
            method: str,
            url: str,
            *,
            headers: Mapping[str, str] | Sequence[tuple[str, str]] | None = None,
            body: Buffer | None = None,
            timeout_s: float | None = None,
        ) -> Any:
            _ = (method, url, headers, body, timeout_s)
            nonlocal token_seq
            with seq_lock:
                token_seq += 1
                seq = token_seq
            access = signed(scope="mcp:read", expires=int(clock()) + 300, jti=f"issued-{seq}")
            payload = encode_json_bytes({"access_token": access, "token_type": "Bearer", "expires_in": 300})
            return type("_Resp", (), {"status": 200, "content": payload})()

    provider = MCPTokenProvider(
        resource=RESOURCE,
        registration=OAuthClientRegistration(
            metadata=metadata,
            client_id="client-mt",
            auth_method="client_secret_basic",
            secret_provider=lambda: "secret",
        ),
        verify_access=verifier,
        client=_InProcessTokenClient(),
        scopes=("mcp:read",),
        max_cache_seconds=60.0,
        clock=clock,
    )
    provider_barrier = threading.Barrier(thread_count)

    def _provider_worker(worker_id: int) -> int:
        async def _run() -> int:
            acquired = 0
            for iteration in range(20):
                tok = await provider()
                assert tok
                if (worker_id + iteration) % 9 == 0:
                    await provider.invalidate()
                acquired += 1
            return acquired

        provider_barrier.wait(timeout=5.0)
        return asyncio.run(_run())

    with ThreadPoolExecutor(max_workers=thread_count) as pool:
        futures = [pool.submit(_provider_worker, idx) for idx in range(thread_count)]
        assert sum(future.result(timeout=10.0) for future in futures) == thread_count * 20
    assert calls == {}


class _CallableOpaqueVerifier(OpaqueTokenVerifier, Protocol):
    """Test-local protocol for opaque token verifiers accepted by ``MCPAuthPolicy``."""

    async def __call__(self, token: str) -> AuthenticatedPrincipal: ...


def _stub_opaque_verifier(
    principal: AuthenticatedPrincipal,
    *,
    endpoint: str = "https://oauth2.googleapis.com/tokeninfo",
    audiences: tuple[str, ...] | None = None,
    issuer: str | None = None,
    use_bearer_header: bool = False,
) -> _CallableOpaqueVerifier:
    class _StubOpaqueVerifier:
        @property
        def endpoint(self) -> str:
            return endpoint

        @property
        def audiences(self) -> tuple[str, ...] | None:
            return audiences

        @property
        def issuer(self) -> str | None:
            return issuer

        @property
        def use_bearer_header(self) -> bool:
            return use_bearer_header

        async def verify_token(self, token: str) -> AuthenticatedPrincipal:
            _ = token
            return principal

        async def __call__(self, token: str) -> AuthenticatedPrincipal:
            return await self.verify_token(token)

    return _StubOpaqueVerifier()


async def test_mcp_auth_policy_accepts_tokeninfo_and_caches_userinfo_without_exp() -> None:
    """MCPAuthPolicy accepts TokenInfoVerifier principals and caches Bearer /userinfo without exp."""
    assert ExportedOpaqueTokenVerifier is OpaqueTokenVerifier
    assert ExportedTokenInfoVerifier is TokenInfoVerifier

    clock = Clock()
    metadata = server_metadata()
    opaque_token = "test-opaque-token-placeholder"
    client_id = "client-123.apps.googleusercontent.com"
    calls = 0

    def tokeninfo_handler(request: _Request) -> HttpResponse:
        nonlocal calls
        calls += 1
        assert request.method == "POST"
        return _reply(
            200,
            json={
                "sub": "user-tokeninfo",
                "aud": client_id,
                "scope": "mcp:read",
                "exp": NOW + 120,
            },
        )

    tokeninfo_verifier = TokenInfoVerifier(
        audience=client_id,
        client=_Transport(tokeninfo_handler),
        dns_resolver=lambda _host: ("93.184.216.34",),
        clock=clock,
    )
    assert isinstance(tokeninfo_verifier, OpaqueTokenVerifier)
    policy = MCPAuthPolicy(
        resource=RESOURCE,
        metadata=metadata,
        verify_access=tokeninfo_verifier,
        scopes=("mcp:read",),
        verification_cache_seconds=30.0,
        clock=clock,
    )
    assert policy.verifier is tokeninfo_verifier
    identity = await policy.authorize(bearer(opaque_token))
    assert isinstance(identity, CallerIdentity)
    assert identity.user_id == "user-tokeninfo"
    assert calls == 1

    userinfo_calls = 0

    def userinfo_handler(request: _Request) -> HttpResponse:
        nonlocal userinfo_calls
        userinfo_calls += 1
        assert request.method == "GET"
        assert request.headers["authorization"] == f"Bearer {opaque_token}"
        return _reply(
            200,
            json={
                "sub": "user-userinfo",
                "aud": RESOURCE,
                "scope": "mcp:read",
            },
        )

    userinfo_verifier = TokenInfoVerifier(
        "https://openidconnect.googleapis.com/v1/userinfo",
        use_bearer_header=True,
        ttl_seconds=0.0,
        client=_Transport(userinfo_handler),
        dns_resolver=lambda _host: ("93.184.216.34",),
        clock=clock,
    )
    userinfo_policy = MCPAuthPolicy(
        resource=RESOURCE,
        metadata=metadata,
        verify_access=userinfo_verifier,
        scopes=("mcp:read",),
        verification_cache_seconds=30.0,
        clock=clock,
    )
    first = await userinfo_policy.authorize(bearer(opaque_token))
    assert isinstance(first, CallerIdentity)
    assert first.user_id == "user-userinfo"
    assert userinfo_calls == 1

    clock.now += 29.0
    second = await userinfo_policy.authorize(bearer(opaque_token))
    assert second == first
    assert userinfo_calls == 1

    clock.now += 1.0
    third = await userinfo_policy.authorize(bearer(opaque_token))
    assert isinstance(third, CallerIdentity)
    assert userinfo_calls == 2


@pytest.mark.parametrize(
    "expiry_fields",
    [
        pytest.param({"exp": str(NOW + 120)}, id="string-integer-exp"),
        pytest.param({"exp": str(NOW + 0.5)}, id="string-subsecond-exp"),
        pytest.param({"expires_in": 0.5}, id="float-subsecond-expires-in"),
        pytest.param({"expires_in": "0.5"}, id="string-subsecond-expires-in"),
    ],
)
async def test_mcp_auth_policy_accepts_tokeninfo_string_and_subsecond_exp(
    expiry_fields: dict[str, Any],
) -> None:
    """MCPAuthPolicy authorizes TokenInfoVerifier responses with string or sub-second expiry claims."""
    clock = Clock()
    client_id = "client-123.apps.googleusercontent.com"
    opaque_token = "mock-oauth-token"

    def tokeninfo_handler(_request: _Request) -> HttpResponse:
        return _reply(
            200,
            json={
                "sub": "user-tokeninfo",
                "aud": client_id,
                "scope": "mcp:read",
                **expiry_fields,
            },
        )

    verifier = TokenInfoVerifier(
        audience=client_id,
        client=_Transport(tokeninfo_handler),
        dns_resolver=lambda _host: ("93.184.216.34",),
        clock=clock,
    )
    policy = MCPAuthPolicy(
        resource=RESOURCE,
        metadata=server_metadata(),
        verify_access=verifier,
        scopes=("mcp:read",),
        clock=clock,
    )
    identity = await policy.authorize(bearer(opaque_token))
    assert isinstance(identity, CallerIdentity)
    assert identity.user_id == "user-tokeninfo"


@pytest.mark.parametrize(
    ("claims", "sub", "audiences", "verifier_issuer", "use_bearer_header", "expected_ok"),
    [
        pytest.param(
            {"iss": "https://wrong.example", "aud": "client-123", "exp": NOW + 60},
            "user-1",
            ("client-123",),
            None,
            False,
            False,
            id="opaque-mismatched-iss-against-policy",
        ),
        pytest.param(
            {"iss": "https://accounts.google.com", "aud": "client-123", "exp": NOW + 60},
            "user-1",
            ("client-123",),
            "https://accounts.google.com",
            False,
            True,
            id="opaque-matching-verifier-issuer",
        ),
        pytest.param(
            {"iss": ISSUER, "aud": "client-123", "exp": NOW + 60},
            "user-1",
            ("client-123",),
            "https://accounts.google.com",
            False,
            False,
            id="opaque-mismatched-verifier-issuer",
        ),
        pytest.param(
            {"aud": "client-123"},
            "user-1",
            ("client-123",),
            None,
            False,
            False,
            id="opaque-missing-exp-without-bearer-header",
        ),
        pytest.param(
            {"aud": "client-123", "exp": None},
            "user-1",
            ("client-123",),
            None,
            True,
            False,
            id="opaque-explicit-none-exp-rejected",
        ),
        pytest.param(
            {"aud": "client-123", "exp": NOW},
            "user-1",
            ("client-123",),
            None,
            True,
            False,
            id="opaque-expired-exp-rejected",
        ),
        pytest.param(
            {"aud": "client-123", "exp": NOW + 60},
            "   ",
            ("client-123",),
            None,
            False,
            False,
            id="opaque-blank-sub-rejected",
        ),
        pytest.param(
            {"azp": RESOURCE, "exp": NOW + 60},
            "user-1",
            None,
            None,
            False,
            True,
            id="opaque-no-verifier-aud-accepts-azp-resource",
        ),
        pytest.param(
            {"aud": "other-client", "exp": NOW + 60},
            "user-1",
            None,
            None,
            False,
            False,
            id="opaque-no-verifier-aud-rejects-wrong-aud",
        ),
    ],
)
async def test_mcp_auth_policy_opaque_verifier_claim_boundaries(
    claims: dict[str, Any],
    sub: str,
    audiences: tuple[str, ...] | None,
    verifier_issuer: str | None,
    use_bearer_header: bool,
    expected_ok: bool,
) -> None:
    """MCPAuthPolicy enforces issuer, audience/azp, expiry, and subject checks on OpaqueTokenVerifier."""
    principal = AuthenticatedPrincipal(sub=sub, scopes=("mcp:read",), claims=claims)
    verifier = _stub_opaque_verifier(
        principal,
        audiences=audiences,
        issuer=verifier_issuer,
        use_bearer_header=use_bearer_header,
    )
    policy = MCPAuthPolicy(
        resource=RESOURCE,
        metadata=server_metadata(),
        verify_access=verifier,
        scopes=("mcp:read",),
        clock=Clock(),
    )
    result = await policy.authorize(bearer("test-opaque-token-placeholder"))
    if expected_ok:
        assert isinstance(result, CallerIdentity)
        assert result.user_id == sub
    else:
        assert isinstance(result, MCPHttpResponse)
        assert result.status == 401


@pytest.mark.parametrize(
    "claims",
    [
        pytest.param({"aud": RESOURCE, "exp": NOW + 60}, id="plain-missing-iss"),
        pytest.param({"iss": ISSUER, "azp": RESOURCE, "exp": NOW + 60}, id="plain-azp-only-aud"),
        pytest.param({"iss": ISSUER, "aud": RESOURCE}, id="plain-missing-exp"),
    ],
)
async def test_mcp_auth_policy_keeps_strict_checks_for_non_opaque_verifiers(claims: dict[str, Any]) -> None:
    """Non-opaque verifiers continue to reject missing iss, azp-only aud, and missing exp."""
    principal = AuthenticatedPrincipal(sub="alice", scopes=("mcp:read",), claims=claims)
    policy = MCPAuthPolicy(
        resource=RESOURCE,
        metadata=server_metadata(),
        verify_access=lambda _token: principal,
        scopes=("mcp:read",),
        clock=Clock(),
    )
    result = await policy.authorize(bearer("test-opaque-token-placeholder"))
    assert isinstance(result, MCPHttpResponse)
    assert result.status == 401
