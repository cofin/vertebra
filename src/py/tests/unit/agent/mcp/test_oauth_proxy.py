"""Zero-socket unit tests for OAuthProxy, OIDCProxy, RFC 7662 introspection, PKCE provider, and SEP-835 step-up."""

import asyncio
import base64
import hashlib
import logging
import sys
import time
from collections.abc import Buffer, Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, Literal, Self
from urllib.parse import parse_qs, urlsplit

import msgspec
import pytest
from litestar.testing import AsyncTestClient

from tests._support.http import stateless_mcp_request
from vertebra._vertebra import AsyncHttpClient, HttpResponse, SyncHttpClient
from vertebra.agent.core import validation as agent_validation_mod
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.guards import PermissionDeniedError, RequireScopes
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp.auth import (
    MCPAuthError,
    MCPAuthPolicy,
    OAuthServerMetadata,
    format_bearer_challenge,
)
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.mcp.oauth_proxy import (
    DEFAULT_GOOGLE_TOKENINFO_ENDPOINT,
    PKCE_METHOD_S256,
    IntrospectionTokenVerifier,
    OAuthPKCETokenProvider,
    OAuthProxy,
    OAuthProxyConfig,
    OIDCProxy,
    OIDCProxyConfig,
    PKCEAuthorizationRequest,
    RegisteredOAuthClient,
    TokenInfoVerifier,
    derive_pkce_challenge,
    generate_pkce_verifier,
    verify_pkce_s256,
)
from vertebra.agent.mcp.oauth_proxy import models as oauth_proxy_mod
from vertebra.agent.mcp.oauth_proxy import oidc as oidc_mod
from vertebra.agent.mcp.oauth_proxy import proxy as oauth_proxy_impl_mod
from vertebra.agent.mcp.routes import AsgiMCPApp, MCPBindingsConfig, MCPHttpHandler, WsgiMCPApp
from vertebra.agent.mcp.service import MCPCore
from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.framework import Vertebra
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import TaskGroup, fail_after, run_sync
from vertebra.utils.module_loader import MissingDependencyError
from vertebra.utils.serializers import decode_json, encode_json_bytes

PROXY_ISSUER = "https://mcp.example/oauth"
RESOURCE_URL = "https://mcp.example/mcp"
UPSTREAM_ISSUER = "https://idp.example"
UPSTREAM_AUTH_URL = UPSTREAM_ISSUER + "/authorize"
UPSTREAM_TOKEN_URL = UPSTREAM_ISSUER + "/token"
UPSTREAM_JWKS_URL = UPSTREAM_ISSUER + "/jwks.json"
INTROSPECT_URL = UPSTREAM_ISSUER + "/introspect"
CLIENT_REDIRECT = "https://app.example/callback"
UPSTREAM_CLIENT_ID = "upstream-proxy-client"
UPSTREAM_CLIENT_SECRET = "super-secret-upstream-credential-value"
JWT_SIGNING_SECRET = "test-only-proxy-jwt-signing-secret-32-bytes!"
NOW = 2_200_000_000.0


class _Clock:
    """Mutable deterministic Unix clock for testing TTL expiry."""

    def __init__(self, start: float = NOW) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now


class _CapturedRequest(msgspec.Struct, frozen=True, gc=False):
    """Single HTTP request captured by the zero-socket mock transport."""

    method: str
    url: str
    headers: dict[str, str]
    body: bytes


class _MockTransport:
    """In-memory ``AsyncHttpRequester`` recording requests without opening sockets."""

    def __init__(self, handler: Callable[[_CapturedRequest], HttpResponse]) -> None:
        self._handler = handler
        self.requests: list[_CapturedRequest] = []

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | Sequence[tuple[str, str]] | None = None,
        body: Buffer | None = None,
        timeout_s: float | None = None,
    ) -> HttpResponse:
        _ = timeout_s
        pairs = headers.items() if isinstance(headers, Mapping) else (headers or ())
        lowered = {str(k).lower(): str(v) for k, v in pairs}
        captured = _CapturedRequest(
            method=method.upper(),
            url=url,
            headers=lowered,
            body=bytes(body) if body is not None else b"",
        )
        self.requests.append(captured)
        return self._handler(captured)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        return None


def _json_reply(
    status: int,
    payload: Any,
    *,
    headers: Mapping[str, str] | None = None,
) -> HttpResponse:
    merged = {"Content-Type": "application/json", **(headers or {})}
    return HttpResponse(status, list(merged.items()), encode_json_bytes(payload))


def _proxy_config(**overrides: Any) -> OAuthProxyConfig:
    defaults: dict[str, Any] = {
        "issuer": PROXY_ISSUER,
        "upstream_authorization_endpoint": UPSTREAM_AUTH_URL,
        "upstream_token_endpoint": UPSTREAM_TOKEN_URL,
        "upstream_client_id": UPSTREAM_CLIENT_ID,
        "upstream_client_secret": UPSTREAM_CLIENT_SECRET,
        "resource": RESOURCE_URL,
        "allowed_redirect_uris": (CLIENT_REDIRECT, "http://127.0.0.1:*/callback"),
        "default_scopes": ("mcp:read",),
    }
    defaults.update(overrides)
    return OAuthProxyConfig(**defaults)


def _upstream_token_handler(
    *,
    subject: str = "alice",
    scope: str = "mcp:read",
    expires_in: int = 3600,
    upstream_access: str = "upstream-raw-access-secret-token",
    upstream_refresh: str = "upstream-raw-refresh-secret-token",
    expected_basic_auth: bool = True,
) -> Callable[[_CapturedRequest], HttpResponse]:
    counter = {"n": 0}

    def handle(req: _CapturedRequest) -> HttpResponse:
        if req.url == UPSTREAM_TOKEN_URL and req.method == "POST":
            counter["n"] += 1
            if expected_basic_auth:
                expected_pair = base64.b64encode(f"{UPSTREAM_CLIENT_ID}:{UPSTREAM_CLIENT_SECRET}".encode()).decode(
                    "ascii"
                )
                assert req.headers.get("authorization") == f"Basic {expected_pair}"
            form = parse_qs(req.body.decode("utf-8"))
            grant_type = form["grant_type"][0]
            if grant_type == "authorization_code":
                assert "code_verifier" in form
                return _json_reply(
                    200,
                    {
                        "access_token": f"{upstream_access}-{counter['n']}",
                        "token_type": "Bearer",
                        "expires_in": expires_in,
                        "refresh_token": f"{upstream_refresh}-{counter['n']}",
                        "scope": scope,
                        "sub": subject,
                    },
                )
            if grant_type == "refresh_token":
                return _json_reply(
                    200,
                    {
                        "access_token": f"{upstream_access}-refreshed-{counter['n']}",
                        "token_type": "Bearer",
                        "expires_in": expires_in,
                        "refresh_token": f"{upstream_refresh}-rotated-{counter['n']}",
                        "scope": scope,
                    },
                )
        return _json_reply(404, {"error": "not_found"})

    return handle


def test_pkce_s256_matches_rfc_7636_appendix_b_vector() -> None:
    """PKCE S256 derivation matches the official RFC 7636 Appendix B test vector."""
    rfc_verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
    rfc_challenge = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
    assert derive_pkce_challenge(rfc_verifier) == rfc_challenge
    assert verify_pkce_s256(rfc_verifier, rfc_challenge) is True
    assert verify_pkce_s256("wrong-verifier-" + "x" * 35, rfc_challenge) is False

    generated = generate_pkce_verifier(64)
    assert len(generated) == 64
    assert verify_pkce_s256(generated, derive_pkce_challenge(generated)) is True


@pytest.mark.parametrize("bad_length", [0, 42, 129, True])
def test_generate_pkce_verifier_rejects_out_of_range_length(bad_length: Any) -> None:
    """PKCE verifier generator enforces RFC 7636 43..128 character bounds."""
    with pytest.raises(MCPAuthError, match="length"):
        generate_pkce_verifier(bad_length)


@pytest.mark.parametrize(
    "bad_verifier",
    [
        "too-short",
        "x" * 129,
        "contains space " + "a" * 35,
        "contains$symbol" + "a" * 35,
    ],
)
def test_derive_pkce_challenge_rejects_malformed_verifier(bad_verifier: str) -> None:
    """PKCE S256 derivation rejects verifiers violating length or unreserved character rules."""
    with pytest.raises(MCPAuthError, match="Invalid PKCE"):
        derive_pkce_challenge(bad_verifier)


async def test_dcr_registration_metadata_and_redirect_allowlist() -> None:
    """OAuthProxy serves RFC 8414 metadata and enforces strict RFC 7591 redirect URI allowlists."""
    transport = _MockTransport(_upstream_token_handler())
    proxy = OAuthProxy(_proxy_config(), client=transport, clock=_Clock())

    async with AsyncTestClient(app=proxy.as_asgi(), base_url="https://mcp.example") as client:
        meta_resp = await client.get("/.well-known/oauth-authorization-server/oauth")
        assert meta_resp.status_code == 200
        metadata = meta_resp.json()
        assert metadata["issuer"] == PROXY_ISSUER
        assert metadata["authorization_endpoint"] == PROXY_ISSUER + "/authorize"
        assert metadata["token_endpoint"] == PROXY_ISSUER + "/token"
        assert metadata["registration_endpoint"] == PROXY_ISSUER + "/register"
        assert metadata["code_challenge_methods_supported"] == [PKCE_METHOD_S256]
        assert metadata["client_id_metadata_document_supported"] is True

        head_resp = await client.head("/.well-known/oauth-authorization-server/oauth")
        assert head_resp.status_code == 200
        assert head_resp.content == b""

        pub_reg = await client.post(
            "/oauth/register",
            json={
                "client_name": "Public CLI",
                "redirect_uris": [CLIENT_REDIRECT, "http://127.0.0.1:54321/callback"],
            },
        )
        assert pub_reg.status_code == 201
        assert pub_reg.headers["cache-control"] == "no-store"
        pub_doc = pub_reg.json()
        assert pub_doc["client_id"].startswith("vtb_cli_")
        assert pub_doc["token_endpoint_auth_method"] == "none"
        assert "client_secret" not in pub_doc

        conf_reg = await client.post(
            "/oauth/register",
            json={
                "client_name": "Confidential Client",
                "redirect_uris": [CLIENT_REDIRECT],
                "token_endpoint_auth_method": "client_secret_basic",
            },
        )
        assert conf_reg.status_code == 201
        conf_doc = conf_reg.json()
        assert conf_doc["client_secret"].startswith("vtb_sec_")
        stored = await proxy.resolve_client(conf_doc["client_id"])
        assert conf_doc["client_secret"] not in repr(stored)


@pytest.mark.parametrize(
    "bad_redirect",
    [
        "https://evil.example/callback",
        "http://evil.example/callback",
        "http://127.0.0.1:54321/wrong-path",
        "https://app.example/callback#fragment",
        "https://user:pass@app.example/callback",
        "javascript:alert(1)",
        "data:text/html,hi",
        "file:///etc/passwd",
    ],
)
async def test_dcr_rejects_disallowed_redirect_uris(bad_redirect: str) -> None:
    """DCR rejects every redirect URI that fails the proxy allowlist or URI hygiene checks."""
    proxy = OAuthProxy(_proxy_config(), client=_MockTransport(_upstream_token_handler()), clock=_Clock())
    async with AsyncTestClient(app=proxy.as_asgi(), base_url="https://mcp.example") as client:
        resp = await client.post("/oauth/register", json={"redirect_uris": [bad_redirect]})
        assert resp.status_code == 400
        assert resp.json()["error"] == "invalid_redirect_uri"


async def test_full_pkce_s256_authorize_callback_token_and_refresh_flow() -> None:
    """Complete OAuth 2.1 PKCE S256 flow exchanges codes, verifies tokens, and rotates refresh tokens."""
    clock = _Clock()
    transport = _MockTransport(_upstream_token_handler(expires_in=120))
    proxy = OAuthProxy(_proxy_config(), client=transport, clock=clock)

    async with AsyncTestClient(app=proxy.as_asgi(), base_url="https://mcp.example") as client:
        reg = await client.post("/oauth/register", json={"redirect_uris": [CLIENT_REDIRECT]})
        client_id = reg.json()["client_id"]

        verifier = generate_pkce_verifier()
        challenge = derive_pkce_challenge(verifier)
        auth_resp = await client.get(
            "/oauth/authorize",
            params={
                "response_type": "code",
                "client_id": client_id,
                "redirect_uri": CLIENT_REDIRECT,
                "code_challenge": challenge,
                "code_challenge_method": "S256",
                "scope": "mcp:read",
                "state": "client-csrf-state-1",
            },
            follow_redirects=False,
        )
        assert auth_resp.status_code == 302
        upstream_loc = urlsplit(auth_resp.headers["location"])
        assert f"{upstream_loc.scheme}://{upstream_loc.netloc}{upstream_loc.path}" == UPSTREAM_AUTH_URL
        upstream_query = parse_qs(upstream_loc.query)
        assert upstream_query["client_id"] == [UPSTREAM_CLIENT_ID]
        assert upstream_query["code_challenge_method"] == ["S256"]
        upstream_state = upstream_query["state"][0]

        cb_resp = await client.get(
            "/oauth/callback",
            params={"code": "upstream-auth-code-xyz", "state": upstream_state},
            follow_redirects=False,
        )
        assert cb_resp.status_code == 302
        client_loc = urlsplit(cb_resp.headers["location"])
        assert f"{client_loc.scheme}://{client_loc.netloc}{client_loc.path}" == CLIENT_REDIRECT
        cb_query = parse_qs(client_loc.query)
        assert cb_query["state"] == ["client-csrf-state-1"]
        proxy_code = cb_query["code"][0]

        replayed_cb = await client.get(
            "/oauth/callback",
            params={"code": "upstream-auth-code-xyz", "state": upstream_state},
            follow_redirects=False,
        )
        assert replayed_cb.status_code == 400
        assert replayed_cb.json()["error"] == "invalid_request"

        token_resp = await client.post(
            "/oauth/token",
            data={
                "grant_type": "authorization_code",
                "client_id": client_id,
                "code": proxy_code,
                "redirect_uri": CLIENT_REDIRECT,
                "code_verifier": verifier,
            },
        )
        assert token_resp.status_code == 200
        assert token_resp.headers["cache-control"] == "no-store"
        token_doc = token_resp.json()
        access_token = token_doc["access_token"]
        refresh_token = token_doc["refresh_token"]
        assert token_doc["token_type"] == "Bearer"
        assert token_doc["scope"] == "mcp:read"

        principal = proxy.verify_token(access_token)
        assert principal.sub == "alice"
        assert principal.scopes == ("mcp:read",)
        assert principal.claims["iss"] == PROXY_ISSUER
        assert principal.claims["aud"] == RESOURCE_URL

        replay_code = await client.post(
            "/oauth/token",
            data={
                "grant_type": "authorization_code",
                "client_id": client_id,
                "code": proxy_code,
                "redirect_uri": CLIENT_REDIRECT,
                "code_verifier": verifier,
            },
        )
        assert replay_code.status_code == 400
        assert replay_code.json()["error"] == "invalid_grant"

        escalated = await client.post(
            "/oauth/token",
            data={
                "grant_type": "refresh_token",
                "client_id": client_id,
                "refresh_token": refresh_token,
                "scope": "mcp:read admin:write",
            },
        )
        assert escalated.status_code == 400
        assert escalated.json()["error"] == "invalid_scope"

        second_auth = await client.get(
            "/oauth/authorize",
            params={
                "response_type": "code",
                "client_id": client_id,
                "redirect_uri": CLIENT_REDIRECT,
                "code_challenge": challenge,
                "code_challenge_method": "S256",
            },
            follow_redirects=False,
        )
        second_state = parse_qs(urlsplit(second_auth.headers["location"]).query)["state"][0]
        second_cb = await client.get(
            "/oauth/callback",
            params={"code": "up-2", "state": second_state},
            follow_redirects=False,
        )
        second_code = parse_qs(urlsplit(second_cb.headers["location"]).query)["code"][0]
        second_tok = (
            await client.post(
                "/oauth/token",
                data={
                    "grant_type": "authorization_code",
                    "client_id": client_id,
                    "code": second_code,
                    "redirect_uri": CLIENT_REDIRECT,
                    "code_verifier": verifier,
                },
            )
        ).json()

        clock.now += 150.0
        with pytest.raises(MCPAuthError):
            proxy.verify_token(second_tok["access_token"])

        refreshed = await client.post(
            "/oauth/token",
            data={
                "grant_type": "refresh_token",
                "client_id": client_id,
                "refresh_token": second_tok["refresh_token"],
            },
        )
        assert refreshed.status_code == 200
        refreshed_doc = refreshed.json()
        assert refreshed_doc["access_token"] != second_tok["access_token"]
        assert refreshed_doc["refresh_token"] != second_tok["refresh_token"]
        assert proxy.verify_token(refreshed_doc["access_token"]).sub == "alice"

        replayed_refresh = await client.post(
            "/oauth/token",
            data={
                "grant_type": "refresh_token",
                "client_id": client_id,
                "refresh_token": second_tok["refresh_token"],
            },
        )
        assert replayed_refresh.status_code == 400
        assert replayed_refresh.json()["error"] == "invalid_grant"


@pytest.mark.parametrize(
    ("override_params", "expected_error"),
    [
        ({"code_challenge_method": "plain", "code_challenge": "plain-challenge-text"}, "invalid_request"),
        ({"code_challenge_method": ""}, "invalid_request"),
        ({"code_challenge": "not-a-valid-s256-challenge"}, "invalid_request"),
        ({"code_challenge": ""}, "invalid_request"),
        ({"redirect_uri": "https://evil.example/callback"}, "invalid_redirect_uri"),
        ({"response_type": "token"}, "unsupported_response_type"),
        ({"resource": "https://other.example/mcp"}, "invalid_target"),
    ],
)
async def test_authorize_rejects_invalid_pkce_and_redirect_parameters(
    override_params: dict[str, str],
    expected_error: str,
) -> None:
    """Authorize endpoint rejects plain/missing PKCE, unregistered redirects, and invalid grants."""
    proxy = OAuthProxy(_proxy_config(), client=_MockTransport(_upstream_token_handler()), clock=_Clock())
    async with AsyncTestClient(app=proxy.as_asgi(), base_url="https://mcp.example") as client:
        client_id = (await client.post("/oauth/register", json={"redirect_uris": [CLIENT_REDIRECT]})).json()[
            "client_id"
        ]
        params = {
            "response_type": "code",
            "client_id": client_id,
            "redirect_uri": CLIENT_REDIRECT,
            "code_challenge": derive_pkce_challenge(generate_pkce_verifier()),
            "code_challenge_method": "S256",
            **override_params,
        }
        resp = await client.get("/oauth/authorize", params=params, follow_redirects=False)
        assert resp.status_code == 400
        assert resp.json()["error"] == expected_error


async def test_token_endpoint_rejects_wrong_pkce_verifier_and_burns_code() -> None:
    """Wrong PKCE code_verifier fails verification and invalidates the single-use proxy code."""
    proxy = OAuthProxy(_proxy_config(), client=_MockTransport(_upstream_token_handler()), clock=_Clock())
    async with AsyncTestClient(app=proxy.as_asgi(), base_url="https://mcp.example") as client:
        client_id = (await client.post("/oauth/register", json={"redirect_uris": [CLIENT_REDIRECT]})).json()[
            "client_id"
        ]
        verifier = generate_pkce_verifier()
        challenge = derive_pkce_challenge(verifier)
        auth_resp = await client.get(
            "/oauth/authorize",
            params={
                "response_type": "code",
                "client_id": client_id,
                "redirect_uri": CLIENT_REDIRECT,
                "code_challenge": challenge,
                "code_challenge_method": "S256",
            },
            follow_redirects=False,
        )
        up_state = parse_qs(urlsplit(auth_resp.headers["location"]).query)["state"][0]
        cb_resp = await client.get(
            "/oauth/callback", params={"code": "up-code", "state": up_state}, follow_redirects=False
        )
        proxy_code = parse_qs(urlsplit(cb_resp.headers["location"]).query)["code"][0]

        wrong = await client.post(
            "/oauth/token",
            data={
                "grant_type": "authorization_code",
                "client_id": client_id,
                "code": proxy_code,
                "redirect_uri": CLIENT_REDIRECT,
                "code_verifier": generate_pkce_verifier(),
            },
        )
        assert wrong.status_code == 400
        assert wrong.json()["error"] == "invalid_grant"

        retry_good = await client.post(
            "/oauth/token",
            data={
                "grant_type": "authorization_code",
                "client_id": client_id,
                "code": proxy_code,
                "redirect_uri": CLIENT_REDIRECT,
                "code_verifier": verifier,
            },
        )
        assert retry_good.status_code == 400
        assert retry_good.json()["error"] == "invalid_grant"


async def test_confidential_dcr_client_secret_verification_and_jwt_signing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Confidential DCR clients verify secrets in constant time and lazy PyJWT signs proxy tokens."""
    clock = _Clock()
    proxy = OAuthProxy(
        _proxy_config(jwt_signing_key=JWT_SIGNING_SECRET, jwt_algorithm="HS256"),
        client=_MockTransport(_upstream_token_handler()),
        clock=clock,
    )
    async with AsyncTestClient(app=proxy.as_asgi(), base_url="https://mcp.example") as client:
        reg = (
            await client.post(
                "/oauth/register",
                json={
                    "redirect_uris": [CLIENT_REDIRECT],
                    "token_endpoint_auth_method": "client_secret_basic",
                },
            )
        ).json()
        cid = reg["client_id"]
        csecret = reg["client_secret"]
        verifier = generate_pkce_verifier()
        challenge = derive_pkce_challenge(verifier)

        auth_resp = await client.get(
            "/oauth/authorize",
            params={
                "response_type": "code",
                "client_id": cid,
                "redirect_uri": CLIENT_REDIRECT,
                "code_challenge": challenge,
                "code_challenge_method": "S256",
            },
            follow_redirects=False,
        )
        up_state = parse_qs(urlsplit(auth_resp.headers["location"]).query)["state"][0]
        cb_resp = await client.get(
            "/oauth/callback", params={"code": "up-jwt", "state": up_state}, follow_redirects=False
        )
        proxy_code = parse_qs(urlsplit(cb_resp.headers["location"]).query)["code"][0]

        basic = base64.b64encode(f"{cid}:{csecret}".encode()).decode("ascii")
        token_resp = await client.post(
            "/oauth/token",
            headers={"Authorization": f"Basic {basic}"},
            data={
                "grant_type": "authorization_code",
                "code": proxy_code,
                "redirect_uri": CLIENT_REDIRECT,
                "code_verifier": verifier,
            },
        )
        assert token_resp.status_code == 200
        jwt_token = token_resp.json()["access_token"]
        assert jwt_token.count(".") == 2
        principal = proxy.verify_token(jwt_token)
        assert principal.sub == "alice"
        assert principal.claims["aud"] == RESOURCE_URL

        clock.now += 4000.0
        with pytest.raises(MCPAuthError, match="expired"):
            proxy.verify_token(jwt_token)

    def _missing_jwt(module_name: str, **kwargs: Any) -> Any:
        assert module_name == "jwt"
        assert kwargs.get("package") == "pyjwt"
        assert kwargs.get("install_package") == "pyjwt[crypto]"
        raise MissingDependencyError(
            kwargs.get("package") or module_name,
            install_package=kwargs.get("install_package"),
        )

    monkeypatch.setattr(oauth_proxy_mod, "ensure_module", _missing_jwt)
    with pytest.raises(MissingDependencyError) as missing_exc:
        proxy.verify_token(jwt_token)
    assert missing_exc.value.package == "pyjwt"
    assert missing_exc.value.install_package == "pyjwt[crypto]"
    assert "pyjwt[crypto]" in missing_exc.value.hint


async def test_cimd_client_metadata_fetch_validation_and_caching() -> None:
    """CIMD resolves HTTPS client metadata, caches it, and rejects mismatched client_id documents."""
    cimd_url = "https://client.example/oauth/metadata.json"
    bad_cimd_url = "https://client.example/oauth/mismatch.json"
    fetches = {"count": 0}
    upstream = _upstream_token_handler()

    def handle(req: _CapturedRequest) -> HttpResponse:
        if req.url == cimd_url:
            fetches["count"] += 1
            return _json_reply(
                200,
                {
                    "client_id": cimd_url,
                    "client_name": "CIMD Client",
                    "redirect_uris": [CLIENT_REDIRECT],
                    "token_endpoint_auth_method": "none",
                },
            )
        if req.url == bad_cimd_url:
            return _json_reply(
                200,
                {
                    "client_id": "https://attacker.example/oauth/other.json",
                    "redirect_uris": [CLIENT_REDIRECT],
                },
            )
        return upstream(req)

    proxy = OAuthProxy(
        _proxy_config(allowed_cimd_hosts=("client.example",)),
        client=_MockTransport(handle),
        dns_resolver=lambda host: ["93.184.216.34"],
        clock=_Clock(),
    )
    resolved_first = await proxy.resolve_client(cimd_url)
    resolved_second = await proxy.resolve_client(cimd_url)
    assert resolved_first == resolved_second
    assert resolved_first.is_cimd is True
    assert fetches["count"] == 1

    with pytest.raises(MCPAuthError, match="client_id does not match"):
        await proxy.fetch_cimd(bad_cimd_url)

    with pytest.raises(MCPAuthError, match="allowed_cimd_hosts"):
        await proxy.fetch_cimd("https://unlisted.example/oauth/client.json")


@pytest.mark.parametrize(
    "ssrf_url",
    [
        "http://client.example/oauth/client.json",
        "https://127.0.0.1/oauth/client.json",
        "https://10.0.0.5/oauth/client.json",
        "https://172.16.0.1/oauth/client.json",
        "https://192.168.1.10/oauth/client.json",
        "https://169.254.169.254/latest/meta-data",
        "https://100.64.0.1/oauth/client.json",
        "https://[::1]/oauth/client.json",
        "https://[::ffff:127.0.0.1]/oauth/client.json",
        "https://[::ffff:169.254.169.254]/oauth/client.json",
        "https://localhost/oauth/client.json",
        "https://metadata.internal/oauth/client.json",
        "https://printer.local/oauth/client.json",
    ],
)
async def test_cimd_ssrf_guard_blocks_non_https_and_private_targets(ssrf_url: str) -> None:
    """CIMD fetcher blocks HTTP, loopback, private, link-local, metadata, and internal hosts before any request."""
    transport = _MockTransport(lambda req: _json_reply(200, {}))
    proxy = OAuthProxy(_proxy_config(), client=transport, clock=_Clock())
    with pytest.raises(MCPAuthError):
        await proxy.fetch_cimd(ssrf_url)
    assert transport.requests == []


@pytest.mark.parametrize(
    "resolved_ips",
    [
        ["169.254.169.254"],
        ["10.0.0.1"],
        ["127.0.0.1"],
        ["93.184.216.34", "192.168.1.1"],
        ["::ffff:10.0.0.5"],
        [],
    ],
)
async def test_cimd_dns_ssrf_guard_blocks_private_resolutions(resolved_ips: list[str]) -> None:
    """DNS SSRF guard rejects domains resolving to any private, loopback, or metadata IP."""
    transport = _MockTransport(lambda req: _json_reply(200, {}))
    proxy = OAuthProxy(
        _proxy_config(),
        client=transport,
        dns_resolver=lambda host: resolved_ips,
        clock=_Clock(),
    )
    with pytest.raises(MCPAuthError):
        await proxy.fetch_cimd("https://rebind.example/oauth/client.json")
    assert transport.requests == []


def test_oauth_proxy_config_enforces_https_and_localhost_opt_in() -> None:
    """Non-HTTPS upstream endpoints require explicit allow_insecure_localhost=True and reject redirects."""
    with pytest.raises(MCPAuthError):
        _proxy_config(upstream_token_endpoint="http://127.0.0.1:8080/token")

    local_cfg = _proxy_config(
        issuer="http://127.0.0.1:9000/oauth",
        upstream_authorization_endpoint="http://127.0.0.1:8080/authorize",
        upstream_token_endpoint="http://127.0.0.1:8080/token",
        resource="http://127.0.0.1:9000/mcp",
        allow_insecure_localhost=True,
    )
    assert local_cfg.allow_insecure_localhost is True

    with pytest.raises(MCPAuthError, match="does not follow redirects"):
        OAuthProxy(_proxy_config(), client=AsyncHttpClient(follow_redirects=True))


async def test_oidc_proxy_discovers_upstream_endpoints_and_rejects_issuer_mismatch() -> None:
    """OIDCProxy discovers OIDC 1.0 endpoints and strictly enforces exact issuer matching."""
    discovered_auth = "https://auth.idp.example/oauth2/authorize"
    discovered_token = "https://auth.idp.example/oauth2/token"
    discovered_jwks = "https://auth.idp.example/oauth2/jwks"
    issuer_override = {"value": UPSTREAM_ISSUER}

    def handle(req: _CapturedRequest) -> HttpResponse:
        if req.url == UPSTREAM_ISSUER + "/.well-known/openid-configuration":
            return _json_reply(
                200,
                {
                    "issuer": issuer_override["value"],
                    "authorization_endpoint": discovered_auth,
                    "token_endpoint": discovered_token,
                    "jwks_uri": discovered_jwks,
                },
            )
        if req.url == discovered_token and req.method == "POST":
            return _json_reply(
                200,
                {
                    "access_token": "oidc-upstream-access",
                    "token_type": "Bearer",
                    "expires_in": 600,
                    "scope": "openid mcp:read",
                    "sub": "oidc-alice",
                },
            )
        return _json_reply(404, {"error": "not_found"})

    oidc_cfg = OIDCProxyConfig(
        issuer=PROXY_ISSUER,
        oidc_issuer=UPSTREAM_ISSUER,
        upstream_client_id=UPSTREAM_CLIENT_ID,
        upstream_client_secret=UPSTREAM_CLIENT_SECRET,
        resource=RESOURCE_URL,
        allowed_redirect_uris=(CLIENT_REDIRECT,),
        default_scopes=("openid", "mcp:read"),
    )
    oidc_proxy = await OIDCProxy.from_discovery(oidc_cfg, client=_MockTransport(handle), clock=_Clock())
    assert oidc_proxy.jwks_uri == discovered_jwks
    assert oidc_proxy.discovered_metadata is not None
    assert oidc_proxy.config.upstream_authorization_endpoint == discovered_auth
    assert oidc_proxy.config.upstream_token_endpoint == discovered_token

    async with AsyncTestClient(app=oidc_proxy.as_asgi(), base_url="https://mcp.example") as client:
        cid = (await client.post("/oauth/register", json={"redirect_uris": [CLIENT_REDIRECT]})).json()["client_id"]
        verifier = generate_pkce_verifier()
        auth_resp = await client.get(
            "/oauth/authorize",
            params={
                "response_type": "code",
                "client_id": cid,
                "redirect_uri": CLIENT_REDIRECT,
                "code_challenge": derive_pkce_challenge(verifier),
                "code_challenge_method": "S256",
            },
            follow_redirects=False,
        )
        assert auth_resp.status_code == 302
        assert auth_resp.headers["location"].startswith(discovered_auth)

    issuer_override["value"] = UPSTREAM_ISSUER + "/"
    bad_proxy = OIDCProxy(oidc_cfg, client=_MockTransport(handle), clock=_Clock())
    with pytest.raises(MCPAuthError, match="issuer does not match"):
        await bad_proxy.discover()


@pytest.mark.parametrize(
    ("ttl_seconds", "token_lifetime", "advance", "expected_calls"),
    [
        pytest.param(60.0, 300.0, 30.0, 1, id="within-ttl-and-exp"),
        pytest.param(30.0, 300.0, 30.0, 2, id="after-ttl"),
        pytest.param(60.0, 10.0, 10.0, 2, id="bounded-by-exp"),
        pytest.param(0.0, 300.0, 0.0, 2, id="cache-disabled"),
    ],
)
async def test_introspection_verifier_sha256_ttl_cache_and_redaction(
    ttl_seconds: float,
    token_lifetime: float,
    advance: float,
    expected_calls: int,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """RFC 7662 introspection caches active tokens by SHA-256 digest bounded by min(ttl, exp - now)."""
    clock = _Clock()
    raw_token = "opaque-secret-token-do-not-retain-999"
    introspect_secret = "introspect-client-secret-do-not-leak"

    def handle(req: _CapturedRequest) -> HttpResponse:
        assert req.url == INTROSPECT_URL and req.method == "POST"
        form = parse_qs(req.body.decode("utf-8"))
        assert form["token"] == [raw_token]
        assert form["token_type_hint"] == ["access_token"]
        return _json_reply(
            200,
            {
                "active": True,
                "sub": "bob",
                "iss": UPSTREAM_ISSUER,
                "aud": RESOURCE_URL,
                "scope": "mcp:read mcp:write",
                "exp": int(NOW + token_lifetime),
            },
        )

    transport = _MockTransport(handle)
    verifier = IntrospectionTokenVerifier(
        introspection_endpoint=INTROSPECT_URL,
        client_id="rs-client",
        client_secret=introspect_secret,
        issuer=UPSTREAM_ISSUER,
        audience=RESOURCE_URL,
        required_scopes=("mcp:read",),
        ttl_seconds=ttl_seconds,
        client=transport,
        clock=clock,
    )
    with caplog.at_level(logging.DEBUG):
        first = await verifier(raw_token)
        assert first.sub == "bob"
        assert first.scopes == ("mcp:read", "mcp:write")
        clock.now += advance
        if advance < token_lifetime:
            second = await verifier(raw_token)
            assert second == first
        else:
            with pytest.raises(MCPAuthError, match="expired"):
                await verifier(raw_token)

    assert len(transport.requests) == expected_calls
    assert raw_token not in repr(verifier)
    assert introspect_secret not in repr(verifier)
    assert raw_token not in repr(verifier._cache)
    assert raw_token not in caplog.text
    assert introspect_secret not in caplog.text


@pytest.mark.parametrize(
    ("response_payload", "match_msg"),
    [
        ({"active": False}, "inactive"),
        ({"active": "true", "sub": "bob"}, "inactive"),
        ({"active": True, "sub": "bob", "exp": int(NOW - 5)}, "expired"),
        ({"active": True, "sub": "bob", "exp": int(NOW + 60), "nbf": int(NOW + 10)}, "not yet valid"),
        ({"active": True, "sub": "bob", "exp": int(NOW + 60), "iss": "https://wrong.example"}, "issuer"),
        (
            {
                "active": True,
                "sub": "bob",
                "exp": int(NOW + 60),
                "iss": UPSTREAM_ISSUER,
                "aud": "https://other.example",
            },
            "audience",
        ),
        (
            {
                "active": True,
                "sub": "bob",
                "exp": int(NOW + 60),
                "iss": UPSTREAM_ISSUER,
                "aud": RESOURCE_URL,
                "scope": "other:scope",
            },
            "scopes",
        ),
    ],
)
async def test_introspection_verifier_rejects_invalid_responses_without_caching(
    response_payload: dict[str, Any],
    match_msg: str,
) -> None:
    """Inactive, expired, wrong-issuer, wrong-audience, and under-scoped tokens are rejected and never cached."""
    transport = _MockTransport(lambda req: _json_reply(200, response_payload))
    verifier = IntrospectionTokenVerifier(
        introspection_endpoint=INTROSPECT_URL,
        client_id="rs-client",
        client_secret="rs-secret",
        issuer=UPSTREAM_ISSUER,
        audience=RESOURCE_URL,
        required_scopes=("mcp:read",),
        ttl_seconds=60.0,
        client=transport,
        clock=_Clock(),
    )
    with pytest.raises(MCPAuthError, match=match_msg):
        await verifier("bad-opaque-token")
    with pytest.raises(MCPAuthError, match=match_msg):
        await verifier("bad-opaque-token")
    assert len(transport.requests) == 2


async def test_pkce_token_provider_exchange_refresh_state_check_and_redaction() -> None:
    """OAuthPKCETokenProvider exchanges codes with S256, checks state, refreshes, and redacts secrets."""
    clock = _Clock()
    seen_forms: list[dict[str, list[str]]] = []
    client_secret = "pkce-client-secret-do-not-expose"
    access_v1 = "pkce-access-token-v1-secret"
    refresh_v1 = "pkce-refresh-token-v1-secret"
    access_v2 = "pkce-access-token-v2-secret"

    def handle(req: _CapturedRequest) -> HttpResponse:
        form = parse_qs(req.body.decode("utf-8"))
        seen_forms.append(form)
        if form["grant_type"] == ["authorization_code"]:
            return _json_reply(
                200,
                {
                    "access_token": access_v1,
                    "token_type": "Bearer",
                    "expires_in": 120,
                    "refresh_token": refresh_v1,
                    "scope": "mcp:read",
                },
            )
        if form["grant_type"] == ["refresh_token"]:
            assert form["refresh_token"] == [refresh_v1]
            return _json_reply(
                200,
                {
                    "access_token": access_v2,
                    "token_type": "Bearer",
                    "expires_in": 300,
                    "scope": "mcp:read",
                },
            )
        return _json_reply(400, {"error": "unsupported_grant_type"})

    provider = OAuthPKCETokenProvider(
        authorization_endpoint=PROXY_ISSUER + "/authorize",
        token_endpoint=PROXY_ISSUER + "/token",
        client_id="pkce-client",
        client_secret=client_secret,
        auth_method="client_secret_post",
        redirect_uri=CLIENT_REDIRECT,
        resource=RESOURCE_URL,
        scopes=("mcp:read",),
        refresh_leeway_seconds=20.0,
        client=_MockTransport(handle),
        clock=clock,
    )
    auth_req = provider.build_authorization_request()
    assert auth_req.code_challenge_method == "S256"
    assert auth_req.code_challenge == derive_pkce_challenge(auth_req.code_verifier)
    assert auth_req.code_verifier not in repr(auth_req)

    auth_query = parse_qs(urlsplit(auth_req.authorization_url).query)
    assert auth_query["code_challenge"] == [auth_req.code_challenge]
    assert auth_query["code_challenge_method"] == ["S256"]
    assert auth_query["resource"] == [RESOURCE_URL]

    with pytest.raises(MCPAuthError, match="state"):
        await provider.handle_callback_url(f"{CLIENT_REDIRECT}?code=abc&state=wrong-state")

    token_set = await provider.handle_callback_url(f"{CLIENT_REDIRECT}?code=good-code&state={auth_req.state}")
    assert token_set.access_token == access_v1
    assert seen_forms[0]["code_verifier"] == [auth_req.code_verifier]
    assert await provider() == access_v1
    assert len(seen_forms) == 1

    for text in (repr(provider), repr(token_set)):
        assert access_v1 not in text
        assert refresh_v1 not in text
        assert client_secret not in text
        assert auth_req.code_verifier not in text

    clock.now += 105.0
    assert await provider() == access_v2
    assert len(seen_forms) == 2


async def test_sep_835_per_tool_scope_step_up_via_proxy_and_asgi_mcp_app() -> None:
    """Per-tool scope requirements emit HTTP 403 WWW-Authenticate insufficient_scope step-up headers."""
    clock = _Clock()
    current_upstream_scope = {"value": "mcp:read"}

    def upstream_handler(req: _CapturedRequest) -> HttpResponse:
        return _upstream_token_handler(scope=current_upstream_scope["value"])(req)

    proxy = OAuthProxy(
        _proxy_config(default_scopes=("mcp:read",)),
        client=_MockTransport(upstream_handler),
        clock=clock,
        preregistered_clients=(
            RegisteredOAuthClient(
                client_id="mcp-spa",
                redirect_uris=(CLIENT_REDIRECT,),
                token_endpoint_auth_method="none",
            ),
        ),
    )

    core = MCPCore(config=MCPConfig(allowed_origins=("https://app.example",)))

    @tool(name="read_items")
    def read_items() -> str:
        return "items-ok"

    @tool(name="delete_item")
    def delete_item() -> str:
        return "deleted-ok"

    @tool(name="billing_charge", guards=[RequireScopes("billing:write")])
    def billing_charge() -> str:
        return "charged-ok"

    @tool(name="audit_export", meta={"required_scopes": ("audit:read",)})
    def audit_export() -> str:
        return "audit-ok"

    @tool(name="dynamic_deploy")
    def dynamic_deploy(context: AgentContext) -> str:
        if "deploy:prod" not in context.identity.scopes:
            raise PermissionDeniedError("Missing required scopes: ['deploy:prod']")
        return "deployed-ok"

    for t in (read_items, delete_item, billing_charge, audit_export, dynamic_deploy):
        core.registry.register_tool(t)

    policy = MCPAuthPolicy(
        resource=RESOURCE_URL,
        metadata=proxy.server_metadata(),
        verify_access=proxy.verify_token,
        scopes=("mcp:read",),
        tool_scopes={"delete_item": ("admin:write",)},
        clock=clock,
    )
    asgi_mcp = AsgiMCPApp(core, bindings=MCPBindingsConfig(authorization=policy))
    combined = proxy.as_asgi(fallback=asgi_mcp)

    async with AsyncTestClient(app=combined, base_url="https://mcp.example") as client:
        pr_meta = await client.get("/.well-known/oauth-protected-resource/mcp")
        assert pr_meta.status_code == 200
        assert "admin:write" in pr_meta.json()["scopes_supported"]

        async def _mint_token(scope_str: str) -> str:
            current_upstream_scope["value"] = scope_str
            verifier = generate_pkce_verifier()
            auth_r = await client.get(
                "/oauth/authorize",
                params={
                    "response_type": "code",
                    "client_id": "mcp-spa",
                    "redirect_uri": CLIENT_REDIRECT,
                    "code_challenge": derive_pkce_challenge(verifier),
                    "code_challenge_method": "S256",
                    "scope": scope_str,
                },
                follow_redirects=False,
            )
            up_state = parse_qs(urlsplit(auth_r.headers["location"]).query)["state"][0]
            cb_r = await client.get(
                "/oauth/callback", params={"code": "up-step", "state": up_state}, follow_redirects=False
            )
            p_code = parse_qs(urlsplit(cb_r.headers["location"]).query)["code"][0]
            tok_r = await client.post(
                "/oauth/token",
                data={
                    "grant_type": "authorization_code",
                    "client_id": "mcp-spa",
                    "code": p_code,
                    "redirect_uri": CLIENT_REDIRECT,
                    "code_verifier": verifier,
                },
            )
            assert tok_r.status_code == 200
            return str(tok_r.json()["access_token"])

        read_token = await _mint_token("mcp:read")

        ok_headers, ok_body = stateless_mcp_request("tools/call", params={"name": "read_items"})
        ok_resp = await client.post(
            "/mcp",
            headers={**ok_headers, "Authorization": f"Bearer {read_token}", "Origin": "https://app.example"},
            content=ok_body,
        )
        assert ok_resp.status_code == 200
        assert ok_resp.json()["result"]["content"][0]["text"] == "items-ok"

        del_headers, del_body = stateless_mcp_request("tools/call", params={"name": "delete_item"})
        del_403 = await client.post(
            "/mcp",
            headers={**del_headers, "Authorization": f"Bearer {read_token}", "Origin": "https://app.example"},
            content=del_body,
        )
        assert del_403.status_code == 403
        assert del_403.headers["cache-control"] == "no-store"
        assert del_403.headers["access-control-allow-origin"] == "https://app.example"
        assert del_403.headers["www-authenticate"] == (
            'Bearer error="insufficient_scope", scope="mcp:read admin:write", '
            'resource_metadata="https://mcp.example/.well-known/oauth-protected-resource/mcp"'
        )

        guard_headers, guard_body = stateless_mcp_request("tools/call", params={"name": "billing_charge"})
        guard_403 = await client.post(
            "/mcp",
            headers={**guard_headers, "Authorization": f"Bearer {read_token}"},
            content=guard_body,
        )
        assert guard_403.status_code == 403
        assert guard_403.headers["www-authenticate"] == (
            'Bearer error="insufficient_scope", scope="mcp:read billing:write", '
            'resource_metadata="https://mcp.example/.well-known/oauth-protected-resource/mcp"'
        )

        meta_headers, meta_body = stateless_mcp_request("tools/call", params={"name": "audit_export"})
        meta_403 = await client.post(
            "/mcp",
            headers={**meta_headers, "Authorization": f"Bearer {read_token}"},
            content=meta_body,
        )
        assert meta_403.status_code == 403
        assert 'scope="mcp:read audit:read"' in meta_403.headers["www-authenticate"]

        dyn_headers, dyn_body = stateless_mcp_request("tools/call", params={"name": "dynamic_deploy"})
        dyn_403 = await client.post(
            "/mcp",
            headers={**dyn_headers, "Authorization": f"Bearer {read_token}"},
            content=dyn_body,
        )
        assert dyn_403.status_code == 403
        assert dyn_403.headers["www-authenticate"] == (
            'Bearer error="insufficient_scope", scope="mcp:read deploy:prod", '
            'resource_metadata="https://mcp.example/.well-known/oauth-protected-resource/mcp"'
        )

        elevated_token = await _mint_token("mcp:read admin:write billing:write audit:read deploy:prod")
        ok_del = await client.post(
            "/mcp",
            headers={**del_headers, "Authorization": f"Bearer {elevated_token}"},
            content=del_body,
        )
        assert ok_del.status_code == 200
        assert ok_del.json()["result"]["content"][0]["text"] == "deleted-ok"


async def test_sep_835_bindings_tool_scopes_without_policy_and_wsgi_handler() -> None:
    """MCPBindingsConfig.tool_scopes emits HTTP 403 WWW-Authenticate across MCPHttpHandler and WsgiMCPApp."""
    core = MCPCore()

    @tool(name="purge_cache")
    def purge_cache() -> str:
        return "purged"

    core.registry.register_tool(purge_cache)
    bindings = MCPBindingsConfig(
        tool_scopes={"purge_cache": ("cache:purge",)},
        resource_metadata_url="https://mcp.example/.well-known/oauth-protected-resource/mcp",
    )
    handler = MCPHttpHandler(core, bindings=bindings)
    req_headers, req_body = stateless_mcp_request("tools/call", params={"name": "purge_cache"})

    limited_ctx = AgentContext(identity=CallerIdentity(user_id="alice", scopes=("cache:read",), auth_scheme="jwt"))
    resp_403 = await handler.dispatch("POST", "/mcp", req_headers, req_body, limited_ctx)
    assert resp_403.status == 403
    assert resp_403.headers["WWW-Authenticate"] == (
        'Bearer error="insufficient_scope", scope="cache:purge", '
        'resource_metadata="https://mcp.example/.well-known/oauth-protected-resource/mcp"'
    )

    granted_ctx = AgentContext(identity=CallerIdentity(user_id="alice", scopes=("cache:purge",), auth_scheme="jwt"))
    resp_200 = await handler.dispatch("POST", "/mcp", req_headers, req_body, granted_ctx)
    assert resp_200.status == 200
    assert decode_json(resp_200.body)["result"]["content"][0]["text"] == "purged"

    wsgi = WsgiMCPApp(core, bindings=MCPBindingsConfig(tool_scopes={"purge_cache": ("cache:purge",)}))
    wsgi_403 = await run_sync(wsgi.handle_http, "POST", "/mcp", req_headers, req_body, limited_ctx)
    assert wsgi_403.status == 403
    assert wsgi_403.headers["WWW-Authenticate"] == 'Bearer error="insufficient_scope", scope="cache:purge"'


def test_format_bearer_challenge_quoting_and_proxy_native_mount_and_redaction() -> None:
    """Bearer challenge quoting rejects control characters, native mount adds routes, and reprs redact secrets."""
    header = format_bearer_challenge(
        error="insufficient_scope",
        scope=("mcp:read", "admin:write"),
        resource_metadata="https://mcp.example/.well-known/oauth-protected-resource/mcp",
        error_description='Need "admin" \\ elevated scope',
    )
    assert 'error="insufficient_scope"' in header
    assert 'scope="mcp:read admin:write"' in header
    assert r'error_description="Need \"admin\" \\ elevated scope"' in header

    with pytest.raises(MCPAuthError, match="control character"):
        format_bearer_challenge(error="insufficient_scope", error_description="bad\r\nheader")

    cfg = _proxy_config(jwt_signing_key=JWT_SIGNING_SECRET)
    proxy = OAuthProxy(cfg, client=_MockTransport(_upstream_token_handler()), clock=_Clock())
    assert UPSTREAM_CLIENT_SECRET not in repr(cfg)
    assert JWT_SIGNING_SECRET not in repr(cfg)
    assert UPSTREAM_CLIENT_SECRET not in repr(proxy)
    assert JWT_SIGNING_SECRET not in repr(proxy)

    oidc_cfg = OIDCProxyConfig(
        issuer=PROXY_ISSUER,
        oidc_issuer=UPSTREAM_ISSUER,
        upstream_client_id=UPSTREAM_CLIENT_ID,
        upstream_client_secret=UPSTREAM_CLIENT_SECRET,
        jwt_signing_key=JWT_SIGNING_SECRET,
    )
    assert UPSTREAM_CLIENT_SECRET not in repr(oidc_cfg)
    assert JWT_SIGNING_SECRET not in repr(oidc_cfg)

    app = Vertebra()
    proxy.mount(app)
    mounted_paths = {route.path for route in app.routes}
    assert "/.well-known/oauth-authorization-server/oauth" in mounted_paths
    assert "/oauth/register" in mounted_paths
    assert "/oauth/authorize" in mounted_paths
    assert "/oauth/callback" in mounted_paths
    assert "/oauth/token" in mounted_paths


def test_oauth_proxy_module_does_not_eagerly_import_jwt() -> None:
    """Importing oauth_proxy never eagerly requires PyJWT at import time."""
    assert "vertebra.agent.mcp.oauth_proxy" in sys.modules
    assert "jwt" not in oauth_proxy_mod.__dict__


async def test_pkce_token_provider_drives_oauth_proxy_end_to_end() -> None:
    """OAuthPKCETokenProvider completes interactive PKCE S256 against OAuthProxy via authorize_handler."""
    clock = _Clock()
    proxy = OAuthProxy(
        _proxy_config(),
        client=_MockTransport(_upstream_token_handler()),
        clock=clock,
        preregistered_clients=(
            RegisteredOAuthClient(
                client_id="auto-cli",
                redirect_uris=(CLIENT_REDIRECT,),
                token_endpoint_auth_method="none",
            ),
        ),
    )

    async with AsyncTestClient(app=proxy.as_asgi(), base_url="https://mcp.example") as client:

        async def _drive_browser(auth_req: PKCEAuthorizationRequest) -> str:
            parts = urlsplit(auth_req.authorization_url)
            auth_resp = await client.get(f"{parts.path}?{parts.query}", follow_redirects=False)
            assert auth_resp.status_code == 302
            up_state = parse_qs(urlsplit(auth_resp.headers["location"]).query)["state"][0]
            cb_resp = await client.get(
                "/oauth/callback",
                params={"code": "up-auto-code", "state": up_state},
                follow_redirects=False,
            )
            assert cb_resp.status_code == 302
            return cb_resp.headers["location"]

        class _AsgiProxyRequester:
            async def request(
                self,
                method: str,
                url: str,
                *,
                headers: Mapping[str, str] | Sequence[tuple[str, str]] | None = None,
                body: Buffer | None = None,
                timeout_s: float | None = None,
            ) -> HttpResponse:
                _ = timeout_s
                parts = urlsplit(url)
                hdr_dict = dict(headers.items()) if isinstance(headers, Mapping) else dict(headers or ())
                resp = await proxy.handle_request(
                    method,
                    parts.path,
                    query_string=parts.query,
                    headers=hdr_dict,
                    body=bytes(body) if body is not None else b"",
                )
                return HttpResponse(resp.status, list(resp.headers.items()), resp.body)

        provider = OAuthPKCETokenProvider(
            authorization_endpoint=proxy.authorization_endpoint,
            token_endpoint=proxy.token_endpoint,
            client_id="auto-cli",
            redirect_uri=CLIENT_REDIRECT,
            resource=RESOURCE_URL,
            scopes=("mcp:read",),
            authorize_handler=_drive_browser,
            client=_AsgiProxyRequester(),
            clock=clock,
        )
        token = await provider()
        assert provider.has_token is True
        assert proxy.verify_token(token).sub == "alice"


async def test_introspection_verifier_with_mcp_auth_policy_and_invalidation() -> None:
    """IntrospectionTokenVerifier integrates directly with MCPAuthPolicy and supports explicit invalidation."""
    clock = _Clock()
    calls = {"count": 0}
    opaque = "opaque-mcp-policy-token-123"

    def handle(req: _CapturedRequest) -> HttpResponse:
        calls["count"] += 1
        form = parse_qs(req.body.decode("utf-8"))
        assert form["client_id"] == ["rs-post"] and form["client_secret"] == ["rs-post-secret"]
        return _json_reply(
            200,
            {
                "active": True,
                "sub": "carol",
                "iss": UPSTREAM_ISSUER,
                "resource": RESOURCE_URL,
                "aud": RESOURCE_URL,
                "scope": "mcp:read",
                "exp": int(NOW + 120),
            },
        )

    verifier = IntrospectionTokenVerifier(
        introspection_endpoint=INTROSPECT_URL,
        client_id="rs-post",
        client_secret=lambda: "rs-post-secret",
        auth_method="client_secret_post",
        issuer=UPSTREAM_ISSUER,
        audience=RESOURCE_URL,
        ttl_seconds=60.0,
        client=_MockTransport(handle),
        clock=clock,
    )
    policy = MCPAuthPolicy(
        resource=RESOURCE_URL,
        metadata=OAuthServerMetadata(
            issuer=UPSTREAM_ISSUER,
            token_endpoint=UPSTREAM_TOKEN_URL,
            grant_types=("authorization_code",),
            auth_methods=("client_secret_basic",),
        ),
        verify_access=verifier,
        scopes=("mcp:read",),
        verification_cache_seconds=0.0,
        clock=clock,
    )
    first = await policy.authorize({"authorization": f"Bearer {opaque}"})
    assert isinstance(first, CallerIdentity) and first.user_id == "carol"
    second = await policy.authorize({"authorization": f"Bearer {opaque}"})
    assert isinstance(second, CallerIdentity) and calls["count"] == 1
    verifier.invalidate(opaque)
    third = await policy.authorize({"authorization": f"Bearer {opaque}"})
    assert isinstance(third, CallerIdentity) and calls["count"] == 2


async def test_proxy_rejects_disabled_dcr_duplicate_params_and_wrong_client_secret() -> None:
    """OAuthProxy rejects disabled DCR, duplicate OAuth parameters, and mismatched confidential credentials."""
    disabled_dcr = OAuthProxy(
        _proxy_config(enable_dcr=False),
        client=_MockTransport(_upstream_token_handler()),
        clock=_Clock(),
    )
    assert disabled_dcr.registration_endpoint is None
    assert "registration_endpoint" not in disabled_dcr.metadata_document()
    resp_404 = await disabled_dcr.handle_request("POST", "/oauth/register", body=b'{"redirect_uris":[]}')
    assert resp_404.status == 404

    dup_resp = await disabled_dcr.handle_request(
        "GET",
        "/oauth/authorize",
        query_string="client_id=a&client_id=b",
    )
    assert dup_resp.status == 400
    assert decode_json(dup_resp.body)["error"] == "invalid_request"

    proxy = OAuthProxy(_proxy_config(), client=_MockTransport(_upstream_token_handler()), clock=_Clock())
    async with AsyncTestClient(app=proxy.as_asgi(), base_url="https://mcp.example") as client:
        reg = (
            await client.post(
                "/oauth/register",
                json={"redirect_uris": [CLIENT_REDIRECT], "token_endpoint_auth_method": "client_secret_post"},
            )
        ).json()
        verifier = generate_pkce_verifier()
        auth_r = await client.get(
            "/oauth/authorize",
            params={
                "response_type": "code",
                "client_id": reg["client_id"],
                "redirect_uri": CLIENT_REDIRECT,
                "code_challenge": derive_pkce_challenge(verifier),
                "code_challenge_method": "S256",
            },
            follow_redirects=False,
        )
        up_state = parse_qs(urlsplit(auth_r.headers["location"]).query)["state"][0]
        cb_r = await client.get("/oauth/callback", params={"code": "up-c", "state": up_state}, follow_redirects=False)
        proxy_code = parse_qs(urlsplit(cb_r.headers["location"]).query)["code"][0]

        bad_secret = await client.post(
            "/oauth/token",
            data={
                "grant_type": "authorization_code",
                "client_id": reg["client_id"],
                "client_secret": "wrong-secret",
                "code": proxy_code,
                "redirect_uri": CLIENT_REDIRECT,
                "code_verifier": verifier,
            },
        )
        assert bad_secret.status_code == 401
        assert bad_secret.json()["error"] == "invalid_client"


@pytest.mark.parametrize("address", ["2002:7f00:1::", "2001:0:7f00:1::", "2001:0:808:808::80ff:fffe"])
async def test_cimd_loopback_opt_in_excludes_tunnels(address: str) -> None:
    transport = _MockTransport(lambda req: _json_reply(200, {}))
    proxy = OAuthProxy(
        _proxy_config(allow_insecure_localhost=True),
        client=transport,
        dns_resolver=lambda host: [address],
        clock=_Clock(),
    )
    with pytest.raises(MCPAuthError):
        await proxy.fetch_cimd("https://client.example/oauth/client.json")
    assert transport.requests == []


def _build_shared_store(store_kind: str, clock: _Clock) -> SyncCacheStore | AsyncCacheStore:
    if store_kind == "sync":
        return SyncCacheStore("memory://", key_prefix="vtb:oauth:", _clock=clock)
    return AsyncCacheStore("memory://", key_prefix="vtb:oauth:", _clock=clock)


@pytest.mark.parametrize("bad_url", ["not-a-url", "ftp://cache.example/oauth", "http://cache.example/oauth"])
def test_proxy_configs_validate_and_forward_cache_url(bad_url: str) -> None:
    """OAuthProxyConfig and OIDCProxyConfig validate cache_url schemes and forward cache_url."""
    with pytest.raises(ValueError, match="Unsupported cache URL scheme"):
        _proxy_config(cache_url=bad_url)
    with pytest.raises(ValueError, match="Unsupported cache URL scheme"):
        OIDCProxyConfig(
            issuer=PROXY_ISSUER,
            oidc_issuer=UPSTREAM_ISSUER,
            upstream_client_id=UPSTREAM_CLIENT_ID,
            upstream_client_secret=UPSTREAM_CLIENT_SECRET,
            cache_url=bad_url,
        )
    oidc_cfg = OIDCProxyConfig(
        issuer=PROXY_ISSUER,
        oidc_issuer=UPSTREAM_ISSUER,
        upstream_client_id=UPSTREAM_CLIENT_ID,
        upstream_client_secret=UPSTREAM_CLIENT_SECRET,
        cache_url="memory://",
    )
    forwarded = oidc_cfg.to_proxy_config(
        authorization_endpoint=UPSTREAM_AUTH_URL,
        token_endpoint=UPSTREAM_TOKEN_URL,
    )
    assert forwarded.cache_url == "memory://"


@pytest.mark.parametrize("store_kind", ["sync", "async"])
async def test_shared_store_dcr_authorize_exchange_verify_and_refresh_across_proxies(store_kind: str) -> None:
    """Two OAuthProxy instances sharing SyncCacheStore or AsyncCacheStore complete the full OAuth lifecycle."""
    clock = _Clock()
    store = _build_shared_store(store_kind, clock)
    transport = _MockTransport(_upstream_token_handler())
    proxy_a = OAuthProxy(_proxy_config(), client=transport, clock=clock, cache_store=store)
    proxy_b = OAuthProxy(_proxy_config(), client=transport, clock=clock, cache_store=store)

    reg_resp = await proxy_a.handle_request(
        "POST",
        "/oauth/register",
        body=encode_json_bytes(
            {
                "client_name": "Shared Confidential Client",
                "redirect_uris": [CLIENT_REDIRECT],
                "token_endpoint_auth_method": "client_secret_post",
            }
        ),
    )
    assert reg_resp.status == 201
    reg_doc = decode_json(reg_resp.body)
    client_id = reg_doc["client_id"]
    client_secret = reg_doc["client_secret"]

    resolved_on_b = await proxy_b.resolve_client(client_id)
    assert resolved_on_b.client_id == client_id
    assert resolved_on_b.is_dynamic is True
    assert resolved_on_b.client_secret_hash is not None

    verifier = generate_pkce_verifier()
    auth_query = (
        f"response_type=code&client_id={client_id}&redirect_uri={CLIENT_REDIRECT}"
        f"&code_challenge={derive_pkce_challenge(verifier)}&code_challenge_method=S256&state=cli-state"
    )
    auth_resp = await proxy_a.handle_request("GET", "/oauth/authorize", query_string=auth_query)
    assert auth_resp.status == 302
    upstream_state = parse_qs(urlsplit(auth_resp.headers["Location"]).query)["state"][0]

    cb_resp = await proxy_a.handle_request(
        "GET",
        "/oauth/callback",
        query_string=f"code=upstream-code-1&state={upstream_state}",
    )
    assert cb_resp.status == 302
    cb_query = parse_qs(urlsplit(cb_resp.headers["Location"]).query)
    assert cb_query["state"] == ["cli-state"]
    proxy_code = cb_query["code"][0]

    replay_cb = await proxy_b.handle_request(
        "GET",
        "/oauth/callback",
        query_string=f"code=upstream-code-1&state={upstream_state}",
    )
    assert replay_cb.status == 400
    assert decode_json(replay_cb.body)["error"] == "invalid_request"

    token_form = (
        f"grant_type=authorization_code&client_id={client_id}&client_secret={client_secret}"
        f"&code={proxy_code}&redirect_uri={CLIENT_REDIRECT}&code_verifier={verifier}"
    ).encode()
    tok_resp = await proxy_b.handle_request(
        "POST",
        "/oauth/token",
        headers={"content-type": "application/x-www-form-urlencoded"},
        body=token_form,
    )
    assert tok_resp.status == 200
    tok_doc = decode_json(tok_resp.body)
    access_token = tok_doc["access_token"]
    refresh_token = tok_doc["refresh_token"]

    principal_b = await proxy_b.verify_token_async(access_token)
    principal_a = await proxy_a.verify_token_async(access_token)
    assert principal_b.sub == "alice"
    assert principal_a.sub == "alice"

    if store_kind == "sync":
        assert proxy_b.verify_token(access_token).sub == "alice"
    else:
        with pytest.raises(ImproperConfigurationError, match="verify_token_async"):
            proxy_b.verify_token(access_token)

    refresh_form = (
        f"grant_type=refresh_token&client_id={client_id}&client_secret={client_secret}&refresh_token={refresh_token}"
    ).encode()
    refresh_resp = await proxy_b.handle_request(
        "POST",
        "/oauth/token",
        headers={"content-type": "application/x-www-form-urlencoded"},
        body=refresh_form,
    )
    assert refresh_resp.status == 200
    refreshed_doc = decode_json(refresh_resp.body)
    assert refreshed_doc["access_token"] != access_token
    assert (await proxy_a.verify_token_async(refreshed_doc["access_token"])).sub == "alice"

    replay_refresh = await proxy_a.handle_request(
        "POST",
        "/oauth/token",
        headers={"content-type": "application/x-www-form-urlencoded"},
        body=refresh_form,
    )
    assert replay_refresh.status == 400
    assert decode_json(replay_refresh.body)["error"] == "invalid_grant"

    await proxy_a.aclose()
    await proxy_b.aclose()
    assert (await proxy_b.verify_token_async(refreshed_doc["access_token"])).sub == "alice"
    if isinstance(store, AsyncCacheStore):
        await store.aclose()
    else:
        store.close()


@pytest.mark.parametrize("store_kind", ["sync", "async"])
async def test_shared_store_concurrent_code_exchange_allows_single_winner(store_kind: str) -> None:
    """Concurrent authorization code exchange across two instances allows one winner and rejects replay."""
    clock = _Clock()
    store = _build_shared_store(store_kind, clock)
    transport = _MockTransport(_upstream_token_handler())
    proxy_a = OAuthProxy(_proxy_config(), client=transport, clock=clock, cache_store=store)
    proxy_b = OAuthProxy(_proxy_config(), client=transport, clock=clock, cache_store=store)

    reg_resp = await proxy_a.handle_request(
        "POST",
        "/oauth/register",
        body=encode_json_bytes({"redirect_uris": [CLIENT_REDIRECT]}),
    )
    client_id = decode_json(reg_resp.body)["client_id"]
    verifier = generate_pkce_verifier()
    auth_resp = await proxy_a.handle_request(
        "GET",
        "/oauth/authorize",
        query_string=(
            f"response_type=code&client_id={client_id}&redirect_uri={CLIENT_REDIRECT}"
            f"&code_challenge={derive_pkce_challenge(verifier)}&code_challenge_method=S256"
        ),
    )
    upstream_state = parse_qs(urlsplit(auth_resp.headers["Location"]).query)["state"][0]
    cb_resp = await proxy_a.handle_request(
        "GET",
        "/oauth/callback",
        query_string=f"code=upstream-code-1&state={upstream_state}",
    )
    proxy_code = parse_qs(urlsplit(cb_resp.headers["Location"]).query)["code"][0]

    form_body = (
        f"grant_type=authorization_code&client_id={client_id}"
        f"&code={proxy_code}&redirect_uri={CLIENT_REDIRECT}&code_verifier={verifier}"
    ).encode()
    results: list[tuple[int, dict[str, Any]]] = []

    async def _exchange(target: OAuthProxy) -> None:
        resp = await target.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=form_body,
        )
        results.append((resp.status, decode_json(resp.body)))

    async with TaskGroup() as tg:
        tg.start_soon(_exchange, proxy_a)
        tg.start_soon(_exchange, proxy_b)

    statuses = sorted(status for status, _ in results)
    assert statuses == [200, 400]
    errors = [payload["error"] for status, payload in results if status == 400]
    assert errors == ["invalid_grant"]

    if isinstance(store, AsyncCacheStore):
        await store.aclose()
    else:
        store.close()


@pytest.mark.parametrize("store_kind", ["sync", "async"])
async def test_shared_store_revoke_token_invalidates_access_and_refresh_across_proxies(store_kind: str) -> None:
    """revoke_token deletes opaque access and refresh tokens across all proxy instances."""
    clock = _Clock()
    store = _build_shared_store(store_kind, clock)
    transport = _MockTransport(_upstream_token_handler())
    proxy_a = OAuthProxy(_proxy_config(), client=transport, clock=clock, cache_store=store)
    proxy_b = OAuthProxy(_proxy_config(), client=transport, clock=clock, cache_store=store)

    reg_resp = await proxy_a.handle_request(
        "POST",
        "/oauth/register",
        body=encode_json_bytes({"redirect_uris": [CLIENT_REDIRECT]}),
    )
    client_id = decode_json(reg_resp.body)["client_id"]
    verifier = generate_pkce_verifier()
    auth_resp = await proxy_a.handle_request(
        "GET",
        "/oauth/authorize",
        query_string=(
            f"response_type=code&client_id={client_id}&redirect_uri={CLIENT_REDIRECT}"
            f"&code_challenge={derive_pkce_challenge(verifier)}&code_challenge_method=S256"
        ),
    )
    upstream_state = parse_qs(urlsplit(auth_resp.headers["Location"]).query)["state"][0]
    cb_resp = await proxy_a.handle_request(
        "GET",
        "/oauth/callback",
        query_string=f"code=upstream-code-1&state={upstream_state}",
    )
    proxy_code = parse_qs(urlsplit(cb_resp.headers["Location"]).query)["code"][0]
    tok_resp = await proxy_a.handle_request(
        "POST",
        "/oauth/token",
        headers={"content-type": "application/x-www-form-urlencoded"},
        body=(
            f"grant_type=authorization_code&client_id={client_id}"
            f"&code={proxy_code}&redirect_uri={CLIENT_REDIRECT}&code_verifier={verifier}"
        ).encode(),
    )
    tok_doc = decode_json(tok_resp.body)
    access_token = tok_doc["access_token"]
    refresh_token = tok_doc["refresh_token"]

    assert await proxy_a.revoke_token("") is False
    assert await proxy_a.revoke_token(access_token) is True
    assert await proxy_b.revoke_token(access_token) is False

    with pytest.raises(MCPAuthError, match="Invalid or expired"):
        await proxy_b.verify_token_async(access_token)
    if store_kind == "sync":
        with pytest.raises(MCPAuthError, match="Invalid or expired"):
            proxy_b.verify_token(access_token)

    assert await proxy_a.revoke_token(refresh_token) is True
    assert await proxy_b.revoke_token(refresh_token) is False

    refresh_resp = await proxy_b.handle_request(
        "POST",
        "/oauth/token",
        headers={"content-type": "application/x-www-form-urlencoded"},
        body=(f"grant_type=refresh_token&client_id={client_id}&refresh_token={refresh_token}").encode(),
    )
    assert refresh_resp.status == 400
    assert decode_json(refresh_resp.body)["error"] == "invalid_grant"

    if isinstance(store, AsyncCacheStore):
        await store.aclose()
    else:
        store.close()


async def test_cache_url_owned_sync_store_prefixes_ttls_and_idempotent_aclose(tmp_path: Path) -> None:
    """cache_url constructs an owned SyncCacheStore supporting synchronous verify_token, prefixes, TTLs, and aclose."""
    db_path = tmp_path / "oauth_proxy.db"
    cache_url = f"sqlite:///{db_path}"
    clock = _Clock()
    transport = _MockTransport(_upstream_token_handler(expires_in=120))
    proxy_a = OAuthProxy(_proxy_config(cache_url=cache_url, code_ttl_seconds=60.0), client=transport, clock=clock)
    proxy_b = OAuthProxy(_proxy_config(cache_url=cache_url, code_ttl_seconds=60.0), client=transport, clock=clock)

    try:
        reg_resp = await proxy_a.handle_request(
            "POST",
            "/oauth/register",
            body=encode_json_bytes({"redirect_uris": [CLIENT_REDIRECT]}),
        )
        client_id = decode_json(reg_resp.body)["client_id"]
        verifier = generate_pkce_verifier()
        auth_resp = await proxy_a.handle_request(
            "GET",
            "/oauth/authorize",
            query_string=(
                f"response_type=code&client_id={client_id}&redirect_uri={CLIENT_REDIRECT}"
                f"&code_challenge={derive_pkce_challenge(verifier)}&code_challenge_method=S256"
            ),
        )
        upstream_state = parse_qs(urlsplit(auth_resp.headers["Location"]).query)["state"][0]
        cb_resp = await proxy_a.handle_request(
            "GET",
            "/oauth/callback",
            query_string=f"code=upstream-code-1&state={upstream_state}",
        )
        proxy_code = parse_qs(urlsplit(cb_resp.headers["Location"]).query)["code"][0]

        tok_resp = await proxy_b.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=(
                f"grant_type=authorization_code&client_id={client_id}"
                f"&code={proxy_code}&redirect_uri={CLIENT_REDIRECT}&code_verifier={verifier}"
            ).encode(),
        )
        assert tok_resp.status == 200
        tok_doc = decode_json(tok_resp.body)
        access_token = tok_doc["access_token"]
        assert proxy_b.verify_token(access_token).sub == "alice"

        clock.now += 121.0
        with pytest.raises(MCPAuthError, match="Invalid or expired"):
            proxy_b.verify_token(access_token)
    finally:
        await proxy_a.aclose()
        await proxy_a.aclose()
        await proxy_b.aclose()


async def test_resolve_relative_key_prefix_avoids_double_prefix_and_oidc_forwards_store() -> None:
    """Shared stores avoid double key prefixing and OIDCProxy forwards cache_store and cache_key_prefix."""
    clock = _Clock()
    store = SyncCacheStore("memory://", key_prefix="vtb:oauth:", _clock=clock)
    try:

        def handle(req: _CapturedRequest) -> HttpResponse:
            if req.url == UPSTREAM_ISSUER + "/.well-known/openid-configuration":
                return _json_reply(
                    200,
                    {
                        "issuer": UPSTREAM_ISSUER,
                        "authorization_endpoint": UPSTREAM_AUTH_URL,
                        "token_endpoint": UPSTREAM_TOKEN_URL,
                        "jwks_uri": UPSTREAM_JWKS_URL,
                    },
                )
            return _upstream_token_handler()(req)

        oidc_cfg = OIDCProxyConfig(
            issuer=PROXY_ISSUER,
            oidc_issuer=UPSTREAM_ISSUER,
            upstream_client_id=UPSTREAM_CLIENT_ID,
            upstream_client_secret=UPSTREAM_CLIENT_SECRET,
            allowed_redirect_uris=(CLIENT_REDIRECT,),
        )
        oidc_proxy = await OIDCProxy.from_discovery(
            oidc_cfg,
            client=_MockTransport(handle),
            clock=clock,
            cache_store=store,
            cache_key_prefix="vtb:oauth:",
        )
        reg_resp = await oidc_proxy.handle_request(
            "POST",
            "/oauth/register",
            body=encode_json_bytes({"redirect_uris": [CLIENT_REDIRECT]}),
        )
        assert reg_resp.status == 201
        client_id = decode_json(reg_resp.body)["client_id"]
        digest = hashlib.sha256(client_id.encode("utf-8")).hexdigest()
        assert store.get(f"client:{digest}") is not None
        assert store.get(f"vtb:oauth:client:{digest}") is None
    finally:
        store.close()


def _client_secret_hash(secret: str) -> bytes:
    return hashlib.sha256(secret.encode("utf-8")).digest()


@pytest.mark.parametrize("auth_method", ["client_secret_basic", "client_secret_post"])
@pytest.mark.parametrize("registration_mode", ["preregistered", "dcr"])
async def test_client_credentials_issues_scoped_access_token_without_refresh_token(
    auth_method: Literal["client_secret_basic", "client_secret_post"],
    registration_mode: str,
) -> None:
    """Confidential clients obtain scoped access tokens via client_credentials without refresh_token."""
    transport = _MockTransport(_upstream_token_handler())
    clock = _Clock()
    client_secret = "test-token-placeholder-secret"
    preregistered: tuple[RegisteredOAuthClient, ...] = ()
    if registration_mode == "preregistered":
        preregistered = (
            RegisteredOAuthClient(
                client_id="m2m-worker",
                token_endpoint_auth_method=auth_method,
                grant_types=("client_credentials",),
                response_types=(),
                allowed_scopes=("mcp:read", "mcp:write"),
                client_secret_hash=_client_secret_hash(client_secret),
            ),
        )
    proxy = OAuthProxy(
        _proxy_config(default_scopes=("mcp:read",)),
        client=transport,
        clock=clock,
        preregistered_clients=preregistered,
    )
    assert "client_credentials" in proxy.metadata_document()["grant_types_supported"]
    assert "client_credentials" in proxy.server_metadata().grant_types

    async with AsyncTestClient(app=proxy.as_asgi(), base_url="https://mcp.example") as client:
        if registration_mode == "dcr":
            reg_resp = await client.post(
                "/oauth/register",
                json={
                    "grant_types": ["client_credentials"],
                    "token_endpoint_auth_method": auth_method,
                },
            )
            assert reg_resp.status_code == 201
            reg_doc = reg_resp.json()
            assert reg_doc["redirect_uris"] == []
            assert reg_doc["grant_types"] == ["client_credentials"]
            assert reg_doc["response_types"] == []
            client_id = reg_doc["client_id"]
            client_secret = reg_doc["client_secret"]
            requested_scope = "mcp:read"
        else:
            client_id = "m2m-worker"
            requested_scope = "mcp:write"

        headers: dict[str, str] = {}
        form_data: dict[str, str] = {
            "grant_type": "client_credentials",
            "scope": requested_scope,
            "resource": RESOURCE_URL,
        }
        if auth_method == "client_secret_basic":
            encoded = base64.b64encode(f"{client_id}:{client_secret}".encode("ascii")).decode("ascii")
            headers["Authorization"] = f"Basic {encoded}"
        else:
            form_data["client_id"] = client_id
            form_data["client_secret"] = client_secret

        token_resp = await client.post("/oauth/token", headers=headers, data=form_data)
        assert token_resp.status_code == 200
        assert token_resp.headers["cache-control"] == "no-store"
        token_doc = token_resp.json()
        assert token_doc["token_type"] == "Bearer"
        assert "refresh_token" not in token_doc
        assert token_doc["scope"] == requested_scope

        principal = proxy.verify_token(token_doc["access_token"])
        assert principal.sub == client_id
        assert principal.scopes == (requested_scope,)
        assert principal.claims["client_id"] == client_id
        assert principal.claims["aud"] == RESOURCE_URL
        assert transport.requests == []


@pytest.mark.parametrize(
    ("allowed_scopes", "default_scopes", "requested_scope", "expected_scopes"),
    [
        (("mcp:read", "mcp:write"), ("mcp:read",), None, ("mcp:read", "mcp:write")),
        (None, ("mcp:read",), None, ("mcp:read",)),
        (None, (), "mcp:custom mcp:tools", ("mcp:custom", "mcp:tools")),
        (None, (), None, ()),
    ],
)
async def test_client_credentials_scope_fallbacks(
    allowed_scopes: tuple[str, ...] | None,
    default_scopes: tuple[str, ...],
    requested_scope: str | None,
    expected_scopes: tuple[str, ...],
) -> None:
    """client_credentials falls back cleanly across allowed_scopes, default_scopes, and requested scopes."""
    secret = "test-token-placeholder-secret"
    proxy = OAuthProxy(
        _proxy_config(default_scopes=default_scopes),
        client=_MockTransport(_upstream_token_handler()),
        clock=_Clock(),
        preregistered_clients=(
            RegisteredOAuthClient(
                client_id="m2m-scopes",
                token_endpoint_auth_method="client_secret_post",
                grant_types=("client_credentials",),
                response_types=(),
                allowed_scopes=allowed_scopes,
                client_secret_hash=_client_secret_hash(secret),
            ),
        ),
    )
    form: dict[str, str] = {
        "grant_type": "client_credentials",
        "client_id": "m2m-scopes",
        "client_secret": secret,
    }
    if requested_scope is not None:
        form["scope"] = requested_scope

    async with AsyncTestClient(app=proxy.as_asgi(), base_url="https://mcp.example") as client:
        resp = await client.post("/oauth/token", data=form)
        assert resp.status_code == 200
        doc = resp.json()
        assert "refresh_token" not in doc
        principal = proxy.verify_token(doc["access_token"])
        assert principal.scopes == expected_scopes
        if expected_scopes:
            assert doc["scope"] == " ".join(expected_scopes)
        else:
            assert "scope" not in doc


@pytest.mark.parametrize(
    ("case", "expected_status", "expected_error"),
    [
        ("wrong_secret_post", 401, "invalid_client"),
        ("wrong_secret_basic", 401, "invalid_client"),
        ("auth_method_mismatch", 401, "invalid_client"),
        ("public_none_client", 401, "invalid_client"),
        ("unknown_client", 401, "invalid_client"),
        ("missing_grant", 400, "unauthorized_client"),
        ("disallowed_client_scope", 400, "invalid_scope"),
        ("disallowed_default_scope", 400, "invalid_scope"),
        ("invalid_scope_syntax", 400, "invalid_scope"),
        ("mismatched_resource", 400, "invalid_target"),
    ],
)
async def test_client_credentials_rejects_invalid_clients_grants_scopes_and_resources(
    case: str,
    expected_status: int,
    expected_error: str,
) -> None:
    """client_credentials enforces confidential auth, grant authorization, scope bounds, and resource target."""
    secret = "test-token-placeholder-secret"
    secret_hash = _client_secret_hash(secret)
    proxy = OAuthProxy(
        _proxy_config(default_scopes=("mcp:read",)),
        client=_MockTransport(_upstream_token_handler()),
        clock=_Clock(),
        preregistered_clients=(
            RegisteredOAuthClient(
                client_id="m2m-basic",
                token_endpoint_auth_method="client_secret_basic",
                grant_types=("client_credentials",),
                response_types=(),
                allowed_scopes=("mcp:read",),
                client_secret_hash=secret_hash,
            ),
            RegisteredOAuthClient(
                client_id="m2m-post",
                token_endpoint_auth_method="client_secret_post",
                grant_types=("client_credentials",),
                response_types=(),
                allowed_scopes=None,
                client_secret_hash=secret_hash,
            ),
            RegisteredOAuthClient(
                client_id="public-cli",
                redirect_uris=(CLIENT_REDIRECT,),
                token_endpoint_auth_method="none",
                grant_types=("authorization_code", "client_credentials"),
            ),
            RegisteredOAuthClient(
                client_id="auth-code-only",
                redirect_uris=(CLIENT_REDIRECT,),
                token_endpoint_auth_method="client_secret_post",
                grant_types=("authorization_code", "refresh_token"),
                client_secret_hash=secret_hash,
            ),
        ),
    )

    headers: dict[str, str] = {}
    form: dict[str, str] = {"grant_type": "client_credentials"}
    if case == "wrong_secret_post":
        form.update({"client_id": "m2m-post", "client_secret": "wrong-secret"})
    elif case == "wrong_secret_basic":
        encoded = base64.b64encode(b"m2m-basic:wrong-secret").decode("ascii")
        headers["Authorization"] = f"Basic {encoded}"
    elif case == "auth_method_mismatch":
        form.update({"client_id": "m2m-basic", "client_secret": secret})
    elif case == "public_none_client":
        form["client_id"] = "public-cli"
    elif case == "unknown_client":
        form.update({"client_id": "missing-client", "client_secret": secret})
    elif case == "missing_grant":
        form.update({"client_id": "auth-code-only", "client_secret": secret})
    elif case == "disallowed_client_scope":
        encoded = base64.b64encode(f"m2m-basic:{secret}".encode("ascii")).decode("ascii")
        headers["Authorization"] = f"Basic {encoded}"
        form["scope"] = "mcp:read mcp:admin"
    elif case == "disallowed_default_scope":
        form.update({"client_id": "m2m-post", "client_secret": secret, "scope": "mcp:admin"})
    elif case == "invalid_scope_syntax":
        form.update({"client_id": "m2m-post", "client_secret": secret, "scope": 'bad"scope'})
    elif case == "mismatched_resource":
        form.update({"client_id": "m2m-post", "client_secret": secret, "resource": "https://other.example/mcp"})

    async with AsyncTestClient(app=proxy.as_asgi(), base_url="https://mcp.example") as client:
        resp = await client.post("/oauth/token", headers=headers, data=form)
        assert resp.status_code == expected_status
        assert resp.json()["error"] == expected_error


@pytest.mark.parametrize(
    "payload",
    [
        {"grant_types": ["client_credentials"], "token_endpoint_auth_method": "none"},
        {
            "grant_types": ["authorization_code", "client_credentials"],
            "token_endpoint_auth_method": "client_secret_basic",
        },
    ],
)
async def test_client_credentials_requires_redirect_uris_for_public_or_interactive_clients(
    payload: dict[str, Any],
) -> None:
    """Omitting redirect_uris is rejected unless grant_types is strictly client_credentials on a confidential client."""
    proxy = OAuthProxy(_proxy_config(), client=_MockTransport(_upstream_token_handler()), clock=_Clock())
    async with AsyncTestClient(app=proxy.as_asgi(), base_url="https://mcp.example") as client:
        resp = await client.post("/oauth/register", json=payload)
        assert resp.status_code == 400
        assert resp.json()["error"] == "invalid_redirect_uri"

    with pytest.raises(MCPAuthError, match="redirect_uri"):
        OAuthProxy(
            _proxy_config(),
            client=_MockTransport(_upstream_token_handler()),
            clock=_Clock(),
            preregistered_clients=(
                RegisteredOAuthClient(
                    client_id="invalid-preregistered",
                    token_endpoint_auth_method=payload["token_endpoint_auth_method"],
                    grant_types=tuple(payload["grant_types"]),
                ),
            ),
        )


async def test_oauth_proxy_aclose_closes_owned_native_client_only_and_offloads_sync_cache(
    tmp_path: Path,
) -> None:
    """aclose() closes an owned AsyncHttpClient even when cache close fails, leaving injected clients open."""

    def _is_closed(client: AsyncHttpClient) -> bool:
        return client.closed

    class _FailingCloseSyncStore(SyncCacheStore):
        def close(self) -> None:
            super().close()
            raise RuntimeError("cache close boom")

    owned_proxy = OAuthProxy(_proxy_config(), clock=_Clock())
    assert owned_proxy._uses_native_client is True
    assert type(owned_proxy._client) is AsyncHttpClient
    assert _is_closed(owned_proxy._client) is False
    await owned_proxy.aclose()
    assert _is_closed(owned_proxy._client) is True

    injected_client = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        borrowed_proxy = OAuthProxy(_proxy_config(), client=injected_client, clock=_Clock())
        await borrowed_proxy.aclose()
        assert _is_closed(injected_client) is False
    finally:
        injected_client.close()

    failing_store = _FailingCloseSyncStore(f"sqlite:///{tmp_path / 'fail.db'}", key_prefix="vtb:oauth:")
    broken_cache_proxy = OAuthProxy(_proxy_config(), cache_store=failing_store, clock=_Clock())
    broken_cache_proxy._owns_cache_store = True
    with pytest.raises(RuntimeError, match="cache close boom"):
        await broken_cache_proxy.aclose()
    assert type(broken_cache_proxy._client) is AsyncHttpClient
    assert _is_closed(broken_cache_proxy._client) is True


async def test_oauth_proxy_consume_cached_record_clamps_subsecond_claim_ttl(
    tmp_path: Path,
) -> None:
    """_consume_cached_record clamps :consumed claim TTL to >= 1.0s and offloads non-memory SyncCacheStore."""
    clock = _Clock()
    seen_ttls: list[float | None] = []

    class _RecordingSyncCacheStore(SyncCacheStore):
        def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
            seen_ttls.append(ttl)
            return super().add(key, value, ttl=ttl)

    store = _RecordingSyncCacheStore("sqlite:///" + str(tmp_path / "ttl.db"), key_prefix="vtb:oauth:", _clock=clock)
    proxy = OAuthProxy(
        _proxy_config(code_ttl_seconds=10.0),
        client=_MockTransport(_upstream_token_handler()),
        clock=clock,
        cache_store=store,
    )
    try:
        reg_resp = await proxy.handle_request(
            "POST",
            "/oauth/register",
            body=encode_json_bytes({"redirect_uris": [CLIENT_REDIRECT]}),
        )
        client_id = decode_json(reg_resp.body)["client_id"]
        verifier = generate_pkce_verifier()
        auth_resp = await proxy.handle_request(
            "GET",
            "/oauth/authorize",
            query_string=(
                f"response_type=code&client_id={client_id}&redirect_uri={CLIENT_REDIRECT}"
                f"&code_challenge={derive_pkce_challenge(verifier)}&code_challenge_method=S256"
            ),
        )
        upstream_state = parse_qs(urlsplit(auth_resp.headers["Location"]).query)["state"][0]
        cb_resp = await proxy.handle_request(
            "GET",
            "/oauth/callback",
            query_string=f"code=upstream-code-1&state={upstream_state}",
        )
        proxy_code = parse_qs(urlsplit(cb_resp.headers["Location"]).query)["code"][0]

        clock.now += 9.75
        tok_resp = await proxy.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=(
                f"grant_type=authorization_code&client_id={client_id}"
                f"&code={proxy_code}&redirect_uri={CLIENT_REDIRECT}&code_verifier={verifier}"
            ).encode(),
        )
        assert tok_resp.status == 200
        assert seen_ttls[-1] == 1.0
    finally:
        await proxy.aclose()
        store.close()


@pytest.mark.parametrize("use_cache_store", [False, True], ids=["memory", "cache-store"])
async def test_oauth_proxy_refresh_token_preserved_until_validation_and_upstream_succeed(
    use_cache_store: bool,
) -> None:
    """Wrong client creds, invalid scope, or failed upstream refresh leave the refresh token intact; replay fails."""
    clock = _Clock()
    fail_upstream_refresh = {"value": True}

    def _handler(req: _CapturedRequest) -> HttpResponse:
        form = parse_qs(req.body.decode("utf-8"))
        if form.get("grant_type") == ["refresh_token"] and fail_upstream_refresh["value"]:
            return _json_reply(502, {"error": "temporarily_unavailable"})
        return _upstream_token_handler(expires_in=60, scope="mcp:read")(req)

    store = AsyncCacheStore("memory://", key_prefix="vtb:oauth-rt:", _clock=clock) if use_cache_store else None
    proxy = OAuthProxy(
        _proxy_config(default_scopes=("mcp:read",)),
        client=_MockTransport(_handler),
        clock=clock,
        cache_store=store,
    )
    try:
        reg_resp = await proxy.handle_request(
            "POST",
            "/oauth/register",
            body=encode_json_bytes(
                {
                    "redirect_uris": [CLIENT_REDIRECT],
                    "token_endpoint_auth_method": "client_secret_post",
                }
            ),
        )
        assert reg_resp.status == 201
        reg_doc = decode_json(reg_resp.body)
        client_id = reg_doc["client_id"]
        client_secret = reg_doc["client_secret"]

        verifier = generate_pkce_verifier()
        auth_resp = await proxy.handle_request(
            "GET",
            "/oauth/authorize",
            query_string=(
                f"response_type=code&client_id={client_id}&redirect_uri={CLIENT_REDIRECT}"
                f"&code_challenge={derive_pkce_challenge(verifier)}&code_challenge_method=S256"
            ),
        )
        up_state = parse_qs(urlsplit(auth_resp.headers["Location"]).query)["state"][0]
        cb_resp = await proxy.handle_request("GET", "/oauth/callback", query_string=f"code=up-rt&state={up_state}")
        proxy_code = parse_qs(urlsplit(cb_resp.headers["Location"]).query)["code"][0]

        tok_resp = await proxy.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=(
                f"grant_type=authorization_code&client_id={client_id}&client_secret={client_secret}"
                f"&code={proxy_code}&redirect_uri={CLIENT_REDIRECT}&code_verifier={verifier}"
            ).encode(),
        )
        assert tok_resp.status == 200
        refresh_token = decode_json(tok_resp.body)["refresh_token"]

        bad_auth = await proxy.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=(
                f"grant_type=refresh_token&client_id={client_id}&client_secret=wrong-secret"
                f"&refresh_token={refresh_token}"
            ).encode(),
        )
        assert bad_auth.status == 401
        assert decode_json(bad_auth.body)["error"] == "invalid_client"

        bad_scope = await proxy.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=(
                f"grant_type=refresh_token&client_id={client_id}&client_secret={client_secret}"
                f"&refresh_token={refresh_token}&scope=mcp:read+admin:write"
            ).encode(),
        )
        assert bad_scope.status == 400
        assert decode_json(bad_scope.body)["error"] == "invalid_scope"

        clock.now += 65.0
        bad_upstream = await proxy.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=(
                f"grant_type=refresh_token&client_id={client_id}&client_secret={client_secret}"
                f"&refresh_token={refresh_token}"
            ).encode(),
        )
        assert bad_upstream.status == 400
        assert decode_json(bad_upstream.body)["error"] == "invalid_grant"

        fail_upstream_refresh["value"] = False
        good_refresh = await proxy.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=(
                f"grant_type=refresh_token&client_id={client_id}&client_secret={client_secret}"
                f"&refresh_token={refresh_token}"
            ).encode(),
        )
        assert good_refresh.status == 200
        good_doc = decode_json(good_refresh.body)
        assert good_doc["access_token"]
        assert good_doc["refresh_token"] != refresh_token

        replay = await proxy.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=(
                f"grant_type=refresh_token&client_id={client_id}&client_secret={client_secret}"
                f"&refresh_token={refresh_token}"
            ).encode(),
        )
        assert replay.status == 400
        assert decode_json(replay.body)["error"] == "invalid_grant"
    finally:
        await proxy.aclose()
        if store is not None:
            await store.aclose()


async def test_oauth_proxy_lazy_head_eviction_and_native_public_dns_bypass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OAuthProxy avoids per-insert O(N) _prune_expired scans and skips OS DNS for owned public AsyncHttpClient."""
    prune_calls = 0
    original_prune = OAuthProxy._prune_expired

    def _counting_prune(store: dict[bytes, Any], now: float) -> None:
        nonlocal prune_calls
        prune_calls += 1
        original_prune(store, now)

    monkeypatch.setattr(OAuthProxy, "_prune_expired", staticmethod(_counting_prune))

    clock = _Clock()
    proxy = OAuthProxy(
        _proxy_config(max_pending_transactions=4, code_ttl_seconds=10.0),
        client=_MockTransport(_upstream_token_handler()),
        clock=clock,
    )
    reg_resp = await proxy.handle_request(
        "POST",
        "/oauth/register",
        body=encode_json_bytes({"redirect_uris": [CLIENT_REDIRECT]}),
    )
    client_id = decode_json(reg_resp.body)["client_id"]
    verifier = generate_pkce_verifier()
    challenge = derive_pkce_challenge(verifier)
    auth_query = (
        f"response_type=code&client_id={client_id}&redirect_uri={CLIENT_REDIRECT}"
        f"&code_challenge={challenge}&code_challenge_method=S256"
    )
    for _ in range(3):
        resp = await proxy.handle_request("GET", "/oauth/authorize", query_string=auth_query)
        assert resp.status == 302
    assert prune_calls == 0

    clock.now += 15.0
    resp = await proxy.handle_request("GET", "/oauth/authorize", query_string=auth_query)
    assert resp.status == 302
    assert prune_calls == 0
    assert len(proxy._transactions) == 1

    os_dns_calls: list[str] = []

    def _spy_os_dns(host: str, _port: int | None = None) -> tuple[str, ...]:
        os_dns_calls.append(host)
        return ("93.184.216.34",)

    monkeypatch.setattr(agent_validation_mod, "resolve_os_host_ips", _spy_os_dns)

    owned_proxy = OAuthProxy(_proxy_config(), clock=clock)
    try:
        assert owned_proxy._native_public_client is True
        await oauth_proxy_mod._assert_safe_remote_url(
            "https://idp.example.com/token",
            allow_insecure_localhost=False,
            dns_resolver=None,
            enforce_os_dns=owned_proxy._uses_native_client,
            native_public_client=owned_proxy._native_public_client,
            label="upstream_token_endpoint",
        )
        assert os_dns_calls == []

        owned_reg = await owned_proxy.handle_request(
            "POST",
            "/oauth/register",
            body=encode_json_bytes({"redirect_uris": [CLIENT_REDIRECT]}),
        )
        owned_cid = decode_json(owned_reg.body)["client_id"]
        owned_auth = await owned_proxy.handle_request(
            "GET",
            "/oauth/authorize",
            query_string=(
                f"response_type=code&client_id={owned_cid}&redirect_uri={CLIENT_REDIRECT}"
                f"&code_challenge={challenge}&code_challenge_method=S256"
            ),
        )
        assert owned_auth.status == 302
        assert len(os_dns_calls) == 1
        os_dns_calls.clear()
    finally:
        await owned_proxy.aclose()

    injected = AsyncHttpClient(follow_redirects=False, trust_env=False)
    try:
        borrowed_proxy = OAuthProxy(_proxy_config(), client=injected, clock=clock)
        assert borrowed_proxy._native_public_client is False
        await oauth_proxy_mod._assert_safe_remote_url(
            "https://idp.example.com/token",
            allow_insecure_localhost=False,
            dns_resolver=None,
            enforce_os_dns=borrowed_proxy._uses_native_client,
            native_public_client=borrowed_proxy._native_public_client,
            label="upstream_token_endpoint",
        )
        assert os_dns_calls == ["idp.example.com"]
    finally:
        injected.close()


@pytest.mark.parametrize("use_cache_store", [False, True])
async def test_oauth_proxy_concurrent_refresh_issues_single_upstream_post_and_preserves_502_retry(
    monkeypatch: pytest.MonkeyPatch,
    use_cache_store: bool,
) -> None:
    """Concurrent refresh calls serialize to one upstream POST, and a 502 leaves the refresh token retryable."""
    clock = _Clock()
    store = AsyncCacheStore("memory://", key_prefix="vtb:oauth-race:", _clock=clock) if use_cache_store else None
    proxy = OAuthProxy(
        _proxy_config(default_scopes=("mcp:read",)),
        client=_MockTransport(_upstream_token_handler(expires_in=60, scope="mcp:read")),
        clock=clock,
        cache_store=store,
    )
    try:
        reg_resp = await proxy.handle_request(
            "POST",
            "/oauth/register",
            body=encode_json_bytes(
                {"redirect_uris": [CLIENT_REDIRECT], "token_endpoint_auth_method": "client_secret_post"}
            ),
        )
        reg_doc = decode_json(reg_resp.body)
        client_id = reg_doc["client_id"]
        client_secret = reg_doc["client_secret"]

        verifier = generate_pkce_verifier()
        auth_resp = await proxy.handle_request(
            "GET",
            "/oauth/authorize",
            query_string=(
                f"response_type=code&client_id={client_id}&redirect_uri={CLIENT_REDIRECT}"
                f"&code_challenge={derive_pkce_challenge(verifier)}&code_challenge_method=S256"
            ),
        )
        up_state = parse_qs(urlsplit(auth_resp.headers["Location"]).query)["state"][0]
        cb_resp = await proxy.handle_request("GET", "/oauth/callback", query_string=f"code=up-race&state={up_state}")
        proxy_code = parse_qs(urlsplit(cb_resp.headers["Location"]).query)["code"][0]
        tok_resp = await proxy.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=(
                f"grant_type=authorization_code&client_id={client_id}&client_secret={client_secret}"
                f"&code={proxy_code}&redirect_uri={CLIENT_REDIRECT}&code_verifier={verifier}"
            ).encode(),
        )
        refresh_token = decode_json(tok_resp.body)["refresh_token"]
        refresh_body = (
            f"grant_type=refresh_token&client_id={client_id}&client_secret={client_secret}"
            f"&refresh_token={refresh_token}"
        ).encode()

        clock.now += 120.0
        upstream_calls = 0
        fail_next = True
        entered = asyncio.Event()
        release = asyncio.Event()

        async def _fake_post_upstream(_self: OAuthProxy, form: dict[str, str]) -> dict[str, Any]:
            nonlocal upstream_calls
            assert form["grant_type"] == "refresh_token"
            upstream_calls += 1
            if fail_next:
                raise MCPAuthError("upstream HTTP 502")
            entered.set()
            await release.wait()
            return {"access_token": "up-new-at", "refresh_token": "up-new-rt", "expires_in": 60}

        monkeypatch.setattr(OAuthProxy, "_post_upstream_token", _fake_post_upstream)

        failed = await proxy.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=refresh_body,
        )
        assert failed.status == 400
        assert upstream_calls == 1

        fail_next = False
        upstream_calls = 0
        t1 = asyncio.create_task(
            proxy.handle_request(
                "POST",
                "/oauth/token",
                headers={"content-type": "application/x-www-form-urlencoded"},
                body=refresh_body,
            )
        )
        await asyncio.wait_for(entered.wait(), timeout=2.0)
        t2 = asyncio.create_task(
            proxy.handle_request(
                "POST",
                "/oauth/token",
                headers={"content-type": "application/x-www-form-urlencoded"},
                body=refresh_body,
            )
        )
        loop = asyncio.get_running_loop()
        tick: asyncio.Future[None] = loop.create_future()
        loop.call_soon(tick.set_result, None)
        await tick
        release.set()

        r1, r2 = await asyncio.gather(t1, t2)
        assert sorted((r1.status, r2.status)) == [200, 400]
        assert upstream_calls == 1
        assert not proxy._refresh_locks
        assert not proxy._refresh_in_flight
    finally:
        await proxy.aclose()
        if store is not None:
            await store.aclose()


async def _issue_test_refresh_token(proxy: OAuthProxy) -> tuple[str, bytes]:
    """Register a client and complete an authorization-code exchange returning ``(refresh_token, form_body)``."""
    reg_resp = await proxy.handle_request(
        "POST",
        "/oauth/register",
        body=encode_json_bytes(
            {"redirect_uris": [CLIENT_REDIRECT], "token_endpoint_auth_method": "client_secret_post"}
        ),
    )
    reg_doc = decode_json(reg_resp.body)
    client_id = reg_doc["client_id"]
    client_secret = reg_doc["client_secret"]
    verifier = generate_pkce_verifier()
    auth_resp = await proxy.handle_request(
        "GET",
        "/oauth/authorize",
        query_string=(
            f"response_type=code&client_id={client_id}&redirect_uri={CLIENT_REDIRECT}"
            f"&code_challenge={derive_pkce_challenge(verifier)}&code_challenge_method=S256"
        ),
    )
    up_state = parse_qs(urlsplit(auth_resp.headers["Location"]).query)["state"][0]
    cb_resp = await proxy.handle_request("GET", "/oauth/callback", query_string=f"code=up-code&state={up_state}")
    proxy_code = parse_qs(urlsplit(cb_resp.headers["Location"]).query)["code"][0]
    tok_resp = await proxy.handle_request(
        "POST",
        "/oauth/token",
        headers={"content-type": "application/x-www-form-urlencoded"},
        body=(
            f"grant_type=authorization_code&client_id={client_id}&client_secret={client_secret}"
            f"&code={proxy_code}&redirect_uri={CLIENT_REDIRECT}&code_verifier={verifier}"
        ).encode(),
    )
    refresh_token = str(decode_json(tok_resp.body)["refresh_token"])
    refresh_body = (
        f"grant_type=refresh_token&client_id={client_id}&client_secret={client_secret}&refresh_token={refresh_token}"
    ).encode()
    return refresh_token, refresh_body


async def test_oidc_proxy_discovery_checks_discovered_endpoints_with_native_public_client_false(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OIDCProxy.discover validates discovered endpoints with native_public_client=False even with an owned client."""
    oidc_cfg = OIDCProxyConfig(
        issuer=PROXY_ISSUER,
        oidc_issuer=UPSTREAM_ISSUER,
        upstream_client_id=UPSTREAM_CLIENT_ID,
        upstream_client_secret=UPSTREAM_CLIENT_SECRET,
        resource=RESOURCE_URL,
        allowed_redirect_uris=(CLIENT_REDIRECT,),
        default_scopes=("openid", "mcp:read"),
    )
    checks: list[tuple[str, bool, bool]] = []

    async def _record_safe_url(
        _url: str,
        *,
        allow_insecure_localhost: bool = False,
        dns_resolver: Any = None,
        enforce_os_dns: bool = False,
        native_public_client: bool = False,
        label: str = "",
    ) -> None:
        _ = (allow_insecure_localhost, dns_resolver)
        checks.append((label, enforce_os_dns, native_public_client))

    def _handle(_req: _CapturedRequest) -> HttpResponse:
        return _json_reply(
            200,
            {
                "issuer": UPSTREAM_ISSUER,
                "authorization_endpoint": f"{UPSTREAM_ISSUER}/auth",
                "token_endpoint": f"{UPSTREAM_ISSUER}/token",
                "jwks_uri": f"{UPSTREAM_ISSUER}/jwks",
            },
        )

    monkeypatch.setattr(oidc_mod, "_assert_safe_remote_url", _record_safe_url)
    proxy = OIDCProxy(oidc_cfg, clock=_Clock())
    orig_client = proxy._client
    proxy._client = _MockTransport(_handle)
    try:
        assert proxy._uses_native_client is True
        assert proxy._native_public_client is True
        await proxy.discover()
        assert checks == [
            ("OIDC discovery URL", True, True),
            ("OIDC authorization_endpoint", True, False),
            ("OIDC token_endpoint", True, False),
            ("OIDC jwks_uri", True, False),
        ]
    finally:
        proxy._client = orig_client
        await proxy.aclose()


async def test_oauth_proxy_memory_refresh_in_flight_blocks_non_refreshing_pop() -> None:
    """Memory-mode non-refreshing caller returns 400 without popping a token currently in _refresh_in_flight."""
    clock = _Clock()
    proxy = OAuthProxy(
        _proxy_config(default_scopes=("mcp:read",)),
        client=_MockTransport(_upstream_token_handler(expires_in=60, scope="mcp:read")),
        clock=clock,
    )
    try:
        refresh_token, refresh_body = await _issue_test_refresh_token(proxy)
        digest = oauth_proxy_mod._sha256_digest(refresh_token)
        proxy._refresh_in_flight.add(digest)
        blocked = await proxy.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=refresh_body,
        )
        assert blocked.status == 400
        assert digest in proxy._refresh_tokens

        proxy._refresh_in_flight.discard(digest)
        allowed = await proxy.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=refresh_body,
        )
        assert allowed.status == 200
        assert digest not in proxy._refresh_tokens
    finally:
        await proxy.aclose()


async def test_oauth_proxy_cache_refresh_claim_ownership_timeout_and_clock_recheck(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cache-mode refresh claims guard non-expired tokens, bound upstream timeout, check ownership, and recheck clock."""
    clock = _Clock()
    store = AsyncCacheStore("memory://", key_prefix="vtb:oauth-claim:", _clock=clock)
    proxy = OAuthProxy(
        _proxy_config(default_scopes=("mcp:read",), refresh_token_ttl_seconds=180.0),
        client=_MockTransport(_upstream_token_handler(expires_in=60, scope="mcp:read")),
        clock=clock,
        cache_store=store,
    )
    try:
        rt_live, body_live = await _issue_test_refresh_token(proxy)
        claim_live = f"{proxy._cache_key('rt', rt_live)}:refreshing"
        await store.set(claim_live, b"held-by-other-01", ttl=30.0)
        rejected = await proxy.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=body_live,
        )
        assert rejected.status == 400
        assert await store.get(claim_live) == b"held-by-other-01"
        await store.delete(claim_live)

        added_claims: list[tuple[str, int, float]] = []
        advance_on_add = [0.0]
        orig_cache_add = OAuthProxy._cache_add

        async def _spy_cache_add(self: OAuthProxy, key: str, value: bytes, *, ttl: float | None = None) -> bool:
            added_claims.append((key, len(value), ttl if ttl is not None else 0.0))
            ok = await orig_cache_add(self, key, value, ttl=ttl)
            if ok and advance_on_add[0] > 0.0:
                clock.now += advance_on_add[0]
                advance_on_add[0] = 0.0
            return ok

        monkeypatch.setattr(OAuthProxy, "_cache_add", _spy_cache_add)
        ok_resp = await proxy.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=body_live,
        )
        assert ok_resp.status == 200
        assert any(key == claim_live and length == 16 for key, length, _ in added_claims)
        assert await store.get(claim_live) is None

        rt_slow, body_slow = await _issue_test_refresh_token(proxy)
        claim_slow = f"{proxy._cache_key('rt', rt_slow)}:refreshing"
        clock.now += 120.0
        captured_budgets: list[float] = []
        real_fail_after = fail_after

        def _fast_fail_after(delay: float) -> Any:
            captured_budgets.append(delay)
            return real_fail_after(min(delay, 0.05))

        upstream_calls = 0

        async def _slow_upstream(_self: OAuthProxy, _form: dict[str, str]) -> dict[str, Any]:
            nonlocal upstream_calls
            upstream_calls += 1
            await asyncio.Event().wait()
            return {"access_token": "never"}

        monkeypatch.setattr(oauth_proxy_impl_mod, "fail_after", _fast_fail_after)
        monkeypatch.setattr(OAuthProxy, "_post_upstream_token", _slow_upstream)
        added_claims.clear()
        timed_out = await asyncio.wait_for(
            proxy.handle_request(
                "POST",
                "/oauth/token",
                headers={"content-type": "application/x-www-form-urlencoded"},
                body=body_slow,
            ),
            timeout=5.0,
        )
        assert timed_out.status == 400
        assert upstream_calls == 1
        assert len(captured_budgets) == 1
        slow_ttl = next(ttl for key, _length, ttl in added_claims if key == claim_slow)
        assert 0.0 < captured_budgets[0] <= slow_ttl - min(5.0, slow_ttl * 0.25) < slow_ttl
        assert await store.get(claim_slow) is None

        owner_key = "manual:refreshing"
        owner_a = b"owner-a-01234567"
        owner_b = b"owner-b-01234567"
        await store.set(owner_key, owner_a, ttl=60.0)
        await proxy._release_refresh_claim(
            owner_key, owner_b, deadline_mono=time.monotonic() + 60.0, deadline_clock=clock.now + 60.0
        )
        assert await store.get(owner_key) == owner_a
        await proxy._release_refresh_claim(
            owner_key, owner_a, deadline_mono=time.monotonic() + 60.0, deadline_clock=clock.now
        )
        assert await store.get(owner_key) == owner_a
        await proxy._release_refresh_claim(
            owner_key, owner_a, deadline_mono=time.monotonic() + 60.0, deadline_clock=clock.now + 60.0
        )
        assert await store.get(owner_key) is None

        peek_nows: list[float] = []
        orig_peek = OAuthProxy._peek_cached_record

        async def _spy_peek(self: OAuthProxy, kind: str, raw_value: str, cls: Any, now_val: float) -> Any:
            peek_nows.append(now_val)
            return await orig_peek(self, kind, raw_value, cls, now_val)

        monkeypatch.setattr(OAuthProxy, "_peek_cached_record", _spy_peek)
        upstream_calls = 0
        advance_on_add[0] = 100.0
        before_clock = clock.now
        expired_resp = await proxy.handle_request(
            "POST",
            "/oauth/token",
            headers={"content-type": "application/x-www-form-urlencoded"},
            body=body_slow,
        )
        assert expired_resp.status == 400
        assert upstream_calls == 0
        assert peek_nows == [before_clock, before_clock + 100.0]
    finally:
        await proxy.aclose()
        await store.aclose()


class _MockSyncTransport:
    """In-memory ``SyncHttpRequester`` recording requests without opening sockets."""

    def __init__(self, handler: Callable[[_CapturedRequest], HttpResponse]) -> None:
        self._handler = handler
        self.requests: list[_CapturedRequest] = []

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | Sequence[tuple[str, str]] | None = None,
        body: Buffer | None = None,
        timeout_s: float | None = None,
    ) -> HttpResponse:
        _ = timeout_s
        pairs = headers.items() if isinstance(headers, Mapping) else (headers or ())
        lowered = {str(k).lower(): str(v) for k, v in pairs}
        captured = _CapturedRequest(
            method=method.upper(),
            url=url,
            headers=lowered,
            body=bytes(body) if body is not None else b"",
        )
        self.requests.append(captured)
        return self._handler(captured)


@pytest.mark.parametrize(
    ("aud_field", "expiry_fields", "expect_derived_exp"),
    [
        ("aud", {"exp": int(NOW + 120)}, False),
        ("azp", {"exp": str(int(NOW + 120))}, False),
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
    clock = _Clock()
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

    def handle(req: _CapturedRequest) -> HttpResponse:
        assert req.method == "POST"
        assert req.url == DEFAULT_GOOGLE_TOKENINFO_ENDPOINT
        assert urlsplit(req.url).query == ""
        assert raw_token not in req.url
        assert req.headers["content-type"] == "application/x-www-form-urlencoded"
        assert req.headers["accept"] == "application/json"
        assert parse_qs(req.body.decode("utf-8")) == {"access_token": [raw_token]}
        return _json_reply(200, payload)

    async_transport = _MockTransport(handle)
    sync_transport = _MockSyncTransport(handle)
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
        assert principal.claims["exp"] == int(NOW + 120)
    assert raw_token not in repr(verifier)
    assert raw_token not in repr(verifier._cache)
    assert raw_token not in caplog.text
    assert len(async_transport.requests) == (1 if mode == "async" else 0)
    assert len(sync_transport.requests) == (1 if mode == "sync" else 0)


@pytest.mark.parametrize("email_verified_value", ["true", True])
async def test_tokeninfo_verifier_bearer_userinfo_allows_absent_exp(email_verified_value: str | bool) -> None:
    """use_bearer_header=True sends GET with Authorization Bearer header and permits omitted exp."""
    userinfo_url = "https://openidconnect.example/v1/userinfo"
    raw_token = "test-opaque-token-placeholder"

    def handle(req: _CapturedRequest) -> HttpResponse:
        assert req.method == "GET"
        assert req.url == userinfo_url
        assert urlsplit(req.url).query == ""
        assert req.headers["authorization"] == f"Bearer {raw_token}"
        assert req.headers["accept"] == "application/json"
        assert req.body == b""
        return _json_reply(
            200,
            {
                "sub": "user-42",
                "email_verified": email_verified_value,
            },
        )

    transport = _MockTransport(handle)
    verifier = TokenInfoVerifier(
        userinfo_url,
        use_bearer_header=True,
        require_email_verified=True,
        ttl_seconds=30.0,
        client=transport,
        clock=_Clock(),
    )
    assert verifier.use_bearer_header is True
    principal = await verifier.verify_token(raw_token)
    assert principal.sub == "user-42"
    assert principal.scopes == ()
    assert raw_token not in repr(verifier)
    assert len(transport.requests) == 1


@pytest.mark.parametrize(
    ("response", "match_msg"),
    [
        (_json_reply(401, {"error": "invalid_token"}), "invalid status"),
        (HttpResponse(200, [("Content-Type", "application/json")], b"{bad-json"), "valid JSON"),
        (_json_reply(200, ["not-a-mapping"]), "JSON object"),
        (_json_reply(200, {"exp": int(NOW + 60), "aud": "expected-aud", "iss": "https://issuer.example"}), "subject"),
        (_json_reply(200, {"sub": "   ", "exp": int(NOW + 60), "aud": "expected-aud"}), "subject"),
        (_json_reply(200, {"sub": "u1", "aud": "expected-aud", "iss": "https://issuer.example"}), "expiry"),
        (
            _json_reply(
                200,
                {"sub": "u1", "exp": int(NOW - 1), "aud": "expected-aud", "iss": "https://issuer.example"},
            ),
            "expired",
        ),
        (
            _json_reply(
                200,
                {"sub": "u1", "exp": True, "aud": "expected-aud", "iss": "https://issuer.example"},
            ),
            "invalid exp",
        ),
        (
            _json_reply(
                200,
                {"sub": "u1", "expires_in": "0", "aud": "expected-aud", "iss": "https://issuer.example"},
            ),
            "invalid expires_in",
        ),
        (
            _json_reply(
                200,
                {"sub": "u1", "expires_in": "nope", "aud": "expected-aud", "iss": "https://issuer.example"},
            ),
            "invalid expires_in",
        ),
        (
            _json_reply(
                200,
                {
                    "sub": "u1",
                    "exp": int(NOW + 60),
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
                {"sub": "u1", "exp": int(NOW + 60), "aud": "expected-aud", "iss": "https://wrong.example"},
            ),
            "issuer",
        ),
        (
            _json_reply(
                200,
                {
                    "sub": "u1",
                    "exp": int(NOW + 60),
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
                    "exp": int(NOW + 60),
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
                    "exp": int(NOW + 60),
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
                    "exp": int(NOW + 60),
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
    transport = _MockTransport(lambda _req: response)
    verifier = TokenInfoVerifier(
        audience="expected-aud",
        issuer="https://issuer.example",
        required_scopes=("openid", "email"),
        require_email_verified=True,
        client=transport,
        clock=_Clock(),
    )
    with pytest.raises(MCPAuthError, match=match_msg):
        await verifier.verify_token("test-opaque-token-placeholder")
    with pytest.raises(MCPAuthError, match=match_msg):
        await verifier.verify_token("test-opaque-token-placeholder")
    assert len(transport.requests) == 2


@pytest.mark.parametrize("bad_token", ["", "has space", "has\nnewline", "has\x00nul"])
async def test_tokeninfo_verifier_rejects_malformed_tokens_before_http(bad_token: str) -> None:
    """Empty tokens or tokens with control/whitespace characters fail before any outbound HTTP call."""
    transport = _MockTransport(lambda _req: _json_reply(200, {"sub": "u1", "exp": int(NOW + 60)}))
    sync_transport = _MockSyncTransport(lambda _req: _json_reply(200, {"sub": "u1", "exp": int(NOW + 60)}))
    verifier = TokenInfoVerifier(client=transport, sync_client=sync_transport, clock=_Clock())
    with pytest.raises(MCPAuthError, match="Invalid bearer token"):
        await verifier.verify_token(bad_token)
    with pytest.raises(MCPAuthError, match="Invalid bearer token"):
        verifier.verify_token_sync(bad_token)
    assert transport.requests == []
    assert sync_transport.requests == []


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
    transport = _MockTransport(lambda _req: _json_reply(200, {"sub": "u1", "exp": int(NOW + 60)}))
    sync_transport = _MockSyncTransport(lambda _req: _json_reply(200, {"sub": "u1", "exp": int(NOW + 60)}))
    resolver = (lambda _host: dns_ips) if dns_ips is not None else None
    verifier = TokenInfoVerifier(
        endpoint,
        client=transport,
        sync_client=sync_transport,
        dns_resolver=resolver,
        clock=_Clock(),
    )
    with pytest.raises(MCPAuthError, match="disallowed"):
        if mode == "async":
            await verifier.verify_token("test-opaque-token-placeholder")
        else:
            verifier.verify_token_sync("test-opaque-token-placeholder")
    assert transport.requests == []
    assert sync_transport.requests == []


async def test_tokeninfo_verifier_transport_errors_and_sync_async_resolver_guard(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Transport errors and DNS failures log warnings, raise redacted MCPAuthError, and reject async DNS in sync mode."""

    def boom(_req: _CapturedRequest) -> HttpResponse:
        raise RuntimeError("network-detail-placeholder")

    def dns_boom(_host: str) -> tuple[str, ...]:
        raise RuntimeError("dns-detail-placeholder")

    verifier = TokenInfoVerifier(
        client=_MockTransport(boom),
        sync_client=_MockSyncTransport(boom),
        clock=_Clock(),
    )
    with caplog.at_level(logging.WARNING):
        with pytest.raises(MCPAuthError, match="request failed"):
            await verifier.verify_token("mock-oauth-token")
        with pytest.raises(MCPAuthError, match="request failed"):
            verifier.verify_token_sync("mock-oauth-token")
    assert sum(1 for record in caplog.records if record.levelno == logging.WARNING) == 2

    caplog.clear()
    failing_dns_verifier = TokenInfoVerifier(
        sync_client=_MockSyncTransport(lambda _req: _json_reply(200, {"sub": "u1", "exp": int(NOW + 60)})),
        dns_resolver=dns_boom,
        clock=_Clock(),
    )
    with caplog.at_level(logging.WARNING), pytest.raises(MCPAuthError, match="DNS resolution failed"):
        failing_dns_verifier.verify_token_sync("mock-oauth-token")
    assert sum(1 for record in caplog.records if record.levelno == logging.WARNING) == 1

    async def async_dns(_host: str) -> tuple[str, ...]:
        return ("93.184.216.34",)

    sync_resolver_guard = TokenInfoVerifier(
        sync_client=_MockSyncTransport(lambda _req: _json_reply(200, {"sub": "u1", "exp": int(NOW + 60)})),
        dns_resolver=async_dns,
        clock=_Clock(),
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
        client=_MockTransport(lambda _req: response),
        sync_client=_MockSyncTransport(lambda _req: response),
        clock=_Clock(),
    )
    with pytest.raises(MCPAuthError, match="invalid exp"):
        if mode == "async":
            await verifier.verify_token("mock-oauth-token")
        else:
            verifier.verify_token_sync("mock-oauth-token")


@pytest.mark.parametrize(
    ("expiry_fields", "expected_exp", "expected_type"),
    [
        pytest.param({"exp": str(int(NOW + 120))}, int(NOW + 120), int, id="string-integer-exp"),
        pytest.param({"exp": str(NOW + 0.5)}, NOW + 0.5, float, id="string-subsecond-exp"),
        pytest.param({"expires_in": 0.5}, NOW + 0.5, float, id="float-subsecond-expires-in"),
        pytest.param({"expires_in": 120}, int(NOW + 120), int, id="integer-expires-in"),
    ],
)
async def test_tokeninfo_verifier_normalizes_exp_without_truncating_subsecond_values(
    expiry_fields: dict[str, Any],
    expected_exp: int | float,
    expected_type: type[int] | type[float],
) -> None:
    """TokenInfoVerifier normalizes integer exp values to int and preserves fractional sub-second timestamps."""
    verifier = TokenInfoVerifier(
        client=_MockTransport(lambda _req: _json_reply(200, {"sub": "u1", **expiry_fields})),
        clock=_Clock(),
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

    custom_sync = _MockSyncTransport(lambda _req: _json_reply(200, {"sub": "u1", "exp": int(NOW + 60)}))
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
    clock = _Clock()
    calls: list[str] = []

    def handle(req: _CapturedRequest) -> HttpResponse:
        token = parse_qs(req.body.decode("utf-8"))["access_token"][0]
        calls.append(token)
        return _json_reply(200, {"sub": f"sub-{token}", "exp": int(clock.now + 120)})

    verifier = TokenInfoVerifier(
        ttl_seconds=60.0,
        max_cache_entries=2,
        client=_MockTransport(handle),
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

    def no_cache_handle(req: _CapturedRequest) -> HttpResponse:
        token = parse_qs(req.body.decode("utf-8"))["access_token"][0]
        no_cache_calls.append(token)
        return _json_reply(200, {"sub": "no-cache", "exp": int(clock.now + 60)})

    uncached = TokenInfoVerifier(ttl_seconds=0.0, client=_MockTransport(no_cache_handle), clock=clock)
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
