"""Authorization-code, OIDC and native OAuth handoff tests."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import threading
import time
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, urlencode, urlsplit

import anyio
import jwt
import msgspec
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from vertebra._vertebra import HttpResponse, Request
from vertebra.framework import Vertebra
from vertebra.framework._app import _make_handler_id
from vertebra.framework.auth import OAuthPlugin, oauth
from vertebra.framework.auth.oauth import (
    MemoryOAuthTransactionStore,
    OAuthCallback,
    OAuthClient,
    OAuthContext,
    OAuthEndpoints,
    OAuthError,
    OAuthIdentity,
    OAuthNativeRequest,
    OAuthProvider,
    OAuthTransaction,
    OAuthTransactionBinding,
)
from vertebra.framework.di import TypeDependency
from vertebra.server._handler_spec import compile_handler_spec
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Buffer, Sequence

pytestmark = pytest.mark.anyio

_ISSUER = "https://identity.example"
_SLOW_ISSUER = "https://slow.example"
_DISCOVERY_PATH = "/.well-known/openid-configuration"
_REDIRECT = "https://app.example/oauth/callback"
_NATIVE = "com.example.app:/oauth/result"
_CONTEXT = OAuthContext(binding="server-verified-browser-session", tenant_id="tenant")
_VERIFIER = "a" * 43
_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
_JWK = decode_json(RSAAlgorithm.to_jwk(_KEY.public_key()))


def _s256(verifier: str) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest()).decode("ascii").rstrip("=")


def _params(url: str) -> dict[str, str]:
    return {name: values[0] for name, values in parse_qs(urlsplit(url).query).items()}


def _query_callback(redirect: str, **fields: str) -> OAuthCallback:
    return OAuthCallback.parse(f"{redirect}?{urlencode(fields)}")


def _issuer(profile: str = "custom") -> OAuthProvider:
    return OAuthProvider(
        issuer=_ISSUER,
        profile="oidc",
        client_id="app",
        redirect_uris=(_REDIRECT,),
        native_redirect_uris=(_NATIVE,),
        scopes=("openid",),
        require_response_issuer=True,
        endpoints=OAuthEndpoints(f"{_ISSUER}/authorize", f"{_ISSUER}/token", jwks_uri=f"{_ISSUER}/keys")
        if profile == "custom"
        else None,
    )


def _provider_document() -> dict[str, Any]:
    return {
        "issuer": _ISSUER,
        "authorization_endpoint": f"{_ISSUER}/authorize",
        "token_endpoint": f"{_ISSUER}/token",
        "jwks_uri": f"{_ISSUER}/keys",
        "authorization_response_iss_parameter_supported": True,
        "code_challenge_methods_supported": ["S256"],
    }


def _signed_token(*, issuer: str = _ISSUER, key: rsa.RSAPrivateKey = _KEY, **overrides: Any) -> str:
    claims = {"iss": issuer, "aud": "app", "sub": "account-1", "exp": int(time.time()) + 60, "iat": int(time.time())}
    claims.update(overrides)
    return jwt.encode(claims, key, algorithm="RS256", headers={"kid": "trusted"})


def _json_response(status: int, document: Any) -> HttpResponse:
    return HttpResponse(status, [("content-type", "application/json")], encode_json_bytes(document))


class _FixtureRequester:
    """In-process `AsyncHttpRequester` that routes requests to an issuer fixture."""

    def __init__(self, fixture: _IssuerFixture) -> None:
        self.fixture = fixture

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
        lowered = {name.lower(): value for name, value in pairs}
        return await self.fixture.request(method, url, lowered, bytes(body) if body is not None else b"")


@contextmanager
def _background_loop() -> Generator[asyncio.AbstractEventLoop]:
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    try:
        yield loop
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join()
        loop.close()


class _IssuerFixture:
    def __init__(self, issuer: str = _ISSUER) -> None:
        self.issuer = issuer
        self.exchanges: list[dict[str, str]] = []
        self.sessions: list[OAuthIdentity] = []
        self.discovery = _provider_document()
        self.nonce: str | None = None
        self.signing_key = _KEY
        self.token_overrides: dict[str, Any] = {}
        self.token_status = 200
        self.user_info: dict[str, Any] = {}
        self.documents: dict[str, dict[str, Any]] = {}
        self.discovery_status = 200
        self.discovery_gates: dict[str, anyio.Event] = {}
        self.requests: list[str] = []
        self.token_headers: list[dict[str, str]] = []
        self.transport = _FixtureRequester(self)

    def discovery_requests(self, issuer: str = _ISSUER) -> int:
        return self.requests.count(f"{issuer}{_DISCOVERY_PATH}")

    async def request(self, method: str, url: str, headers: dict[str, str], body: bytes) -> HttpResponse:
        location = urlsplit(url)
        host, path = location.hostname, location.path
        self.requests.append(f"https://{host}{path}")
        if path == _DISCOVERY_PATH:
            gate = self.discovery_gates.get(host or "")
            if gate is not None:
                await gate.wait()
            return _json_response(self.discovery_status, self.documents.get(host or "", self.discovery))
        if path.endswith("/keys") or path.endswith("/certs"):
            return _json_response(200, {"keys": [dict(_JWK, kid="trusted")]})
        if path.endswith("/token") or path.endswith("/access_token"):
            assert method == "POST" and not location.query
            assert headers["content-type"] == "application/x-www-form-urlencoded"
            form = {name: values[0] for name, values in parse_qs(body.decode()).items()}
            self.exchanges.append(form)
            self.token_headers.append(headers)
            if self.token_status != 200:
                return _json_response(self.token_status, {"error_description": "private-provider-message"})
            claims = {"nonce": self.nonce, **self.token_overrides}
            token_issuer = claims.pop("iss", self.issuer)
            token = _signed_token(issuer=token_issuer, key=self.signing_key, **claims)
            return _json_response(200, {"id_token": token, "access_token": "provider-access", "token_type": "Bearer"})
        assert headers["authorization"] == "Bearer provider-access"
        assert path in {"/user", "/api/users/@me"}
        return _json_response(200, self.user_info)

    async def issue(self, identity: OAuthIdentity, context: OAuthContext) -> str:
        assert context == _CONTEXT
        self.sessions.append(identity)
        return "app-session"

    def client(self, provider: OAuthProvider, **settings: Any) -> OAuthClient[str]:
        return OAuthClient(
            {"test": provider, **settings.pop("providers", {})},
            MemoryOAuthTransactionStore(),
            self.issue,
            client=self.transport,
            **settings,
        )

    async def sign_in(self, client: OAuthClient[str]) -> str | None:
        query = _params((await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)).authorization_url)
        self.nonce = query["nonce"]
        callback = _query_callback(_REDIRECT, code="code", state=query["state"], iss=_ISSUER)
        return (await client.complete("test", callback, _CONTEXT)).session


async def test_client_secret_basic_sends_form_body_and_basic_header() -> None:
    fixture = _IssuerFixture()
    provider = msgspec.structs.replace(_issuer(), client_secret="s3cret", client_auth="client_secret_basic")
    async with fixture.client(provider) as client:
        assert await fixture.sign_in(client) == "app-session"
    (headers,) = fixture.token_headers
    expected = base64.b64encode(b"app:s3cret").decode("ascii")
    assert headers["authorization"] == f"Basic {expected}"
    assert "client_id" not in fixture.exchanges[0]
    assert "client_secret" not in fixture.exchanges[0]


async def test_discovered_oidc_binds_redirect_context_and_s256_to_one_exchange() -> None:
    fixture = _IssuerFixture()
    async with fixture.client(_issuer("discovery")) as client:
        start = await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
        query = _params(start.authorization_url)
        fixture.nonce = query["nonce"]
        assert query["code_challenge_method"] == "S256"
        assert query["redirect_uri"] == _REDIRECT
        assert query["response_type"] == "code"
        for callback, context in (
            (_query_callback(_REDIRECT, code="provider-code", state="wrong", iss=_ISSUER), _CONTEXT),
            (
                _query_callback(_REDIRECT, code="provider-code", state=query["state"], iss=_ISSUER),
                OAuthContext(binding="different"),
            ),
            (_query_callback(_REDIRECT + "/other", code="provider-code", state=query["state"], iss=_ISSUER), _CONTEXT),
        ):
            with pytest.raises(OAuthError):
                await client.complete("test", callback, context)
        assert fixture.exchanges == []
        callback = _query_callback(_REDIRECT, code="provider-code", state=query["state"], iss=_ISSUER)
        results = await asyncio.gather(
            client.complete("test", callback, _CONTEXT),
            client.complete("test", callback, _CONTEXT),
            return_exceptions=True,
        )
        assert [result.session for result in results if not isinstance(result, BaseException)] == ["app-session"]
        assert sum(isinstance(result, OAuthError) for result in results) == 1
        assert len(fixture.exchanges) == len(fixture.sessions) == 1
        exchange = fixture.exchanges[0]
        assert exchange["redirect_uri"] == _REDIRECT
        assert _s256(exchange["code_verifier"]) == query["code_challenge"]
        assert fixture.sessions[0].issuer == _ISSUER
        assert fixture.sessions[0].subject == "account-1"


@pytest.mark.parametrize(
    "bad_claims",
    [
        {"iss": "https://wrong.example"},
        {"aud": "wrong-app"},
        {"nonce": "attacker-nonce"},
        {"azp": "wrong-app"},
        {"aud": ["app", "other"], "azp": "app"},
        {"exp": 0},
        {"exp": None},
        {"sub": ""},
    ],
)
async def test_bad_oidc_claims_never_issue_session(bad_claims: dict[str, Any]) -> None:
    fixture = _IssuerFixture()
    fixture.token_overrides = bad_claims
    async with fixture.client(_issuer()) as client:
        query = _params((await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)).authorization_url)
        fixture.nonce = query["nonce"]
        callback = _query_callback(_REDIRECT, code="code", state=query["state"], iss=_ISSUER)
        with pytest.raises(OAuthError, match="OAuth authentication failed"):
            await client.complete("test", callback, _CONTEXT)
        assert not fixture.sessions
        with pytest.raises(OAuthError):
            await client.complete("test", callback, _CONTEXT)
        assert len(fixture.exchanges) == 1


async def test_google_maps_only_signed_claims_to_local_principal() -> None:
    issuer = "https://accounts.google.com"
    fixture = _IssuerFixture(issuer)
    fixture.discovery["issuer"] = issuer
    fixture.token_overrides = {
        "email": "verified@example.org",
        "email_verified": True,
        "name": "Display",
        "picture": "https://image.example/avatar",
        "roles": ["admin"],
    }
    async with fixture.client(OAuthProvider.google("app", (_REDIRECT,))) as client:
        authorization = await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
        query = _params(authorization.authorization_url)
        fixture.nonce = query["nonce"]
        assert query["scope"] == "openid profile email"
        callback = _query_callback(_REDIRECT, code="code", state=query["state"], iss=issuer)
        assert (await client.complete("test", callback, _CONTEXT)).session == "app-session"
    identity = fixture.sessions[0]
    assert (identity.issuer, identity.subject) == (issuer, "account-1")
    assert (identity.display_name, identity.picture) == ("Display", "https://image.example/avatar")
    principal = identity.principal("internal-account", tenant_id="tenant")
    assert (principal.subject, principal.email, principal.tenant_id) == (
        "internal-account",
        "verified@example.org",
        "tenant",
    )
    assert not principal.roles


async def test_oidc_rejects_id_token_signed_by_a_different_key_with_the_same_kid() -> None:
    fixture = _IssuerFixture()
    fixture.signing_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    async with fixture.client(_issuer()) as client:
        query = _params((await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)).authorization_url)
        fixture.nonce = query["nonce"]
        callback = _query_callback(_REDIRECT, code="code", state=query["state"], iss=_ISSUER)
        with pytest.raises(OAuthError):
            await client.complete("test", callback, _CONTEXT)
    assert not fixture.sessions


@pytest.mark.parametrize("failure", ["expired", "provider_error", "authorization_denied", "wrong_app"])
async def test_rejected_transaction_cannot_issue_local_session(failure: str) -> None:
    fixture = _IssuerFixture()
    now = 123.0
    async with fixture.client(_issuer(), state_ttl=10, clock=lambda: now) as client:
        start = await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
        query = _params(start.authorization_url)
        fixture.nonce = query["nonce"]
        assert start.expires_at == 133.0
        if failure == "expired":
            now = 133.0
        if failure == "provider_error":
            fixture.token_status = 400
        fields = {"error": "access_denied"} if failure == "authorization_denied" else {"code": "provider-code"}
        callback = _query_callback(_REDIRECT, state=query["state"], iss=_ISSUER, **fields)
        if failure == "wrong_app":
            async with fixture.client(_issuer(), clock=lambda: now) as other:
                with pytest.raises(OAuthError):
                    await other.complete("test", callback, _CONTEXT)
            assert not fixture.exchanges and not fixture.sessions
            assert (await client.complete("test", callback, _CONTEXT)).session == "app-session"
            return
        for _attempt in range(2):
            with pytest.raises(OAuthError, match="^OAuth authentication failed$"):
                await client.complete("test", callback, _CONTEXT)
    assert not fixture.sessions
    assert len(fixture.exchanges) == (1 if failure == "provider_error" else 0)


@pytest.mark.parametrize("issuer", ["https://wrong.example", None])
async def test_required_response_issuer_fails_before_exchange(issuer: str | None) -> None:
    fixture = _IssuerFixture()
    async with fixture.client(_issuer()) as client:
        query = _params((await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)).authorization_url)
        params = {"code": "code", "state": query["state"]}
        if issuer is not None:
            params["iss"] = issuer
        with pytest.raises(OAuthError):
            await client.complete("test", _query_callback(_REDIRECT, **params), _CONTEXT)
    assert not fixture.exchanges


@pytest.mark.parametrize("provider", ["github", "discord"])
async def test_oauth_profile_uses_authenticated_user_id(provider: str) -> None:
    fixture = _IssuerFixture()
    fixture.user_info = {
        "id": 82 if provider == "github" else "82",
        "name": "Display",
        "global_name": "Display",
        "username": "mutable",
        "email": "person@example.org",
        "verified": True,
    }
    build = OAuthProvider.github if provider == "github" else OAuthProvider.discord
    configuration = build("app", (_REDIRECT,), client_secret="provider-secret")
    async with fixture.client(configuration) as client:
        query = _params((await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)).authorization_url)
        assert "client_secret" not in query
        callback = _query_callback(_REDIRECT, code="code", state=query["state"])
        assert (await client.complete("test", callback, _CONTEXT)).session == "app-session"
    assert fixture.sessions[0].subject == "82"
    assert fixture.sessions[0].display_name == "Display"
    assert fixture.sessions[0].email_verified == (provider == "discord")
    assert fixture.exchanges[0]["client_secret"] == "provider-secret"


async def test_apple_confidential_form_post_only_issues_s256_native_handoff() -> None:
    fixture = _IssuerFixture("https://appleid.apple.com")
    apple = OAuthProvider.apple(
        "app", (_REDIRECT,), client_secret=lambda: "app-signed-client-assertion", native_redirect_uris=(_NATIVE,)
    )
    fixture.token_overrides = {"email": "relay@example.org", "email_verified": "true"}
    async with fixture.client(apple) as client:
        with pytest.raises(OAuthError):
            await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
        native = OAuthNativeRequest(redirect_uri=_NATIVE, code_challenge=_s256(_VERIFIER))
        start = await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT, native=native)
        query = _params(start.authorization_url)
        assert query["response_mode"] == "form_post"
        assert "client_secret" not in query and "code_challenge" not in query
        fixture.nonce = query["nonce"]
        with pytest.raises(OAuthError):
            await client.complete("test", _query_callback(_REDIRECT, code="code", state=query["state"]), _CONTEXT)
        assert not fixture.exchanges
        callback = OAuthCallback.parse(
            _REDIRECT, form=urlencode({"code": "code", "state": query["state"]}).encode("ascii")
        )
        result = await client.complete("test", callback, _CONTEXT)
        assert result.session is None and result.handoff_redirect
        assert not fixture.sessions
        handoff = _params(result.handoff_redirect)
        assert handoff.keys() == {"code"}
        assert fixture.exchanges[0]["client_secret"] == "app-signed-client-assertion"
        assert "code_verifier" not in fixture.exchanges[0]
        for redirect, proof in ((_NATIVE + "/wrong", _VERIFIER), (_NATIVE, "x" * 43)):
            with pytest.raises(OAuthError):
                await client.exchange_handoff("test", handoff["code"], proof, _CONTEXT, redirect_uri=redirect)
        result_values = await asyncio.gather(
            client.exchange_handoff("test", handoff["code"], _VERIFIER, _CONTEXT, redirect_uri=_NATIVE),
            client.exchange_handoff("test", handoff["code"], _VERIFIER, _CONTEXT, redirect_uri=_NATIVE),
            return_exceptions=True,
        )
        assert result_values.count("app-session") == 1
        assert sum(isinstance(value, OAuthError) for value in result_values) == 1
    assert len(fixture.sessions) == 1 and fixture.sessions[0].email_verified


@pytest.mark.parametrize(
    ("registered", "issued"),
    [
        ("https://app.example/native/callback", "https://app.example/native/callback"),
        ("http://127.0.0.1/callback", "http://127.0.0.1:57114/callback"),
        ("http://[::1]/callback", "http://[::1]:57114/callback"),
        ("com.example.app:/oauth/provider", "com.example.app:/oauth/provider"),
    ],
)
async def test_native_redirect_is_exactly_bound_to_authorization_and_exchange(registered: str, issued: str) -> None:
    fixture = _IssuerFixture()
    provider = msgspec.structs.replace(_issuer(), redirect_uris=(registered,))
    async with fixture.client(provider) as client:
        native = OAuthNativeRequest(redirect_uri=_NATIVE, code_challenge=_s256(_VERIFIER))
        with pytest.raises(OAuthError):
            await client.begin("test", _CONTEXT, redirect_uri=issued + "/other", native=native)
        start = await client.begin("test", _CONTEXT, redirect_uri=issued, native=native)
        query = _params(start.authorization_url)
        fixture.nonce = query["nonce"]
        assert query["redirect_uri"] == issued
        with pytest.raises(OAuthError):
            await client.complete(
                "test", _query_callback(issued + "/other", code="code", state=query["state"], iss=_ISSUER), _CONTEXT
            )
        callback = _query_callback(issued, code="code", state=query["state"], iss=_ISSUER)
        result = await client.complete("test", callback, _CONTEXT)
        assert result.session is None and result.handoff_redirect
        code = _params(result.handoff_redirect)["code"]
        with pytest.raises(OAuthError):
            await client.exchange_handoff(
                "test", code, _VERIFIER, msgspec.structs.replace(_CONTEXT, tenant_id="other"), redirect_uri=_NATIVE
            )
        assert await client.exchange_handoff("test", code, _VERIFIER, _CONTEXT, redirect_uri=_NATIVE) == "app-session"
    assert fixture.exchanges[0]["redirect_uri"] == issued
    assert _s256(fixture.exchanges[0]["code_verifier"]) == query["code_challenge"]


@pytest.mark.parametrize("methods", [None, ["plain"], "S256"])
async def test_discovery_rejects_unknown_or_downgraded_pkce(methods: Any) -> None:
    fixture = _IssuerFixture()
    fixture.discovery["code_challenge_methods_supported"] = methods
    async with fixture.client(_issuer("discovery")) as client:
        with pytest.raises(OAuthError):
            await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
    assert not fixture.exchanges


async def test_discovery_is_fetched_once_for_concurrent_begins() -> None:
    fixture = _IssuerFixture()
    gate = fixture.discovery_gates["identity.example"] = anyio.Event()
    authorizations: list[str] = []

    async def begin(client: OAuthClient[str]) -> None:
        authorizations.append((await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)).authorization_url)

    async with fixture.client(_issuer("discovery")) as client, anyio.create_task_group() as group:
        for _ in range(20):
            group.start_soon(begin, client)
        await anyio.wait_all_tasks_blocked()
        assert fixture.discovery_requests() == 1 and not authorizations
        gate.set()
    assert len(authorizations) == 20
    assert all(url.startswith(f"{_ISSUER}/authorize?") for url in authorizations)
    assert fixture.discovery_requests() == 1


async def test_slow_issuer_does_not_block_another_issuer() -> None:
    fixture = _IssuerFixture()
    fixture.documents["slow.example"] = dict(_provider_document(), issuer=_SLOW_ISSUER)
    gate = fixture.discovery_gates["slow.example"] = anyio.Event()
    slow_redirect = "https://app.example/oauth/slow"
    slow = msgspec.structs.replace(_issuer("discovery"), issuer=_SLOW_ISSUER, redirect_uris=(slow_redirect,))
    finished: list[str] = []

    async def begin_slow(client: OAuthClient[str]) -> None:
        await client.begin("slow", _CONTEXT, redirect_uri=slow_redirect)
        finished.append("slow")

    providers = {"slow": slow}
    async with fixture.client(_issuer("discovery"), providers=providers) as client, anyio.create_task_group() as group:
        group.start_soon(begin_slow, client)
        await anyio.wait_all_tasks_blocked()
        assert fixture.discovery_requests(_SLOW_ISSUER) == 1
        with anyio.fail_after(1):
            await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
        finished.append("fast")
        gate.set()
    assert finished == ["fast", "slow"]


@pytest.mark.parametrize("failure", ["unavailable", "wrong_issuer", "no_s256"])
async def test_failed_discovery_is_cached_with_backoff(failure: str) -> None:
    fixture = _IssuerFixture()
    clock = [1000.0]

    def fail() -> None:
        if failure == "unavailable":
            fixture.discovery_status = 503
        elif failure == "wrong_issuer":
            fixture.discovery["issuer"] = "https://wrong.example"
        else:
            fixture.discovery["code_challenge_methods_supported"] = ["plain"]

    async def rejected(client: OAuthClient[str]) -> int:
        with pytest.raises(OAuthError):
            await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
        return fixture.discovery_requests()

    fail()
    async with fixture.client(_issuer("discovery"), monotonic=lambda: clock[0]) as client:
        assert [await rejected(client) for _ in range(20)] == [1] * 20
        requests = 1
        for delay in (1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 60.0, 60.0):
            failed_at = clock[0]
            clock[0] = failed_at + delay - 0.5
            assert await rejected(client) == requests
            clock[0] = failed_at + delay
            requests += 1
            assert await rejected(client) == requests
        fixture.discovery_status = 200
        fixture.discovery = _provider_document()
        clock[0] += 60.0
        await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
        assert fixture.discovery_requests() == requests + 1
        fail()
        clock[0] += 3900.0
        assert await rejected(client) == requests + 2
        clock[0] += 0.5
        assert await rejected(client) == requests + 2
        clock[0] += 0.5
        assert await rejected(client) == requests + 3


async def test_stale_endpoints_are_served_while_refresh_is_in_flight() -> None:
    fixture = _IssuerFixture()
    clock = [1000.0]
    authorizations: list[str] = []

    async def begin(client: OAuthClient[str]) -> None:
        authorizations.append((await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)).authorization_url)

    async with fixture.client(_issuer("discovery"), monotonic=lambda: clock[0]) as client:
        await begin(client)
        clock[0] += 299.0
        await begin(client)
        assert fixture.discovery_requests() == 1
        clock[0] += 1.0
        fixture.discovery["authorization_endpoint"] = f"{_ISSUER}/authorize-next"
        gate = fixture.discovery_gates["identity.example"] = anyio.Event()
        async with anyio.create_task_group() as group:
            group.start_soon(begin, client)
            await anyio.wait_all_tasks_blocked()
            assert fixture.discovery_requests() == 2 and len(authorizations) == 2
            with anyio.fail_after(1):
                await begin(client)
            assert authorizations[2].startswith(f"{_ISSUER}/authorize?")
            gate.set()
        assert authorizations[3].startswith(f"{_ISSUER}/authorize-next?")
        await begin(client)
    assert authorizations[4].startswith(f"{_ISSUER}/authorize-next?")
    assert fixture.discovery_requests() == 2


async def test_stale_endpoints_survive_a_failed_refresh_until_the_stale_window_ends() -> None:
    fixture = _IssuerFixture()
    clock = [1000.0]
    async with fixture.client(_issuer("discovery"), monotonic=lambda: clock[0]) as client:
        await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
        fixture.discovery_status = 503
        clock[0] += 300.0
        for _ in range(2):
            start = await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
            assert start.authorization_url.startswith(f"{_ISSUER}/authorize?")
            assert fixture.discovery_requests() == 2
        clock[0] += 3599.0
        await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
        assert fixture.discovery_requests() == 3
        clock[0] += 1.0
        with pytest.raises(OAuthError):
            await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
        clock[0] += 2.0
        with pytest.raises(OAuthError):
            await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
        assert fixture.discovery_requests() == 4


async def test_cancelled_discovery_releases_waiters_and_allows_a_new_fetch() -> None:
    fixture = _IssuerFixture()
    gate = fixture.discovery_gates["identity.example"] = anyio.Event()
    async with fixture.client(_issuer("discovery")) as client:
        refresher = asyncio.ensure_future(client.begin("test", _CONTEXT, redirect_uri=_REDIRECT))
        await anyio.wait_all_tasks_blocked()
        waiter = asyncio.ensure_future(client.begin("test", _CONTEXT, redirect_uri=_REDIRECT))
        await anyio.wait_all_tasks_blocked()
        assert fixture.discovery_requests() == 1
        refresher.cancel()
        with pytest.raises(OAuthError):
            await waiter
        assert refresher.cancelled()
        gate.set()
        await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
    assert fixture.discovery_requests() == 2


async def test_one_client_serves_every_event_loop() -> None:
    fixture = _IssuerFixture()
    client = fixture.client(_issuer("discovery"))
    for _ in range(2):
        assert await asyncio.to_thread(asyncio.run, fixture.sign_in(client)) == "app-session"
    with _background_loop() as other:
        signed_in = asyncio.run_coroutine_threadsafe(fixture.sign_in(client), other)
        assert await asyncio.wrap_future(signed_in) == "app-session"
    assert await fixture.sign_in(client) == "app-session"
    with anyio.fail_after(1):
        await client.aclose()
        await client.aclose()
    assert fixture.discovery_requests() == 1


@pytest.mark.parametrize(
    "callback",
    [f"{_REDIRECT}?state=a&state=b&code=c", f"{_REDIRECT}?state=a&code=c&access_token=t", f"{_REDIRECT}#state=a"],
)
def test_callback_rejects_ambiguous_parameters_and_tokens(callback: str) -> None:
    with pytest.raises(OAuthError):
        OAuthCallback.parse(callback)


def test_form_parser_and_provider_registrations_reject_ambiguous_input() -> None:
    with pytest.raises(OAuthError):
        OAuthCallback.parse(_REDIRECT, form="state=first&state=second&code=code")
    with pytest.raises(ValueError, match="distinct registered callback"):
        OAuthClient(
            {
                "first": _issuer(),
                "second": msgspec.structs.replace(_issuer(), redirect_uris=("https://APP.example:443/oauth/callback",)),
            },
            MemoryOAuthTransactionStore(),
            _IssuerFixture().issue,
        )
    for redirect in ("http://localhost/callback", "https://name:secret@app.example/callback", "app:/callback"):
        with pytest.raises(ValueError):
            msgspec.structs.replace(_issuer(), redirect_uris=(redirect,))


async def test_auth_store_can_serialize_state_and_metric_labels_are_bounded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fixture = _IssuerFixture()
    metrics: list[dict[str, str]] = []

    class _Counter:
        def add(self, increment: int, attributes: dict[str, str]) -> None:
            assert increment == 1
            metrics.append(attributes)

    class _Meter:
        def create_counter(self, name: str, *, unit: str) -> _Counter:
            assert (name, unit) == ("vertebra.auth.oauth.ceremonies", "{ceremony}")
            return _Counter()

    class _MetricsModule:
        def get_meter(self, name: str) -> _Meter:
            assert name == oauth.__name__
            return _Meter()

    class _SerializingStore(MemoryOAuthTransactionStore):
        async def put(self, key: str, transaction: OAuthTransaction, *, now: float) -> bool:
            assert len(key) == 64
            serialized = encode_json_bytes(transaction)
            decoded = msgspec.convert(decode_json(serialized), type=OAuthTransaction)
            assert decoded == transaction
            return await super().put(key, decoded, now=now)

    monkeypatch.setattr(oauth, "import_optional", lambda name: _MetricsModule())
    async with OAuthClient({"test": _issuer()}, _SerializingStore(), fixture.issue, client=fixture.transport) as client:
        start = await client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
        query = _params(start.authorization_url)
        fixture.nonce = query["nonce"]
        with pytest.raises(OAuthError):
            await client.complete(
                "test", _query_callback(_REDIRECT, code="private", state="bad", iss=_ISSUER), _CONTEXT
            )
        callback = _query_callback(_REDIRECT, code="private", state=query["state"], iss=_ISSUER)
        assert (await client.complete("test", callback, _CONTEXT)).session == "app-session"
        assert "private" not in repr(callback)
        assert query["state"] not in repr(start)
    assert metrics == [
        {"ceremony": "authorize", "outcome": "success"},
        {"ceremony": "callback", "outcome": "rejected"},
        {"ceremony": "callback", "outcome": "success"},
    ]


class _CountingRequester(_FixtureRequester):
    """Issuer-fixture requester that accepts client options and counts `close` and `aclose` calls."""

    def __init__(self, fixture: _IssuerFixture, **_options: Any) -> None:
        super().__init__(fixture)
        self.closes = 0

    def close(self) -> None:
        self.closes += 1

    async def aclose(self) -> None:
        self.closes += 1


async def test_oauth_plugin_wires_state_di_and_leaves_caller_http_client_open() -> None:
    """OAuthPlugin registers OAuthClient in state and DI, completes a ceremony, and keeps a caller's client open."""
    fixture = _IssuerFixture()
    caller_client = _CountingRequester(fixture)
    plugin = OAuthPlugin(
        {"test": _issuer()},
        store=MemoryOAuthTransactionStore(),
        issue_session=fixture.issue,
        http_client=caller_client,
    )
    app = Vertebra(plugins=[plugin])

    @app.get("/oauth/providers")
    def list_providers(client: TypeDependency[OAuthClient[str]]) -> list[str]:
        return sorted(client.providers)

    assert app.plugins.get(OAuthPlugin) is plugin
    assert app.state["oauth"] is plugin.client
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync(OAuthClient) is plugin.client
    assert app.dependency_context.solve_sync("oauth") is plugin.client
    assert plugin.client.providers["test"].issuer == _ISSUER
    assert isinstance(plugin.client.store, MemoryOAuthTransactionStore)
    spec = compile_handler_spec(app._handlers[_make_handler_id("GET", "/oauth/providers")])
    assert spec.invoker(Request.from_parts("GET", "/oauth/providers", b"")) == ["test"]

    start = await plugin.client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
    query = _params(start.authorization_url)
    fixture.nonce = query["nonce"]
    callback = _query_callback(_REDIRECT, code="plugin-code", state=query["state"], iss=_ISSUER)
    completed = await plugin.client.complete("test", callback, _CONTEXT)
    assert completed.session == "app-session"

    await app.shutdown()
    assert caller_client.closes == 0


async def test_oauth_plugin_closes_the_http_client_it_built(monkeypatch: pytest.MonkeyPatch) -> None:
    """A client OAuthClient builds for itself is closed once when the application shuts down."""
    fixture = _IssuerFixture()
    built: list[_CountingRequester] = []

    class _BuiltClient(_CountingRequester):
        def __init__(self, **options: Any) -> None:
            super().__init__(fixture, **options)
            built.append(self)

    monkeypatch.setattr(oauth, "AsyncHttpClient", _BuiltClient)
    plugin = OAuthPlugin({"test": _issuer("discovery")}, issue_session=fixture.issue)
    app = Vertebra(plugins=[plugin])
    await plugin.client.begin("test", _CONTEXT, redirect_uri=_REDIRECT)
    assert [client.closes for client in built] == [0]
    await app.shutdown()
    assert [client.closes for client in built] == [1]


@pytest.mark.parametrize(
    ("use_client", "extra", "message"),
    [
        pytest.param(False, {}, "requires issue_session", id="providers-without-issue-session"),
        pytest.param(True, {"store": MemoryOAuthTransactionStore()}, "not both", id="client-with-store"),
    ],
)
async def test_oauth_plugin_rejects_incomplete_or_ambiguous_configuration(
    use_client: bool, extra: dict[str, Any], message: str
) -> None:
    """OAuthPlugin needs issue_session for provider mappings and refuses overrides beside a prebuilt client."""
    fixture = _IssuerFixture()
    client = OAuthClient({"test": _issuer()}, MemoryOAuthTransactionStore(), fixture.issue)
    with pytest.raises(ValueError, match=message):
        OAuthPlugin(client if use_client else {"test": _issuer()}, **extra)


@pytest.mark.anyio
async def test_memory_oauth_transaction_store_defaults_to_bounded_capacity() -> None:
    """MemoryOAuthTransactionStore defaults to max_entries=4096 and rejects inserts when full."""
    default_store = MemoryOAuthTransactionStore()
    assert default_store._transactions._max_entries == 4096

    small_store = MemoryOAuthTransactionStore(max_entries=2)
    binding = OAuthTransactionBinding(
        phase="authorization",
        provider="test",
        redirect_uri="https://app.example.com/callback",
        context=OAuthContext(binding="sess-1"),
    )
    record = OAuthTransaction(
        binding=binding,
        expires_at=100.0,
        payload=OAuthIdentity(issuer="https://idp.example.com", subject="u1"),
    )
    assert await small_store.put("k1", record, now=10.0) is True
    assert await small_store.put("k2", record, now=10.0) is True
    assert await small_store.put("k3", record, now=10.0) is False
